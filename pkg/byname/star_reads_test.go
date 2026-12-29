package byname

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recorder is a database behind a real Cache: it counts each table's reads and the most running at once, and
// records what Prefetch was asked for.
type recorder struct {
	mu         sync.Mutex
	tables     map[string][]string
	fail       map[string]error
	reads      map[string]int
	running    int
	most       int
	prefetched [][]string
	// together makes each read wait (up to a second) until this many reads are running at once.
	together int
	cond     *sync.Cond
}

func newRecorder(tables map[string][]string) *recorder {
	r := &recorder{tables: tables, fail: map[string]error{}, reads: map[string]int{}}
	r.cond = sync.NewCond(&r.mu)
	return r
}

func (r *recorder) fetch(_ context.Context, _, table string) ([]string, error) {
	r.mu.Lock()
	r.reads[table]++
	r.running++
	r.most = max(r.most, r.running)
	r.cond.Broadcast()
	if r.together > 0 {
		deadline := time.Now().Add(time.Second)
		for r.most < r.together && time.Now().Before(deadline) {
			go func() { time.Sleep(10 * time.Millisecond); r.cond.Broadcast() }()
			r.cond.Wait()
		}
	}
	r.running--
	cols, err := r.tables[table], r.fail[table]
	r.mu.Unlock()
	return cols, err
}

// upstreams wires u to a real Cache over r, with or without Prefetch.
func (r *recorder) upstreams(u Upstreams, prefetch bool) Upstreams {
	c := NewCache(r.fetch)
	u.ReadTable = func(ctx context.Context, table string) ([]string, error) { return c.Columns(ctx, "conn", table) }
	u.ReadSchema = func(ctx context.Context, table string) ([]sqlparser.Column, error) {
		return c.Schema(ctx, "conn", table)
	}
	if prefetch {
		u.Prefetch = func(ctx context.Context, tables []string) {
			r.mu.Lock()
			r.prefetched = append(r.prefetched, append([]string(nil), tables...))
			r.mu.Unlock()
			c.Prefetch(ctx, "conn", tables)
		}
	}
	return u
}

func (r *recorder) readTables() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.reads) == 0 {
		return nil
	}
	out := make([]string, 0, len(r.reads))
	for t := range r.reads {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func (r *recorder) prefetchedTables() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, list := range r.prefetched {
		out = append(out, list...)
	}
	sort.Strings(out)
	return out
}

var starDatabase = map[string][]string{
	"raw.a":     {"id", "a1"},
	"raw.b":     {"id", "b1"},
	"raw.c":     {"id", "c1"},
	"raw.p":     {"id", "p1"},
	"raw.q":     {"id", "q1"},
	"ds.a":      {"id", "da"},
	"ds.b":      {"id", "db"},
	"ds.target": {"id", "old"},
	"raw.py":    {"id", "score"},
}

func starAssets() []*pipeline.Asset {
	return []*pipeline.Asset{
		sqlAsset("ds.target", "SELECT * FROM ds.target"),
		sqlAsset("staging.s", "SELECT * FROM raw.p JOIN raw.q USING (id)"),
		sqlAsset("staging.named", "SELECT id, 1 AS one FROM raw.p"),
		{Name: "raw.py", Type: pipeline.AssetTypePython},
	}
}

func TestStarReadsRunTogether(t *testing.T) {
	t.Parallel()
	r := newRecorder(starDatabase)
	r.together = 3
	u := r.upstreams(upstreams(nil, starAssets()...), true)

	names, err := u.Columns(context.Background(), nil, "SELECT * FROM raw.a JOIN raw.b USING (id) JOIN raw.c USING (id)", "duckdb")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "a1", "b1", "c1"}, names)
	assert.Equal(t, 3, r.most, "the three reads run at the same time")
	assert.Equal(t, map[string]int{"raw.a": 1, "raw.b": 1, "raw.c": 1}, r.reads, "each table read once: the loop joins the prefetched read")
}

func TestStarReadsOneAtATimeWithoutPrefetch(t *testing.T) {
	t.Parallel()
	r := newRecorder(starDatabase)
	u := r.upstreams(upstreams(nil, starAssets()...), false)

	_, err := u.Columns(context.Background(), nil, "SELECT * FROM raw.a JOIN raw.b USING (id) JOIN raw.c USING (id)", "duckdb")
	require.NoError(t, err)
	assert.Equal(t, 1, r.most, "without Prefetch, the loop reads one table after another")
}

func TestStarReadsPrefetchExactlyWhatTheLoopReads(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		query      string
		namespace  string
		prefetched []string // what Prefetch is asked for; nil: not called
		reads      []string
	}{
		{name: "three outside tables", query: "SELECT * FROM raw.a JOIN raw.b USING (id) JOIN raw.c USING (id)", prefetched: []string{"raw.a", "raw.b", "raw.c"}, reads: []string{"raw.a", "raw.b", "raw.c"}},
		{name: "a qualified star still reads every outside table", query: "SELECT a.*, b.b1 FROM raw.a a JOIN raw.b b USING (id)", prefetched: []string{"raw.a", "raw.b"}, reads: []string{"raw.a", "raw.b"}},
		{name: "one outside table: nothing to overlap", query: "SELECT * FROM raw.a", reads: []string{"raw.a"}},
		{name: "a SQL asset comes from its SQL, not read", query: "SELECT * FROM raw.a JOIN staging.named USING (id)", reads: []string{"raw.a"}},
		{name: "a CTE comes from the SQL", query: "WITH x AS (SELECT * FROM raw.a) SELECT * FROM x JOIN raw.b USING (id)", prefetched: []string{"raw.a", "raw.b"}, reads: []string{"raw.a", "raw.b"}},
		{name: "a python asset's table is read", query: "SELECT * FROM raw.py JOIN raw.a USING (id)", prefetched: []string{"raw.a", "raw.py"}, reads: []string{"raw.a", "raw.py"}},
		{name: "the asset's own table is read", query: "SELECT * FROM ds.target JOIN raw.a USING (id)", prefetched: []string{"ds.target", "raw.a"}, reads: []string{"ds.target", "raw.a"}},
		{name: "a table repeated is read once", query: "SELECT x.*, y.a1 AS a1_again, b.b1 FROM raw.a x JOIN raw.a y USING (id) JOIN raw.b b USING (id)", prefetched: []string{"raw.a", "raw.b"}, reads: []string{"raw.a", "raw.b"}},
		{name: "one-part names in the USE namespace", query: "SELECT * FROM a JOIN b USING (id)", namespace: "ds", prefetched: []string{"ds.a", "ds.b"}, reads: []string{"ds.a", "ds.b"}},
		{name: "a SQL asset's own star over outside tables", query: "SELECT * FROM staging.s", prefetched: []string{"raw.p", "raw.q"}, reads: []string{"raw.p", "raw.q"}},
		{name: "named columns read nothing", query: "SELECT id FROM raw.a JOIN raw.b USING (id)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assets := starAssets()
			self := assets[0]
			r := newRecorder(starDatabase)
			base := upstreams(nil, assets...)
			base.Namespace = tt.namespace
			u := r.upstreams(base, true)
			with, errWith := u.Columns(context.Background(), self, tt.query, "duckdb")

			r2 := newRecorder(starDatabase)
			without, errWithout := r2.upstreams(base, false).Columns(context.Background(), self, tt.query, "duckdb")

			require.NoError(t, errWithout)
			require.NoError(t, errWith)
			assert.Equal(t, without, with, "same names as without Prefetch")
			assert.Equal(t, tt.prefetched, r.prefetchedTables())
			assert.Equal(t, tt.reads, r.readTables())
			assert.Equal(t, r2.readTables(), r.readTables(), "the same tables as without Prefetch: none extra, none missed")
			for table, n := range r.reads {
				assert.Equal(t, 1, n, "%s read once", table)
			}
		})
	}
}

func TestStarReadsKeepTheSameErrors(t *testing.T) {
	t.Parallel()
	query := "SELECT * FROM raw.a JOIN raw.missing USING (id) JOIN raw.broken USING (id)"
	run := func(prefetch bool) error {
		r := newRecorder(starDatabase)
		r.fail["raw.broken"] = errors.New("permission denied")
		_, err := r.upstreams(upstreams(nil, starAssets()...), prefetch).Columns(context.Background(), nil, query, "duckdb")
		return err
	}
	errWith, errWithout := run(true), run(false)
	require.Error(t, errWith)
	require.Error(t, errWithout)
	assert.Equal(t, errWithout.Error(), errWith.Error(), "a failed or missing table reports the same as without Prefetch")
	var star *StarError
	assert.ErrorAs(t, errWith, &star)
}

func TestTypesReadSourcesTogether(t *testing.T) {
	t.Parallel()
	query := "SELECT a.a1, b.b1, c.c1 FROM raw.a a JOIN raw.b b USING (id) JOIN raw.c c USING (id)"
	want := []string{"a1", "b1", "c1"}
	r := newRecorder(starDatabase)
	r.together = 3
	u := r.upstreams(upstreams(nil, starAssets()...), true)

	types := u.Types(context.Background(), nil, query, "duckdb", want)
	assert.Equal(t, map[string]string{"a1": "", "b1": "", "c1": ""}, types, "names-only reads give no types, as before")
	assert.Equal(t, 3, r.most, "the database pass reads the sources together")
	assert.Equal(t, []string{"raw.a", "raw.b", "raw.c"}, r.prefetchedTables())
	assert.Equal(t, map[string]int{"raw.a": 1, "raw.b": 1, "raw.c": 1}, r.reads)
}

func TestTypesSQLPassReadsNothing(t *testing.T) {
	t.Parallel()
	r := newRecorder(starDatabase)
	u := r.upstreams(upstreams(nil, starAssets()...), true)

	types := u.Types(context.Background(), nil, "SELECT CAST(a.a1 AS DATE) AS d, b.b1 + 1 AS n FROM raw.a a JOIN raw.b b USING (id)", "duckdb", []string{"d"})
	assert.Equal(t, "DATE", types["d"])
	assert.Empty(t, r.prefetchedTables(), "typed from the SQL: no prefetch")
	assert.Empty(t, r.readTables(), "and no reads")
}
