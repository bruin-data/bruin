package byname

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingFetcher struct {
	mu       sync.Mutex
	calls    map[string]int
	inFlight atomic.Int32
	maxSeen  atomic.Int32
	release  chan struct{}
	results  map[string][]string
	errs     map[string][]error // returned in order, one per call
}

func (f *countingFetcher) fetch(ctx context.Context, conn, table string) ([]string, error) {
	n := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for {
		m := f.maxSeen.Load()
		if n <= m || f.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := conn + "/" + table
	f.calls[key]++
	if errs := f.errs[key]; len(errs) > 0 {
		err := errs[0]
		f.errs[key] = errs[1:]
		if err != nil {
			return nil, err
		}
	}
	return f.results[key], nil
}

func (f *countingFetcher) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[key]
}

func newFetcher() *countingFetcher {
	return &countingFetcher{calls: map[string]int{}, results: map[string][]string{}, errs: map[string][]error{}}
}

func TestCache_PrefetchSendsAllAtOnceAndFetchesOnce(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.release = make(chan struct{})
	f.results["duck/a.t1"] = []string{"x"}
	f.results["duck/a.t2"] = []string{"y"}
	c := NewCache(f.fetch)
	ctx := context.Background()

	c.Prefetch(ctx, "duck", []string{"a.t1", "a.t2", "a.t3", "a.t1", ""})
	require.Eventually(t, func() bool { return f.inFlight.Load() == 3 }, time.Second, time.Millisecond)

	// A caller during the read waits for it instead of starting another.
	got := make(chan []string)
	go func() {
		cols, _ := c.Columns(ctx, "duck", "a.t1")
		got <- cols
	}()
	close(f.release)
	assert.Equal(t, []string{"x"}, <-got)

	cols, err := c.Columns(ctx, "duck", "a.t2")
	require.NoError(t, err)
	assert.Equal(t, []string{"y"}, cols)
	_, err = c.Columns(ctx, "duck", "a.t3")
	require.NoError(t, err)

	assert.Equal(t, int32(3), f.maxSeen.Load())
	for _, k := range []string{"duck/a.t1", "duck/a.t2", "duck/a.t3"} {
		assert.Equal(t, 1, f.count(k), k)
	}
}

func TestCache_ManyTablesAtOnce(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.release = make(chan struct{})
	c := NewCache(f.fetch)
	tables := make([]string, 300)
	for i := range tables {
		tables[i] = fmt.Sprintf("ds.t%d", i)
	}
	c.Prefetch(context.Background(), "duck", tables)
	require.Eventually(t, func() bool { return f.inFlight.Load() == 300 }, time.Second, time.Millisecond)
	close(f.release)
}

func TestCache_MissFetchesAndConnectionsAreSeparate(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.results["one/s.t"] = []string{"a"}
	f.results["two/s.t"] = []string{"b"}
	c := NewCache(f.fetch)

	got1, err := c.Columns(context.Background(), "one", "s.t")
	require.NoError(t, err)
	got2, err := c.Columns(context.Background(), "two", "s.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, got1)
	assert.Equal(t, []string{"b"}, got2)
}

func TestCache_TableNameCaseIsKept(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.results["c/ds.Orders"] = []string{"a"}
	f.results["c/ds.orders"] = []string{"b"}
	c := NewCache(f.fetch)
	upper, err := c.Columns(context.Background(), "c", "ds.Orders")
	require.NoError(t, err)
	lower, err := c.Columns(context.Background(), "c", "ds.orders")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, upper)
	assert.Equal(t, []string{"b"}, lower)
}

func TestCache_FailedReadIsNotKept(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	f := newFetcher()
	f.results["c/s.t"] = []string{"a"}
	f.errs["c/s.t"] = []error{boom}
	c := NewCache(f.fetch)

	_, err := c.Columns(context.Background(), "c", "s.t")
	require.ErrorIs(t, err, boom)
	cols, err := c.Columns(context.Background(), "c", "s.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, cols)
	assert.Equal(t, 2, f.count("c/s.t"))
}

func TestCache_TimeoutPerRequest(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.release = make(chan struct{}) // never released
	c := NewCache(f.fetch)
	c.timeout = 10 * time.Millisecond

	_, err := c.Columns(context.Background(), "c", "slow")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestCache_CallerCancelDoesNotFailOthers(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.release = make(chan struct{})
	f.results["c/ds.t"] = []string{"a"}
	c := NewCache(f.fetch)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Columns(cancelled, "c", "ds.t")
	require.ErrorIs(t, err, context.Canceled)

	close(f.release)
	cols, err := c.Columns(context.Background(), "c", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, cols)
	assert.Equal(t, 1, f.count("c/ds.t"))
}

func TestCache_ForgetDropsEverySpellingAndConnection(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	c := NewCache(f.fetch)
	ctx := context.Background()
	read := func() {
		for _, r := range [][2]string{{"duck", "db.main.t"}, {"duck", "main.t"}, {"duck", "main.T"}, {"other", "main.t"}, {"duck", "main.other"}} {
			_, err := c.Columns(ctx, r[0], r[1])
			require.NoError(t, err)
		}
	}
	read()
	c.Forget("main.t")
	read()
	for k, want := range map[string]int{"duck/db.main.t": 2, "duck/main.t": 2, "duck/main.T": 2, "other/main.t": 2, "duck/main.other": 1} {
		assert.Equal(t, want, f.count(k), k)
	}
}

func TestCache_ForgetDuringAReadDoesNotKeepOldColumns(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.release = make(chan struct{})
	f.results["c/ds.t"] = []string{"old"}
	c := NewCache(f.fetch)
	ctx := context.Background()

	c.Prefetch(ctx, "c", []string{"ds.t"})
	require.Eventually(t, func() bool { return f.inFlight.Load() == 1 }, time.Second, time.Millisecond)
	c.Forget("ds.t") // the asset wrote its table while the prefetch was still reading it
	close(f.release)
	require.Eventually(t, func() bool { return f.inFlight.Load() == 0 }, time.Second, time.Millisecond)

	f.mu.Lock()
	f.results["c/ds.t"] = []string{"new"}
	f.mu.Unlock()
	cols, err := c.Columns(ctx, "c", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"new"}, cols)
}

func TestCache_ReaderAfterForgetDoesNotJoinTheOldRead(t *testing.T) {
	t.Parallel()
	oldRead := make(chan struct{})
	var calls atomic.Int32
	c := NewCache(func(context.Context, string, string) ([]string, error) {
		if calls.Add(1) == 1 {
			<-oldRead // the read started before the asset wrote its table
			return []string{"old"}, nil
		}
		return []string{"new"}, nil
	})
	ctx := context.Background()

	c.Prefetch(ctx, "c", []string{"ds.t"})
	require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
	c.Forget("ds.t")

	cols, err := c.Columns(ctx, "c", "ds.t") // returns while the old read is still blocked
	require.NoError(t, err)
	assert.Equal(t, []string{"new"}, cols)
	close(oldRead)

	time.Sleep(20 * time.Millisecond) // the old read finishes
	cols, err = c.Columns(ctx, "c", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"new"}, cols, "the old read is not stored after it finishes")
	assert.Equal(t, int32(2), calls.Load())
}

func TestCache_Context(t *testing.T) {
	t.Parallel()
	assert.Nil(t, CacheFromContext(context.Background()))
	c := NewCache(newFetcher().fetch)
	assert.Same(t, c, CacheFromContext(WithCache(context.Background(), c)))
	Forget(context.Background(), "ds.t")
}

func TestCache_KeepsTypes(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	c := NewTypedCache(func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
		calls.Add(1)
		return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "geo", Type: "STRUCT<`lat` FLOAT64>"}}, nil
	})
	want := []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "geo", Type: "STRUCT<`lat` FLOAT64>"}}
	ctx := context.Background()

	first, err := c.Schema(ctx, "bq", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, want, first, "first read")
	again, err := c.Schema(ctx, "bq", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, want, again, "cache hit")
	names, err := c.Columns(ctx, "bq", "ds.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "geo"}, names, "Columns still gives the names")
	assert.Equal(t, int32(1), calls.Load(), "one read for all three")

	c.Prefetch(ctx, "bq", []string{"ds.p"})
	prefetched, err := c.Schema(ctx, "bq", "ds.p")
	require.NoError(t, err)
	assert.Equal(t, want, prefetched, "a prefetched table keeps its types")
	assert.Equal(t, int32(2), calls.Load())
}

func TestCache_FullReadIsKeptApart(t *testing.T) {
	t.Parallel()
	var plain, full atomic.Int32
	c := NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		plain.Add(1)
		return []sqlparser.Column{{Name: "id"}}, nil
	})
	c.Full = func(context.Context, string, string) ([]sqlparser.Column, error) {
		full.Add(1)
		return []sqlparser.Column{{Name: "id", Type: "int", Required: true}}, nil
	}
	got, err := c.FullSchema(t.Context(), "conn", "t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "int", Required: true}}, got)
	got, err = c.Schema(t.Context(), "conn", "t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id"}}, got, "the insert's own read stays as it is")
	_, _ = c.FullSchema(t.Context(), "conn", "t")
	assert.Equal(t, int32(1), full.Load(), "the full read is cached")
	assert.Equal(t, int32(1), plain.Load())

	c.Forget("t")
	_, _ = c.FullSchema(t.Context(), "conn", "t")
	assert.Equal(t, int32(2), full.Load(), "Forget drops the full read too")

	noFull := NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		return []sqlparser.Column{{Name: "id", Type: "INT64", Required: true}}, nil
	})
	got, err = noFull.FullSchema(t.Context(), "conn", "t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "INT64", Required: true}}, got, "without Full, the client's read is the full one")
}

// TestCache_ColumnsReuseTheFullRead: a SELECT * of the destination asks for the columns its full read already has,
// apart from INVISIBLE ones.
func TestCache_ColumnsReuseTheFullRead(t *testing.T) {
	t.Parallel()
	f := newFetcher()
	f.results["bq/s.t"] = []string{"a"}
	c := NewCache(f.fetch)
	fullReads := 0
	c.Full = func(context.Context, string, string) ([]sqlparser.Column, error) {
		fullReads++
		return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}, {Name: "secret", Hidden: true}}, nil
	}

	_, err := c.FullSchema(context.Background(), "bq", "s.t")
	require.NoError(t, err)
	got, err := c.Columns(context.Background(), "bq", "s.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "name"}, got, "an INVISIBLE column isn't in SELECT *")
	assert.Equal(t, 1, fullReads)
	assert.Equal(t, 0, f.calls["bq/s.t"], "the names read isn't run")

	// without a full read first, the names read runs as before
	got, err = c.Columns(context.Background(), "bq", "s.u")
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Equal(t, 1, f.calls["bq/s.u"])
}
