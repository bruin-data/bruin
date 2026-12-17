package byname

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sqlAsset(name, query string) *pipeline.Asset {
	return &pipeline.Asset{Name: name, Type: pipeline.AssetTypeDuckDBQuery, ExecutableFile: pipeline.ExecutableFile{Content: query}}
}

func upstreams(renders map[string]int, assets ...*pipeline.Asset) Upstreams {
	return Upstreams{
		Pipeline: &pipeline.Pipeline{Assets: assets},
		Render: func(_ context.Context, a *pipeline.Asset) (string, error) {
			if renders != nil {
				renders[a.Name]++
			}
			if a.ExecutableFile.Content == "" {
				return "", errors.New("missing variable")
			}
			return a.ExecutableFile.Content, nil
		},
	}
}

func TestUpstreamsColumns(t *testing.T) {
	t.Parallel()
	self := sqlAsset("ds.target", "")
	assets := []*pipeline.Asset{
		self,
		sqlAsset("ds.orders", "SELECT order_id, amount FROM raw.src"),
		sqlAsset("ds.chain", "SELECT * FROM ds.orders"),
		sqlAsset("ds.from_events", "SELECT * FROM raw.events"),
		sqlAsset("ds.unnamed", "SELECT order_id, count(*) FROM raw.src GROUP BY 1"),
		sqlAsset("ds.norender", ""),
		sqlAsset("ds.loop_a", "SELECT * FROM ds.loop_b"),
		sqlAsset("ds.loop_b", "SELECT * FROM ds.loop_a"),
		{Name: "ds.ingested", Type: pipeline.AssetTypeIngestr},
		{
			Name: "ds.ddl", Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
			Columns:         []pipeline.Column{{Name: "product_id"}, {Name: "product_name"}, {Name: "price"}},
		},
		{Name: "ds.ddl_empty", Type: pipeline.AssetTypeDuckDBQuery, Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL}},
		sqlAsset("ds.over_ddl", "SELECT * FROM ds.ddl"),
		{
			Name: "ds.history", Type: pipeline.AssetTypeDuckDBQuery, ExecutableFile: pipeline.ExecutableFile{Content: "SELECT id, city FROM raw.src"},
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategySCD2ByColumn},
		},
		sqlAsset("ds.over_history", "SELECT * FROM ds.history"),
		{
			Name: "ds.vault", Type: pipeline.AssetTypeDuckDBQuery, ExecutableFile: pipeline.ExecutableFile{Content: "SELECT name, hk, extra FROM raw.src"},
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDataVaultHub},
			Columns:         []pipeline.Column{{Name: "hk"}, {Name: "name"}},
		},
		{Name: "ds.py", Type: pipeline.AssetTypePython},
	}

	tests := []struct {
		name       string
		query      string
		want       []string
		wantTables []string
		wantErr    string
	}{
		{name: "named columns need no upstream", query: "SELECT order_id, amount FROM ds.orders", want: []string{"order_id", "amount"}},
		{name: "SQL asset: names from its query", query: "SELECT * FROM ds.orders", want: []string{"order_id", "amount"}},
		{name: "asset name in another case", query: "SELECT * FROM DS.Orders", want: []string{"order_id", "amount"}},
		{name: "through an upstream's *", query: "SELECT * FROM ds.chain", want: []string{"order_id", "amount"}},
		{name: "star over a CTE", query: "WITH c AS (SELECT id, city FROM raw.src) SELECT * FROM c", want: []string{"id", "city"}},
		{name: "star over a subquery", query: "SELECT * FROM (SELECT id AS k, 1 AS one FROM raw.src) q", want: []string{"k", "one"}},
		{name: "star exclude", query: "SELECT * EXCLUDE (amount) FROM ds.orders", want: []string{"order_id"}},
		{name: "table star next to a column", query: "SELECT o.*, e.ts FROM ds.orders o JOIN raw.events e ON o.order_id = e.id", want: []string{"order_id", "amount", "ts"}},
		{name: "an unreadable upstream the star doesn't need", query: "SELECT o.* FROM ds.orders o JOIN ds.unnamed u USING (order_id)", want: []string{"order_id", "amount"}},
		{name: "not an asset: 4c", query: "SELECT * FROM raw.events", wantTables: []string{"raw.events"}},
		{name: "upstream's star over an external table: 4c", query: "SELECT * FROM ds.from_events", wantTables: []string{"raw.events"}},
		{name: "ingestr asset: 4c", query: "SELECT * FROM ds.ingested", wantTables: []string{"ds.ingested"}},
		{name: "python asset: 4c", query: "SELECT * FROM ds.py", wantTables: []string{"ds.py"}},
		{name: "the asset's own table: 4c", query: "SELECT * FROM ds.target", wantTables: []string{"ds.target"}},
		{name: "a loop between upstreams: 4c", query: "SELECT * FROM ds.loop_a", wantTables: []string{"ds.loop_a"}},
		{name: "ddl asset: its declared columns", query: "SELECT * FROM ds.ddl", want: []string{"product_id", "product_name", "price"}},
		{name: "through an upstream's * over a ddl asset", query: "SELECT * EXCLUDE (price) FROM ds.over_ddl", want: []string{"product_id", "product_name"}},
		{name: "ddl asset without declared columns fails", query: "SELECT * FROM ds.ddl_empty", wantErr: `it needs the columns of "ds.ddl_empty", which can't be read from its SQL: a ddl asset without declared columns`},
		{name: "scd2 asset: its query's columns, then the history columns", query: "SELECT * FROM ds.history", want: []string{"id", "city", "_valid_from", "_valid_until", "_is_current"}},
		{name: "through an upstream's * over an scd2 asset", query: "SELECT * EXCLUDE (_is_current) FROM ds.over_history", want: []string{"id", "city", "_valid_from", "_valid_until"}},
		{name: "data vault asset: its declared columns, not its SELECT", query: "SELECT * FROM ds.vault", want: []string{"hk", "name"}},
		{name: "upstream without names fails", query: "SELECT * FROM ds.unnamed", wantErr: `it needs the columns of "ds.unnamed", which can't be read from its SQL: an expression without a name`},
		{name: "upstream that doesn't render fails", query: "SELECT * FROM ds.norender", wantErr: `it needs the columns of "ds.norender", which can't be read from its SQL: render: missing variable`},
		{name: "same name twice after the star", query: "SELECT *, order_id FROM ds.orders", wantErr: `"order_id" appears twice`},
		{name: "unnamed column next to a star", query: "SELECT *, count(*) FROM ds.orders", wantErr: "without a name"},
		{name: "star with an alias", query: "SELECT o.* AS x FROM ds.orders o", wantErr: "a * with an alias"},
		{name: "union: names from the parenthesized first branch", query: "(SELECT * FROM ds.orders) UNION ALL SELECT id, ts FROM raw.events", want: []string{"order_id", "amount"}},
		{name: "union of stars: names from the first branch", query: "(SELECT * FROM ds.orders) UNION ALL SELECT * FROM ds.chain", want: []string{"order_id", "amount"}},
		{name: "star over a union in a subquery", query: "SELECT * FROM ((SELECT * FROM ds.orders) UNION ALL SELECT id, ts FROM raw.events) q", want: []string{"order_id", "amount"}},
		{name: "star next to a column over a union", query: "SELECT *, 'x' AS src FROM ds.orders UNION ALL SELECT *, 'y' FROM raw.events", want: []string{"order_id", "amount", "src"}},
		{name: "column list over an unnamed column", query: "SELECT * FROM (SELECT count(*) FROM ds.orders) q(n)", want: []string{"n"}},
		{name: "unnamed column in a subquery fails", query: "SELECT * FROM (SELECT order_id + 1 FROM ds.orders) q", wantErr: `a * reads "q": an expression without a name`},
		{name: "count(*) in a cte fails", query: "WITH c AS (SELECT count(*) FROM ds.orders) SELECT * FROM c", wantErr: `a * reads "c"`},
		{name: "same name twice in a subquery fails", query: "SELECT * FROM (SELECT order_id, order_id FROM ds.orders) q", wantErr: "appears twice"},
		{name: "values without column names fails", query: "SELECT * FROM (VALUES (1, 2)) v", wantErr: "VALUES"},
		{name: "star inside a lateral", query: "SELECT l.* FROM ds.orders o CROSS JOIN LATERAL (SELECT o.*) l", want: []string{"order_id", "amount"}},
		{name: "outer asset's star inside a lateral", query: "SELECT l.* FROM ds.orders o, LATERAL (SELECT o.*, 1 AS one) l", want: []string{"order_id", "amount", "one"}},
		{name: "outer unnamed upstream's star inside a lateral fails", query: "SELECT l.* FROM ds.unnamed o CROSS JOIN LATERAL (SELECT o.*) l", wantErr: `it needs the columns of "ds.unnamed"`},
		{name: "outer unnamed subquery's star inside a lateral fails", query: "SELECT l.* FROM (SELECT order_id + 1 FROM ds.orders) t CROSS JOIN LATERAL (SELECT t.*) l", wantErr: `a * reads "t"`},
		{name: "star inside a lateral over another asset", query: "SELECT l.* FROM ds.orders o, LATERAL (SELECT * FROM ds.chain x WHERE x.order_id = o.order_id) l", want: []string{"order_id", "amount"}},
		{name: "table function: no table to read", query: "SELECT * FROM range(3)", wantErr: "could not be expanded"},
		{name: "column list over a known asset", query: "SELECT * FROM ds.orders t(a)", want: []string{"a", "amount"}},
		{name: "cte column list over a known asset", query: "WITH c(a, b) AS (SELECT * FROM ds.orders) SELECT * FROM c", want: []string{"a", "b"}},
		{name: "column list covering a star and a named column", query: "SELECT * FROM (SELECT *, 1 AS one FROM ds.orders) q(a, b, c)", want: []string{"a", "b", "c"}},
		{name: "column list over an unnamed upstream fails", query: "SELECT * FROM ds.unnamed t(a)", wantErr: `it needs the columns of "ds.unnamed"`},
		{name: "cte column list over an unnamed upstream fails", query: "WITH c(a, b, x) AS (SELECT * FROM ds.unnamed) SELECT * FROM c", wantErr: `it needs the columns of "ds.unnamed"`},
		{name: "column list two levels over an unnamed upstream fails", query: "SELECT * FROM (SELECT * FROM (SELECT * FROM ds.unnamed) i) q(a)", wantErr: `it needs the columns of "ds.unnamed"`},
		{name: "column list over a table with no SQL: 4c", query: "SELECT * FROM raw.events t(a)", wantTables: []string{"raw.events"}},
		{name: "column list over a table function fails", query: "WITH c(k1, k2) AS (SELECT * FROM range(3)) SELECT * FROM c", wantErr: "reads a table function"},
		{name: "column list over UNNEST from above fails", query: "WITH c(k1, k2) AS (SELECT * FROM unnest([1, 2])) SELECT * FROM c", wantErr: "column list over a * that reads UNNEST"},
		{name: "column list over a star and an unnamed column fails", query: "SELECT * FROM (SELECT *, count(*) OVER () FROM ds.orders) q(a, b)", wantErr: "a column list over a * and a column without a name"},
		{name: "joined table with a column list fails", query: "SELECT t.* FROM ds.orders t(a) JOIN ds.chain c ON t.a = c.order_id", wantErr: "a joined table with a column list"},
		{name: "column list on a table the star doesn't read", query: "SELECT o.* FROM ds.orders o JOIN ds.chain c(x) ON o.order_id = c.x", want: []string{"order_id", "amount"}},
		{name: "unreadable upstream next to a column-listed known one", query: "SELECT t.* FROM (SELECT * FROM ds.orders) t(a) JOIN ds.unnamed u ON t.a = u.order_id", want: []string{"a", "amount"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := upstreams(nil, assets...).Columns(context.Background(), self, tt.query, "duckdb")
			switch {
			case tt.wantTables != nil:
				var needs *NeedsTablesError
				require.ErrorAs(t, err, &needs)
				assert.Equal(t, tt.wantTables, needs.Tables)
			case tt.wantErr != "":
				require.ErrorContains(t, err, tt.wantErr)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
				return
			}
			assert.Nil(t, got)
		})
	}
}

func TestUpstreamsColumnsRendersEachUpstreamOnce(t *testing.T) {
	t.Parallel()
	renders := map[string]int{}
	up := upstreams(
		renders,
		sqlAsset("ds.base", "SELECT id, city FROM raw.src"),
		sqlAsset("ds.left", "SELECT * FROM ds.base"),
		sqlAsset("ds.right", "SELECT * FROM ds.base"),
	)
	got, err := up.Columns(context.Background(), nil, "SELECT l.*, r.city AS city2 FROM ds.left l JOIN ds.right r USING (id)", "duckdb")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "city", "city2"}, got)
	assert.Equal(t, map[string]int{"ds.base": 1, "ds.left": 1, "ds.right": 1}, renders)
}

func TestUpstreamsColumnsReadTable(t *testing.T) {
	t.Parallel()
	self := sqlAsset("ds.target", "SELECT * FROM ds.target")
	assets := []*pipeline.Asset{
		self,
		sqlAsset("ds.orders", "SELECT order_id, amount FROM raw.events"),
		sqlAsset("ds.over_events", "SELECT * EXCLUDE (payload) FROM raw.events"),
		sqlAsset("ds.unnamed", "SELECT count(*) FROM raw.events"),
		sqlAsset("ds.loop_a", "SELECT * FROM ds.loop_b"),
		sqlAsset("ds.loop_b", "SELECT * FROM ds.loop_a"),
		{Name: "raw.ingested", Type: pipeline.AssetTypeIngestr},
		{Name: "raw.py", Type: pipeline.AssetTypePython},
	}
	database := map[string][]string{
		"raw.events":   {"id", "kind", "payload"},
		"raw.ingested": {"user_id", "Email"},
		"raw.py":       {"score"},
		"ds.target":    {"old_a", "old_b"},
		"ds.loop_a":    {"x"},
		"ds.loop_b":    {"y"},
	}

	tests := []struct {
		name      string
		query     string
		want      []string
		wantErr   string
		wantReads []string
	}{
		{name: "external table", query: "SELECT * FROM raw.events", want: []string{"id", "kind", "payload"}, wantReads: []string{"raw.events"}},
		{name: "ingestr asset (names in the platform's case)", query: "SELECT * FROM raw.ingested", want: []string{"user_id", "email"}, wantReads: []string{"raw.ingested"}},
		{name: "python asset", query: "SELECT * FROM raw.py", want: []string{"score"}, wantReads: []string{"raw.py"}},
		{name: "exclude and replace over a database table", query: "SELECT * EXCLUDE (payload) REPLACE (id + 1 AS id) FROM raw.events", want: []string{"id", "kind"}},
		{name: "join of a database table and a SQL asset", query: "SELECT o.*, e.* EXCLUDE (id) FROM ds.orders o JOIN raw.events e ON o.order_id = e.id", want: []string{"order_id", "amount", "kind", "payload"}},
		{name: "database table in a CTE", query: "WITH e AS (SELECT * FROM raw.events) SELECT e.*, 1 AS one FROM e", want: []string{"id", "kind", "payload", "one"}},
		{name: "the asset's own table", query: "SELECT * FROM ds.target", want: []string{"old_a", "old_b"}},
		{name: "a loop reads the table where it closes", query: "SELECT * FROM ds.loop_a", want: []string{"x"}},
		{name: "named columns read nothing", query: "SELECT id, kind FROM raw.events", want: []string{"id", "kind"}, wantReads: []string{}},
		{name: "SQL asset reads nothing", query: "SELECT order_id FROM ds.orders", want: []string{"order_id"}, wantReads: []string{}},
		{name: "table not in the database", query: "SELECT * FROM raw.missing", wantErr: `table "raw.missing" was not found`},
		{name: "a missing table the star doesn't need", query: "SELECT e.* FROM raw.events e JOIN raw.missing m ON e.id = m.id", want: []string{"id", "kind", "payload"}},
		{name: "SQL upstream whose * reads a database table", query: "SELECT * FROM ds.over_events", want: []string{"id", "kind"}},
		{name: "column list over a database table", query: "SELECT * FROM raw.events t(a)", want: []string{"a", "kind", "payload"}, wantReads: []string{"raw.events"}},
		{name: "column list over a table not in the database fails", query: "WITH c(a) AS (SELECT * FROM raw.missing) SELECT * FROM c", wantErr: `table "raw.missing" was not found`},
		{name: "database error", query: "SELECT * FROM raw.broken", wantErr: `reading table "raw.broken" failed: connection refused`},
		{name: "same name twice after reading", query: "SELECT *, id FROM raw.events", wantErr: `"id" appears twice`},
		{name: "unnamed upstream still fails", query: "SELECT * FROM ds.unnamed", wantErr: `it needs the columns of "ds.unnamed"`},
		{name: "unnamed column in a source still fails", query: "SELECT * FROM (SELECT count(*) FROM raw.events) q", wantErr: `a * reads "q"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var reads []string
			u := upstreams(nil, assets...)
			u.ReadTable = func(_ context.Context, table string) ([]string, error) {
				reads = append(reads, table)
				if table == "raw.broken" {
					return nil, errors.New("connection refused")
				}
				return database[table], nil
			}
			got, err := u.Columns(context.Background(), self, tt.query, "duckdb")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			if tt.wantReads != nil {
				assert.ElementsMatch(t, tt.wantReads, reads)
			}
		})
	}
}

// Snowflake creates declared and SCD2 history columns unquoted, so it stores them in upper case.
func TestUpstreamsSnowflakeStoredNames(t *testing.T) {
	t.Parallel()
	ddl := &pipeline.Asset{
		Name: "ds.ddl", Type: pipeline.AssetTypeSnowflakeQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns:         []pipeline.Column{{Name: "id"}, {Name: "city"}},
	}
	history := &pipeline.Asset{
		Name: "ds.history", Type: pipeline.AssetTypeSnowflakeQuery, ExecutableFile: pipeline.ExecutableFile{Content: `SELECT id, "MyId" FROM raw.src`},
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategySCD2ByColumn},
	}
	up := upstreams(map[string]int{}, ddl, history)
	got, err := up.Columns(t.Context(), nil, "SELECT * FROM ds.ddl", "snowflake")
	require.NoError(t, err)
	assert.Equal(t, []string{"ID", "CITY"}, got)
	got, err = up.Columns(t.Context(), nil, "SELECT * FROM ds.history", "snowflake")
	require.NoError(t, err)
	assert.Equal(t, []string{"ID", "MyId", "_VALID_FROM", "_VALID_UNTIL", "_IS_CURRENT"}, got)
}

// A `*` over a quoted Snowflake table reads that table, not its upper-case namesake.
func TestUpstreamsSnowflakeQuotedTable(t *testing.T) {
	t.Parallel()
	database := map[string][]string{`raw."events"`: {"id", "City"}, "raw.events": {"OTHER"}}
	up := Upstreams{ReadTable: func(_ context.Context, table string) ([]string, error) { return database[table], nil }}
	got, err := up.Columns(t.Context(), nil, `SELECT * FROM raw."events"`, "snowflake")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "City"}, got)
	got, err = up.Columns(t.Context(), nil, `SELECT * FROM raw.events`, "snowflake")
	require.NoError(t, err)
	assert.Equal(t, []string{"OTHER"}, got)
}

// ClickHouse names are case-sensitive: raw.Cities is read from the database, not taken from the raw.cities asset.
func TestUpstreamsClickHouseExactAssetName(t *testing.T) {
	t.Parallel()
	asset := sqlAsset("raw.cities", "SELECT 1 AS id")
	database := map[string][]string{"raw.Cities": {"id", "city"}}
	up := Upstreams{
		Pipeline:  &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}},
		Render:    func(context.Context, *pipeline.Asset) (string, error) { return "SELECT 1 AS id", nil },
		ReadTable: func(_ context.Context, table string) ([]string, error) { return database[table], nil },
	}
	got, err := up.Columns(t.Context(), nil, "SELECT * FROM raw.Cities", "clickhouse")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "city"}, got)
	got, err = up.Columns(t.Context(), nil, "SELECT * FROM raw.cities", "clickhouse")
	require.NoError(t, err)
	assert.Equal(t, []string{"id"}, got)
}

// Postgres writes asset names quoted as written, so a table the query names is looked up and read as stored:
// Raw.Events is raw.events, raw."Events" is raw.Events, and neither matches the other's asset.
func TestUpstreamsPostgresStoredTableNames(t *testing.T) {
	t.Parallel()
	pg := func(name string) *pipeline.Asset {
		a := sqlAsset(name, "SELECT 1 AS from_asset")
		a.Type = pipeline.AssetTypePostgresQuery
		return a
	}
	database := map[string][]string{"raw.events": {"id"}, "raw.Events": {"id", "City"}}
	var reads []string
	up := Upstreams{
		Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{pg("ds.Orders")}},
		Render:   func(_ context.Context, a *pipeline.Asset) (string, error) { return a.ExecutableFile.Content, nil },
		ReadTable: func(_ context.Context, table string) ([]string, error) {
			reads = append(reads, table)
			return database[table], nil
		},
	}
	for _, tt := range []struct {
		query, read string
		want        []string
	}{
		{"SELECT * FROM Raw.Events", "raw.events", []string{"id"}},
		{`SELECT * FROM raw."Events"`, "raw.Events", []string{"id", "City"}},
	} {
		reads = nil
		got, err := up.Columns(t.Context(), nil, tt.query, "postgres")
		require.NoError(t, err, tt.query)
		assert.Equal(t, tt.want, got, tt.query)
		assert.Equal(t, []string{tt.read}, reads, tt.query)
	}

	// a dot inside a quoted part can't be joined back unambiguously: kept as written, for the reader to refuse
	reads = nil
	_, err := up.Columns(t.Context(), nil, `SELECT * FROM raw."Events.Archive"`, "postgres")
	require.Error(t, err)
	assert.Equal(t, []string{`raw."Events.Archive"`}, reads)

	got, err := up.Columns(t.Context(), nil, `SELECT * FROM ds."Orders"`, "postgres")
	require.NoError(t, err)
	assert.Equal(t, []string{"from_asset"}, got, "the quoted name is the asset's table")
	reads = nil
	_, err = up.Columns(t.Context(), nil, "SELECT * FROM ds.Orders", "postgres")
	require.Error(t, err, "ds.orders is another table, not the asset's ds.Orders")
	assert.Equal(t, []string{"ds.orders"}, reads)
}

// Postgres creates declared columns quoted, so a ddl upstream keeps their case.
func TestUpstreamsPostgresDDLColumnsKeepCase(t *testing.T) {
	t.Parallel()
	ddl := &pipeline.Asset{
		Name: "ds.ddl", Type: pipeline.AssetTypePostgresQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns:         []pipeline.Column{{Name: "id"}, {Name: "MyId"}},
	}
	up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{ddl}}}
	got, err := up.Columns(t.Context(), nil, "SELECT * FROM ds.ddl", "postgres")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "MyId"}, got)
}
