package byname

import (
	"context"
	"errors"
	"strings"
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
		{name: "ddl asset without declared columns fails", query: "SELECT * FROM ds.ddl_empty", wantErr: "upstream asset 'ds.ddl_empty': a ddl asset without declared columns"},
		{name: "data vault asset: its declared columns, not its SELECT", query: "SELECT * FROM ds.vault", want: []string{"hk", "name"}},
		{name: "upstream without names fails", query: "SELECT * FROM ds.unnamed", wantErr: "upstream asset 'ds.unnamed': query column names unknown: an expression without a name"},
		{name: "upstream that doesn't render fails", query: "SELECT * FROM ds.norender", wantErr: "upstream asset 'ds.norender': render: missing variable"},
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
		{name: "outer unnamed upstream's star inside a lateral fails", query: "SELECT l.* FROM ds.unnamed o CROSS JOIN LATERAL (SELECT o.*) l", wantErr: "upstream asset 'ds.unnamed'"},
		{name: "outer unnamed subquery's star inside a lateral fails", query: "SELECT l.* FROM (SELECT order_id + 1 FROM ds.orders) t CROSS JOIN LATERAL (SELECT t.*) l", wantErr: `a * reads "t"`},
		{name: "star inside a lateral over another asset", query: "SELECT l.* FROM ds.orders o, LATERAL (SELECT * FROM ds.chain x WHERE x.order_id = o.order_id) l", want: []string{"order_id", "amount"}},
		{name: "table function: no table to read", query: "SELECT * FROM range(3)", wantErr: "cannot be expanded"},
		{name: "column list over a known asset", query: "SELECT * FROM ds.orders t(a)", want: []string{"a", "amount"}},
		{name: "cte column list over a known asset", query: "WITH c(a, b) AS (SELECT * FROM ds.orders) SELECT * FROM c", want: []string{"a", "b"}},
		{name: "column list covering a star and a named column", query: "SELECT * FROM (SELECT *, 1 AS one FROM ds.orders) q(a, b, c)", want: []string{"a", "b", "c"}},
		{name: "column list over an unnamed upstream fails", query: "SELECT * FROM ds.unnamed t(a)", wantErr: "upstream asset 'ds.unnamed'"},
		{name: "cte column list over an unnamed upstream fails", query: "WITH c(a, b, x) AS (SELECT * FROM ds.unnamed) SELECT * FROM c", wantErr: "upstream asset 'ds.unnamed'"},
		{name: "column list two levels over an unnamed upstream fails", query: "SELECT * FROM (SELECT * FROM (SELECT * FROM ds.unnamed) i) q(a)", wantErr: "upstream asset 'ds.unnamed'"},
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

// Two shapes the platforms create an SCD2 table with: history first around src.* (BigQuery, Snowflake), or
// the declared columns, then the history (DuckDB, ClickHouse). Snowflake has none here.
func init() { //nolint:gochecknoinits
	RegisterTableSQL(pipeline.AssetTypeBigqueryQuery, func(a *pipeline.Asset, q string) (string, error) {
		return "CREATE OR REPLACE TABLE " + a.Name + " PARTITION BY DATE(_valid_from) AS SELECT CURRENT_TIMESTAMP() AS _valid_from, src.*, " +
			"TIMESTAMP('9999-12-31') AS _valid_until, TRUE AS _is_current FROM (" + q + ") AS src", nil
	})
	RegisterTableSQL(pipeline.AssetTypeDuckDBQuery, func(a *pipeline.Asset, q string) (string, error) {
		if a.Name == "ds.no_create" {
			return "SELECT 1", nil
		}
		cols := make([]string, 0, len(a.Columns))
		for _, c := range a.Columns {
			cols = append(cols, "src."+c.Name)
		}
		var hooks strings.Builder
		for _, h := range a.Hooks.Pre {
			hooks.WriteString(h.Query + ";\n")
		}
		return hooks.String() + "CREATE OR REPLACE TABLE " + a.Name + " AS SELECT " + strings.Join(cols, ", ") +
			", now() AS _valid_from, now() AS _valid_until, TRUE AS _is_current FROM (" + q + ") AS src", nil
	})
}

func scd2Asset(name string, typ pipeline.AssetType, query string, declared ...string) *pipeline.Asset {
	a := &pipeline.Asset{
		Name: name, Type: typ, ExecutableFile: pipeline.ExecutableFile{Content: query},
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategySCD2ByColumn},
	}
	for _, c := range declared {
		a.Columns = append(a.Columns, pipeline.Column{Name: c})
	}
	return a
}

func TestUpstreamsColumnsSCD2(t *testing.T) {
	t.Parallel()
	bq := func(name, query string) *pipeline.Asset {
		return scd2Asset(name, pipeline.AssetTypeBigqueryQuery, query)
	}
	assets := []*pipeline.Asset{
		bq("ds.bq_hist", "SELECT city, id, extra FROM raw.src"),
		{Name: "ds.bq_base", Type: pipeline.AssetTypeBigqueryQuery, ExecutableFile: pipeline.ExecutableFile{Content: "SELECT id, city FROM raw.b"}},
		bq("ds.bq_hist_star", "SELECT * FROM ds.bq_base"),
		scd2Asset("ds.duck_hist", pipeline.AssetTypeDuckDBQuery, "SELECT city, id, extra FROM raw.src", "id", "city"),
		sqlAsset("ds.over_duck_hist", "SELECT * FROM ds.duck_hist"),
		scd2Asset("ds.no_create", pipeline.AssetTypeDuckDBQuery, "SELECT id FROM raw.src", "id"),
		func() *pipeline.Asset {
			a := scd2Asset("ds.hooked", pipeline.AssetTypeDuckDBQuery, "SELECT id FROM raw.src", "id")
			a.Hooks.Pre = []pipeline.Hook{{Query: "CREATE TEMP TABLE tmp AS SELECT 1 AS x"}}
			return a
		}(),
		scd2Asset("ds.sf_hist", pipeline.AssetTypeSnowflakeQuery, "SELECT id FROM raw.src", "id"),
	}
	tests := []struct {
		name, query, dialect, wantErr string
		want                          []string
	}{
		{name: "history around the query's columns", query: "SELECT * FROM ds.bq_hist", dialect: "bigquery", want: []string{"_valid_from", "city", "id", "extra", "_valid_until", "_is_current"}},
		{name: "a star in the scd2 query", query: "SELECT * FROM ds.bq_hist_star", dialect: "bigquery", want: []string{"_valid_from", "id", "city", "_valid_until", "_is_current"}},
		{name: "declared columns, then the history", query: "SELECT * FROM ds.duck_hist", dialect: "duckdb", want: []string{"id", "city", "_valid_from", "_valid_until", "_is_current"}},
		{name: "through an upstream's star", query: "SELECT * EXCLUDE (_is_current) FROM ds.over_duck_hist", dialect: "duckdb", want: []string{"id", "city", "_valid_from", "_valid_until"}},
		{name: "a pre-hook's own CREATE TABLE is left out", query: "SELECT * FROM ds.hooked", dialect: "duckdb", want: []string{"id", "_valid_from", "_valid_until", "_is_current"}},
		{name: "table SQL without a CREATE fails", query: "SELECT * FROM ds.no_create", dialect: "duckdb", wantErr: "table SQL has no CREATE TABLE ... AS SELECT"},
		{name: "a platform without table SQL fails", query: "SELECT * FROM ds.sf_hist", dialect: "snowflake", wantErr: "list them instead of *"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := upstreams(nil, assets...).Columns(context.Background(), nil, tt.query, tt.dialect)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
