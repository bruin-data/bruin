package sqlengine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceTables(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dialect, query string
		want                 []string
	}{
		{"nested CTE shadows only inside its query", "postgres", `
			SELECT * FROM shadow WHERE EXISTS (
				WITH Shadow AS (SELECT * FROM raw.events)
				SELECT 1 FROM SHADOW JOIN raw.shadow s ON true
			)`, []string{"raw.events", "raw.shadow", "shadow"}},
		{"nonrecursive CTE reads its physical namesake", "postgres", `
			WITH events AS (SELECT * FROM events), next_cte AS (SELECT * FROM events)
			SELECT * FROM next_cte`, []string{"events"}},
		{"recursive CTE, union, repeated and correlated reads", "postgres", `
			WITH RECURSIVE walk AS (
				SELECT id FROM nodes UNION ALL SELECT n.id FROM nodes n JOIN walk ON n.parent = walk.id
			) SELECT id FROM walk WHERE EXISTS (SELECT 1 FROM allowed a WHERE a.id = walk.id)
			UNION ALL SELECT id FROM archived`, []string{"allowed", "archived", "nodes"}},
		{"script-local table only shadows subsequent reads", "duckdb", `
			SELECT * FROM scratch;
			CREATE TEMP TABLE scratch AS SELECT * FROM raw.events;
			CREATE TEMP VIEW tmp AS SELECT * FROM scratch;
			INSERT INTO results(id) SELECT id FROM tmp;
			DROP VIEW tmp; SELECT * FROM tmp`, []string{"raw.events", "scratch", "tmp"}},
		{"renamed script-local table shadows later reads", "duckdb", `
			CREATE TEMP TABLE scratch AS SELECT * FROM raw;
			ALTER TABLE scratch RENAME TO stage;
			SELECT * FROM stage JOIN scratch ON true`, []string{"raw", "scratch"}},
		{"renamed qualified table keeps its schema", "postgres", `
			CREATE TABLE work.scratch AS SELECT * FROM raw;
			ALTER TABLE work.scratch RENAME TO stage;
			SELECT * FROM work.stage JOIN stage ON true`, []string{"raw", "stage"}},
		{"update and delete sources", "postgres", `
			UPDATE dst SET id = s.id FROM changes s;
			DELETE FROM dst USING removed r WHERE dst.id = r.id`, []string{"changes", "removed"}},
		{"merge source", "snowflake", `MERGE INTO dst USING
			(SELECT id FROM staged QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 1) s
			ON dst.id = s.id WHEN MATCHED THEN DELETE`, []string{"staged"}},
		{"read intermediate results", "postgres", "CREATE TEMP TABLE tmp AS SELECT * FROM raw.events; SELECT * INTO stage FROM tmp; SELECT * FROM stage JOIN allowed ON true", []string{"allowed", "raw.events"}},
		{"BigQuery session temp name", "bigquery", "CREATE TEMP TABLE tmp AS SELECT * FROM src; SELECT * FROM _SESSION.tmp", []string{"src"}},
		{"copy to versus from", "postgres", "COPY src TO '/tmp/out'; COPY dst FROM '/tmp/in'", []string{"src"}},
		{"summarize table", "duckdb", "SUMMARIZE raw.orders", []string{"raw.orders"}},
		{"describe as table", "duckdb", "SELECT * FROM (DESCRIBE raw.products)", []string{"raw.products"}},
		{"direct merge source", "snowflake", "MERGE INTO dst USING staged ON dst.id = staged.id WHEN MATCHED THEN DELETE", []string{"staged"}},
		{
			"quoted tables and table functions", "bigquery",
			"SELECT * FROM `proj.raw.events` e, UNNEST(e.items) i UNION ALL SELECT * FROM EXTERNAL_QUERY('conn','SELECT * FROM hidden')",
			[]string{"proj.raw.events"},
		},
		{"local and parameter tables", "tsql", "SELECT * INTO #intermediate FROM dbo.source; SELECT * FROM #intermediate JOIN @rows r ON 1=1 JOIN ##shared ON 1=1", []string{"dbo.source"}},
		{"USE is statement scoped", "tsql", "SELECT * FROM a; USE db1; SELECT * FROM b; USE db2; SELECT * FROM sales.c JOIN other..d ON 1=1", []string{"a", "db1.dbo.b", "db2.sales.c", "other.dbo.d"}},
		{"literals, comments and table function names", "duckdb", "SELECT 'FROM a' FROM read_parquet('b') /* JOIN c */", nil},
		{"BigQuery recursive forward CTE", "bigquery", "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT * FROM src) SELECT * FROM a", []string{"src"}},
		{"Snowflake implicit recursion", "snowflake", "WITH walk(id) AS (SELECT id FROM nodes UNION ALL SELECT w.id FROM walk w JOIN edges e ON w.id=e.id) SELECT * FROM walk", []string{"edges", "nodes"}},
		{"Snowflake clone source", "snowflake", "CREATE TABLE new_orders CLONE old_orders", []string{"old_orders"}},
		{"lateral with correlated nested query", "postgres", "SELECT * FROM customer c CROSS JOIN LATERAL (SELECT * FROM orders o WHERE o.customer_id=c.id ORDER BY o.ts LIMIT 1) recent", []string{"customer", "orders"}},
		{"four-part quoted reference", "bigquery", "SELECT * FROM `a.b.c.d`", []string{"a.b.c.d"}},
		{"postgres table shorthand", "postgres", "TABLE raw.orders UNION ALL TABLE orders; INSERT INTO dst TABLE input", []string{"input", "orders", "raw.orders"}},
		{"postgres wrapped table query", "postgres", "SELECT * FROM (TABLE raw.orders) q JOIN table AS t ON true", []string{"raw.orders", "table"}},
		{"postgres only parenthesized table", "postgres", "SELECT * FROM (TABLE ONLY (raw.orders)) AS q", []string{"raw.orders"}},
		{"clickhouse in table operands", "clickhouse", "WITH allowed AS (SELECT id FROM src) SELECT * FROM raw WHERE a GLOBAL IN sales.allowed AND b IN allowlist AND c IN allowed", []string{"allowlist", "raw", "sales.allowed", "src"}},
		{"duckdb quoted table", "duckdb", "SELECT * FROM 'orders'", []string{"orders"}},
		{"duckdb file scan after unicode", "duckdb", `SELECT '🦆' FROM 'orders.csv' JOIN "actual.csv" ON true`, []string{"actual.csv"}},
		{"case-sensitive CTE", "postgres", `WITH "Orders" AS (SELECT 1) SELECT * FROM orders JOIN "Orders" ON true`, []string{"orders"}},
		{"case-sensitive temp table", "postgres", `CREATE TEMP TABLE "Orders"(id int); SELECT * FROM orders JOIN "Orders" USING(id)`, []string{"orders"}},
		{"linked server after USE", "tsql", "USE localdb; SELECT * FROM srv.db.sales.t JOIN srv.db..u ON 1=1", []string{"srv.db.dbo.u", "srv.db.sales.t"}},
		{"parenthesized merge source", "tsql", "MERGE dst USING (src) AS s ON dst.id=s.id WHEN MATCHED THEN DELETE;", []string{"src"}},
		{"qualified session temp table", "bigquery", "CREATE TEMP TABLE _SESSION.tmp AS SELECT * FROM raw.src; SELECT * FROM tmp; DROP TABLE _SESSION.tmp; SELECT * FROM tmp", []string{"raw.src", "tmp"}},
		{"session temp hides unqualified read", "bigquery", "CREATE TEMP TABLE _SESSION.tmp AS SELECT * FROM raw.src; SELECT * FROM tmp", []string{"raw.src"}},
		{"select into with union", "tsql", "SELECT id INTO stage FROM a UNION ALL SELECT id FROM b; SELECT * FROM stage", []string{"a", "b"}},
		{"conditional create can read existing table", "postgres", "CREATE TABLE IF NOT EXISTS raw(id int); SELECT * FROM raw", []string{"raw"}},
		{"nested joins", "duckdb", "SELECT * FROM (a JOIN b USING (id))", []string{"a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := SourceTables(tc.query, tc.dialect)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSourceTablesRejectsPartialScript(t *testing.T) {
	t.Parallel()
	got, err := SourceTables("SELECT * FROM ok; SELECT * FROM", "duckdb")
	require.Error(t, err)
	require.Nil(t, got)
}
