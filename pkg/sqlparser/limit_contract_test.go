package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAddLimitContract(t *testing.T) {
	t.Parallel()
	want := map[string]string{
		"athena": "SELECT id FROM orders OFFSET 2 LIMIT 7", "bigquery": "SELECT id FROM orders LIMIT 7 OFFSET 2",
		"clickhouse": "SELECT id FROM orders LIMIT 7 OFFSET 2", "databricks": "SELECT id FROM orders LIMIT 7 OFFSET 2",
		"doris": "SELECT id FROM orders LIMIT 7 OFFSET 2", "duckdb": "SELECT id FROM orders LIMIT 7 OFFSET 2",
		"fabric": "SELECT id FROM orders ORDER BY (SELECT NULL) OFFSET 2 ROWS FETCH FIRST 7 ROWS ONLY",
		"mysql":  "SELECT id FROM orders LIMIT 7 OFFSET 2", "oracle": "SELECT id FROM orders OFFSET 2 ROWS FETCH FIRST 7 ROWS ONLY",
		"postgres": "SELECT id FROM orders LIMIT 7 OFFSET 2", "redshift": "SELECT id FROM orders LIMIT 7 OFFSET 2",
		"snowflake": "SELECT id FROM orders LIMIT 7 OFFSET 2", "spark": "SELECT id FROM orders LIMIT 7 OFFSET 2",
		"starrocks": "SELECT id FROM orders LIMIT 7 OFFSET 2", "dremio": "SELECT id FROM orders LIMIT 7 OFFSET 2", "trino": "SELECT id FROM orders OFFSET 2 LIMIT 7",
		"synapse": "SELECT id FROM orders ORDER BY (SELECT NULL) OFFSET 2 ROWS FETCH FIRST 7 ROWS ONLY",
		"tsql":    "SELECT id FROM orders ORDER BY (SELECT NULL) OFFSET 2 ROWS FETCH FIRST 7 ROWS ONLY",
		"vertica": "SELECT id FROM orders LIMIT 7 OFFSET 2",
	}
	for _, dialect := range contractDialects {
		t.Run("dialect/"+dialect, func(t *testing.T) {
			got, err := sharedSQLParser.AddLimit("SELECT id FROM orders OFFSET 2", 7, dialect)
			require.NoError(t, err)
			require.Equal(t, want[dialect], got)
		})
	}

	cases := []struct {
		name, query, dialect, want string
		limit                      int
	}{
		{"replace existing", "SELECT id FROM t LIMIT 99", "duckdb", "SELECT id FROM t LIMIT 3", 3},
		// DuckDB returns row 2 for the list, but no rows for the tuple.
		{"list with null", "SELECT * FROM (VALUES (1),(2)) t(id) WHERE id NOT IN [1,NULL]", "duckdb", "SELECT * FROM (VALUES (1), (2)) AS t(id) WHERE NOT id IN [1, NULL] LIMIT 10", 10},
		{"tuple with null", "SELECT * FROM (VALUES (1),(2)) t(id) WHERE id NOT IN (1,NULL)", "duckdb", "SELECT * FROM (VALUES (1), (2)) AS t(id) WHERE NOT id IN (1, NULL) LIMIT 10", 10},
		{"empty list", "SELECT 1 IN []", "duckdb", "SELECT 1 IN [] LIMIT 10", 10},
		{"union outer not branch", "SELECT 1 AS n UNION ALL SELECT 2 AS n LIMIT 9", "postgres", "SELECT 1 AS n UNION ALL SELECT 2 AS n LIMIT 4", 4},
		{"subquery outer not inner", "SELECT * FROM (SELECT * FROM t LIMIT 8) AS x", "duckdb", "SELECT * FROM (SELECT * FROM t LIMIT 8) AS x LIMIT 2", 2},
		{"zero", "SELECT * FROM t", "mysql", "SELECT * FROM t LIMIT 0", 0},
		// The engine currently emits a negative LIMIT rather than rejecting it.
		{"negative", "SELECT * FROM t", "postgres", "SELECT * FROM t LIMIT -1", -1},
		{"tsql top replaced", "SELECT TOP 20 id FROM t", "tsql", "SELECT TOP 6 id FROM t", 6},
		{"smaller limit kept", "SELECT id FROM t LIMIT 5", "duckdb", "SELECT id FROM t LIMIT 5", 1000},
		{"smaller tsql top kept", "SELECT TOP 5 id FROM t", "tsql", "SELECT TOP 5 id FROM t", 1000},
		{"smaller fetch kept", "SELECT id FROM t ORDER BY id OFFSET 5 ROWS FETCH NEXT 3 ROWS ONLY", "tsql", "SELECT id FROM t ORDER BY id OFFSET 5 ROWS FETCH NEXT 3 ROWS ONLY", 1000},
		{"smaller limit of a union kept", "SELECT 1 UNION SELECT 2 LIMIT 1", "postgres", "SELECT 1 UNION SELECT 2 LIMIT 1", 1000},
		{"limit all replaced", "SELECT id FROM t LIMIT ALL", "postgres", "SELECT id FROM t LIMIT 5", 5},
		{"trailing empty statements", "SELECT id FROM t;; -- done", "postgres", "SELECT id FROM t LIMIT 5", 5},
		// A limit that can't be compared to the new one stays, under a query with the new one.
		{"tsql percent", "SELECT TOP 10 PERCENT WITH TIES id FROM t ORDER BY id", "tsql", "SELECT TOP 7 * FROM (SELECT TOP 10 PERCENT WITH TIES id AS id FROM t ORDER BY id) AS _bruin_limited ORDER BY id", 7},
		{"tsql ties that can exceed the limit", "WITH c AS (SELECT 1 AS a) SELECT TOP 5 WITH TIES a FROM c ORDER BY a OPTION (RECOMPILE)", "tsql", "WITH c AS (SELECT 1 AS a) SELECT TOP 9 * FROM (SELECT TOP 5 WITH TIES a AS a FROM c ORDER BY a) AS _bruin_limited ORDER BY a OPTION(RECOMPILE)", 9},
		{"tsql percent with duplicate columns", "SELECT TOP 10 PERCENT a.id AS id, b.id AS id FROM a JOIN b ON a.id = b.id ORDER BY a.id DESC", "tsql", "SELECT TOP 7 _bruin_col_1 AS id, _bruin_col_2 AS id FROM (SELECT TOP 10 PERCENT a.id AS _bruin_col_1, b.id AS _bruin_col_2 FROM a JOIN b ON a.id = b.id ORDER BY a.id DESC) AS _bruin_limited ORDER BY _bruin_col_1 DESC", 7},
		{"tsql percent ordered by a column that is not selected", "SELECT TOP 10 PERCENT name FROM t ORDER BY created_at DESC, name", "tsql", "SELECT TOP 7 name FROM (SELECT TOP 10 PERCENT name AS name, created_at AS _bruin_order_1 FROM t ORDER BY created_at DESC, name) AS _bruin_limited ORDER BY _bruin_order_1 DESC, name", 7},
		{"tsql percent of all columns", "SELECT TOP 10 PERCENT * FROM t ORDER BY t.id", "tsql", "SELECT TOP 7 * FROM (SELECT TOP 10 PERCENT * FROM t ORDER BY t.id) AS _bruin_limited ORDER BY id", 7},
		{"clickhouse ties sorted by an expression", "SELECT * FROM t ORDER BY t.id % 3 LIMIT 3 WITH TIES", "clickhouse", "SELECT * FROM (SELECT * FROM t ORDER BY t.id % 3 LIMIT 3 WITH TIES) AS _bruin_limited ORDER BY id % 3 LIMIT 7", 7},
		{"clickhouse ties with an unnamed column", "SELECT count() FROM t GROUP BY a ORDER BY a LIMIT 3 WITH TIES", "clickhouse", "SELECT * FROM (SELECT count() FROM t GROUP BY a ORDER BY a LIMIT 3 WITH TIES) AS _bruin_limited LIMIT 7", 7},
		{"duckdb percent of joined columns", "SELECT * FROM a JOIN b ON a.id = b.id ORDER BY a.id LIMIT 10%", "duckdb", "SELECT * FROM (SELECT * FROM a JOIN b ON a.id = b.id ORDER BY a.id LIMIT 10 PERCENT) AS _bruin_limited LIMIT 7", 7},
		{"qualifier in another case", "SELECT TOP 10 PERCENT * FROM Orders ORDER BY orders.id", "tsql", "SELECT TOP 7 * FROM (SELECT TOP 10 PERCENT * FROM Orders ORDER BY orders.id) AS _bruin_limited ORDER BY id", 7},
		// The columns behind the * may have duplicates, which T-SQL rejects in a subquery, so its limit
		// becomes the number of rows it returns.
		{"tsql percent of joined columns", "SELECT TOP 10 PERCENT * FROM a JOIN b ON a.id = b.id ORDER BY a.id", "tsql", "SELECT TOP (SELECT COUNT_BIG(*) FROM (SELECT TOP 7 * FROM (SELECT TOP 10 PERCENT 1 AS _bruin_row FROM a JOIN b ON a.id = b.id) AS _bruin_rows) AS _bruin_limited) * FROM a JOIN b ON a.id = b.id ORDER BY a.id", 7},
		{"tsql ties of joined columns", "SELECT TOP 5 WITH TIES a.*, b.id + 1 AS x FROM a JOIN b ON a.id = b.id ORDER BY x DESC", "tsql", "SELECT TOP (SELECT COUNT_BIG(*) FROM (SELECT TOP 7 * FROM (SELECT TOP 5 WITH TIES 1 AS _bruin_row FROM a JOIN b ON a.id = b.id ORDER BY b.id + 1 DESC) AS _bruin_rows) AS _bruin_limited) a.*, b.id + 1 AS x FROM a JOIN b ON a.id = b.id ORDER BY x DESC", 7},
		{"tsql parameter", "SELECT TOP (@n) * FROM a JOIN b ON a.id = b.id", "tsql", "SELECT TOP (CASE WHEN @n < 7 THEN @n ELSE 7 END) * FROM a JOIN b ON a.id = b.id", 7},
		{"tsql subquery", "SELECT TOP (SELECT 1) * FROM t", "tsql", "SELECT TOP (CASE WHEN (SELECT 1) < 7 THEN (SELECT 1) ELSE 7 END) * FROM t", 7},
		{"tsql fetch parameter", "SELECT id FROM t ORDER BY id OFFSET 5 ROWS FETCH NEXT @n ROWS ONLY", "tsql", "SELECT id FROM t ORDER BY id OFFSET 5 ROWS FETCH NEXT (CASE WHEN @n < 7 THEN @n ELSE 7 END) ROWS ONLY", 7},
		{"parameter over joined columns", "SELECT * FROM a JOIN b ON a.id = b.a_id ORDER BY a.id LIMIT ?", "mysql", "SELECT * FROM (SELECT * FROM a JOIN b ON a.id = b.a_id ORDER BY a.id LIMIT ?) AS _bruin_limited ORDER BY id LIMIT 7", 7},
		{"mysql offset comma syntax", "SELECT * FROM t LIMIT 2, 10", "mysql", "SELECT * FROM t LIMIT 7 OFFSET 2", 7},
		{"mysql subtract negative", "SELECT 1--2 AS x FROM src", "mysql", "SELECT 1 - -2 AS x FROM src LIMIT 10", 10},
		{"mysql spaced comment", "SELECT 1-- 2 AS x FROM src", "mysql", "SELECT 1 /* 2 AS x FROM src */ LIMIT 10", 10},
		{"clickhouse limit by kept", "SELECT * FROM t LIMIT 3 BY id", "clickhouse", "SELECT * FROM t LIMIT 3 BY id LIMIT 7", 7},
		{"clickhouse per-key and global limit", "SELECT * FROM t LIMIT 2 BY id LIMIT 9", "clickhouse", "SELECT * FROM t LIMIT 2 BY id LIMIT 1", 1},
		{"clickhouse last rows", "SELECT * FROM t LIMIT -5", "clickhouse", "SELECT * FROM t LIMIT -5", 7},
		{"clickhouse more last rows", "SELECT * FROM t LIMIT -9", "clickhouse", "SELECT * FROM (SELECT * FROM t LIMIT -9) AS _bruin_limited LIMIT 7", 7},
		{"parenthesized set keeps branch limit and gains outer", "(SELECT 1 UNION ALL SELECT 2 LIMIT 8)", "postgres", "(SELECT 1 UNION ALL SELECT 2 LIMIT 8) LIMIT 3", 3},
		{"placeholder limit", "SELECT * FROM t LIMIT ? OFFSET ?", "postgres", "SELECT * FROM (SELECT * FROM t LIMIT ? OFFSET ?) AS _bruin_limited LIMIT 5", 5},
		{"fetch ties replaced with plain limit", "SELECT * FROM t ORDER BY id FETCH FIRST 10 ROWS WITH TIES", "postgres", "SELECT * FROM t ORDER BY id LIMIT 5", 5},
		{"oracle rownum is not recognized as limit", "SELECT * FROM t WHERE ROWNUM <= 10", "oracle", "SELECT * FROM t WHERE ROWNUM <= 10 FETCH FIRST 5 ROWS ONLY", 5},
		{"clickhouse comma offset and by retained", "SELECT * FROM t LIMIT 4, 10 BY k", "clickhouse", "SELECT * FROM t LIMIT 4, 10 BY k LIMIT 7", 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sharedSQLParser.AddLimit(tc.query, tc.limit, tc.dialect)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, tc := range []struct{ name, query, dialect, errorText string }{
		{"empty", "", "duckdb", "No expression was parsed from ''"},
		{"malformed", "SELECT * FROM", "duckdb", contractSelectStarFromError},
		{"multiple statements form block", "SELECT 1; SELECT 2", "duckdb", "'Block' object has no attribute 'limit'"},
		{"insert is not limitable", "INSERT INTO dest SELECT id FROM src", "postgres", "'Insert' object has no attribute 'limit'"},
		{"invalid dialect", "SELECT 1", "not-a-dialect", "cannot parse query"},
		{"malformed query wins no detail over invalid dialect", "SELECT * FROM", "not-a-dialect", "cannot parse query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.AddLimit(tc.query, 1, tc.dialect)
			require.EqualError(t, err, tc.errorText)
			require.Empty(t, got)
		})
	}
}
