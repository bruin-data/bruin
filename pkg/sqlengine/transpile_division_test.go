package sqlengine

import "testing"

// TestIntegerDivisionTranspile checks that integer division truncates toward zero across
// dialects: 7 / 2 is 3 and -7 / 2 is -3. The DuckDB outputs were executed in DuckDB 2.0.1.
func TestIntegerDivisionTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"duckdb", "snowflake", "SELECT 7 // 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT)"},
		{"duckdb", "oracle", "SELECT 7 // 2", "SELECT CAST(TRUNC(7 / 2) AS INT)"},
		{"duckdb", "trino", "SELECT 7 // 2", "SELECT CAST(TRUNCATE(CAST(7 AS DOUBLE) / 2) AS BIGINT)"},
		{"duckdb", "redshift", "SELECT 7 // 2", "SELECT CAST(TRUNC(CAST(7 AS DOUBLE PRECISION) / 2) AS BIGINT)"},
		// These casts truncate, so no TRUNC is needed.
		{"duckdb", "tsql", "SELECT 7 // 2", "SELECT CAST(CAST(7 AS FLOAT) / 2 AS BIGINT)"},
		{"duckdb", "sqlite", "SELECT 7 // 2", "SELECT CAST(CAST(7 AS REAL) / 2 AS INTEGER)"},
		// Targets with integer division keep it.
		{"duckdb", "postgres", "SELECT 7 // 2", "SELECT DIV(7, 2)"},
		{"duckdb", "mysql", "SELECT 7 // 2", "SELECT 7 DIV 2"},
		// Division of integers in a dialect where it is integer division.
		{"postgres", "duckdb", "SELECT COUNT(*) FILTER (WHERE x > 1) / 2, COUNT(*) OVER () / 2 FROM t", "SELECT CAST(TRUNC(COUNT(*) FILTER(WHERE x > 1) / 2) AS BIGINT), CAST(TRUNC(COUNT(*) OVER () / 2) AS BIGINT) FROM t"},
		{"postgres", "duckdb", "SELECT COUNT(*) / 2 FROM (VALUES (1),(2),(3)) AS t(x)", "SELECT CAST(TRUNC(COUNT(*) / 2) AS BIGINT) FROM (VALUES (1), (2), (3)) AS t(x)"},
		{"postgres", "duckdb", "SELECT (5+2) / 2, -(5*2-3) / 2, (5+2.5) / 2", "SELECT CAST(TRUNC((5 + 2) / 2) AS BIGINT), CAST(TRUNC(-(5 * 2 - 3) / 2) AS BIGINT), (5 + 2.5) / 2"},
		{"postgres", "duckdb", "SELECT 7 / 2, -7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT), CAST(TRUNC(-7 / 2) AS BIGINT)"},
		{"postgres", "duckdb", "SELECT CAST(a AS INT) / CAST(b AS INT), CAST(a AS INT) / 2", "SELECT CAST(TRUNC(CAST(a AS INT) / CAST(b AS INT)) AS BIGINT), CAST(TRUNC(CAST(a AS INT) / 2) AS BIGINT)"},
		{"tsql", "duckdb", "SELECT 7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT)"},
		{"postgres", "snowflake", "SELECT 7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT)"},
		{"postgres", "mysql", "SELECT 7 / 2", "SELECT 7 DIV 2"},
		{"postgres", "bigquery", "SELECT 7 / 2", "SELECT DIV(7, 2)"},
		// Parenthesized operands and chained quotients are integers too: (7) / 2 is 3,
		// 7 / 2 / 2 is 1 and 8 / (7 / 2) is 2.
		{"postgres", "duckdb", "SELECT (7) / 2", "SELECT CAST(TRUNC((7) / 2) AS BIGINT)"},
		{"postgres", "duckdb", "SELECT 7 / 2 / 2", "SELECT CAST(TRUNC((CAST(TRUNC(7 / 2) AS BIGINT)) / 2) AS BIGINT)"},
		{"postgres", "snowflake", "SELECT 8 / (7 / 2)", "SELECT CAST(TRUNC(8 / (CAST(TRUNC(7 / 2) AS BIGINT))) AS BIGINT)"},
		{"postgres", "mysql", "SELECT 7 / 2 / 2", "SELECT (7 DIV 2) DIV 2"},
		// Not integers, or of unknown type: left as they are.
		{"postgres", "duckdb", "SELECT 7 / 2.0, a / b, (a + 1) / 2", "SELECT 7 / 2.0, a / b, (a + 1) / 2"},
		{"duckdb", "duckdb", "SELECT 7 / 2", "SELECT 7 / 2"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}
