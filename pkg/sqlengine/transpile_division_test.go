package sqlengine

import "testing"

// TestIntegerDivisionTranspile covers integer division across dialects. Integer division
// truncates toward zero: DuckDB's 7 // 2 and Postgres's 7 / 2 are both 3, and -7 / 2 is -3.
//   - A target without an integer division operator writes it as a cast of the quotient, and
//     where that cast rounds (Snowflake, Trino, Oracle, ...), CAST(7 / 2 AS INT) was 4. The
//     quotient is now truncated first.
//   - Postgres's and T-SQL's 7 / 2 of integer literals stayed 7 / 2, which is 3.5 in DuckDB
//     and Snowflake.
//   - Redshift has no DIV function, which it inherited from Postgres.
//
// The DuckDB outputs were executed in DuckDB 2.0.1.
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
		{"postgres", "duckdb", "SELECT 7 / 2, -7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT), CAST(TRUNC(-7 / 2) AS BIGINT)"},
		{"postgres", "duckdb", "SELECT CAST(a AS INT) / CAST(b AS INT), CAST(a AS INT) / 2", "SELECT CAST(TRUNC(CAST(a AS INT) / CAST(b AS INT)) AS BIGINT), CAST(TRUNC(CAST(a AS INT) / 2) AS BIGINT)"},
		{"tsql", "duckdb", "SELECT 7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT)"},
		{"postgres", "snowflake", "SELECT 7 / 2", "SELECT CAST(TRUNC(7 / 2) AS BIGINT)"},
		{"postgres", "mysql", "SELECT 7 / 2", "SELECT 7 DIV 2"},
		{"postgres", "bigquery", "SELECT 7 / 2", "SELECT DIV(7, 2)"},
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
