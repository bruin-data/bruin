package sqlengine

import "testing"

// TestDayOfWeekNumbering checks DAYOFWEEK between dialects that count Sunday as 1 (MySQL, Spark,
// BigQuery, T-SQL) and as 0 (DuckDB, Snowflake, Postgres, Trino's DAY_OF_WEEK % 7).
func TestDayOfWeekNumbering(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		// Sunday is 1 in the source.
		{"mysql", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1)"},
		{"mysql", "postgres", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DOW FROM CAST(d AS DATE)) + 1)"},
		{"mysql", "redshift", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DOW FROM CAST(d AS DATE)) + 1)"},
		{"mysql", "snowflake", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(TO_DATE(d)) + 1)"},
		{"mysql", "tsql", "SELECT DAYOFWEEK(d)", "SELECT DATEPART(WEEKDAY, CAST(d AS DATE))"},
		{"mysql", "trino", "SELECT DAYOFWEEK(d)", "SELECT ((DAY_OF_WEEK(CAST(CAST(d AS TIMESTAMP) AS DATE)) % 7) + 1)"},
		{"mysql", "clickhouse", "SELECT DAYOFWEEK(d)", "SELECT toDayOfWeek(CAST(d AS Nullable(DATE)), 3)"},
		{"spark", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1)"},
		{"spark", "bigquery", "SELECT DAYOFWEEK(d)", "SELECT EXTRACT(DAYOFWEEK FROM CAST(d AS DATE))"},
		// Sunday is 0 in the source.
		{"snowflake", "mysql", "SELECT DAYOFWEEK(d)", "SELECT (DAYOFWEEK(d) - 1)"},
		{"snowflake", "duckdb", "SELECT DAYOFWEEK(d)", "SELECT DAYOFWEEK(d)"},
		{"snowflake", "postgres", "SELECT DAYOFWEEK(d)", "SELECT EXTRACT(DOW FROM d)"},
		{"snowflake", "postgres", "SELECT DAYOFWEEK('2024-03-03'), DAYOFWEEK(CAST(s AS VARCHAR))", "SELECT EXTRACT(DOW FROM CAST('2024-03-03' AS DATE)), EXTRACT(DOW FROM CAST(CAST(s AS VARCHAR) AS DATE))"},
		{"snowflake", "bigquery", "SELECT DAYOFWEEK(d)", "SELECT (EXTRACT(DAYOFWEEK FROM d) - 1)"},
		{"snowflake", "trino", "SELECT DAYOFWEEK(d)", "SELECT (DAY_OF_WEEK(d) % 7)"},
		{"duckdb", "spark", "SELECT DAYOFWEEK(d), WEEKDAY(d)", "SELECT (DAYOFWEEK(d) - 1), (DAYOFWEEK(d) - 1)"},
		{"duckdb", "tsql", "SELECT DAYOFWEEK(d)", "SELECT (DATEPART(WEEKDAY, d) - 1)"},
		{"duckdb", "clickhouse", "SELECT DAYOFWEEK(d)", "SELECT toDayOfWeek(d, 2)"},
		// The shift is parenthesized inside a larger expression.
		{"mysql", "duckdb", "SELECT DAYOFWEEK(d) * 2", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1) * 2"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	// Round trips keep the native function.
	for _, c := range []struct{ dialect, sql string }{
		{"mysql", "SELECT DAYOFWEEK(d)"},
		{"spark", "SELECT DAYOFWEEK(d)"},
		{"snowflake", "SELECT DAYOFWEEK(d)"},
		{"duckdb", "SELECT DAYOFWEEK(d)"},
		{"tsql", "SELECT DATEPART(WEEKDAY, d)"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
}
