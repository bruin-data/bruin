package sqlengine

import "testing"

// TestSnowflakeDateTruncKeepsInputType checks that Snowflake's DATE_TRUNC keeps its input's type
// in DuckDB, whose DATE_TRUNC returns a TIMESTAMP for a DATE.
func TestSnowflakeDateTruncKeepsInputType(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, sql, want string }{
		{"snowflake", "SELECT DATE_TRUNC('week', CAST('2024-03-05' AS DATE))", "SELECT CAST(DATE_TRUNC('WEEK', CAST('2024-03-05' AS DATE)) AS DATE)"},
		{"snowflake", "SELECT DATE_TRUNC('month', CAST(d AS DATE))", "SELECT CAST(DATE_TRUNC('MONTH', CAST(d AS DATE)) AS DATE)"},
		{"snowflake", "SELECT DATE_TRUNC('day', CAST(d AS DATE))", "SELECT CAST(DATE_TRUNC('DAY', CAST(d AS DATE)) AS DATE)"},
		{"snowflake", "SELECT DATE_TRUNC('hour', CAST(d AS DATE))", "SELECT CAST(DATE_TRUNC('HOUR', CAST(d AS DATE)) AS DATE)"},
		{"snowflake", "SELECT DATE_TRUNC('month', CAST(ts AS TIMESTAMP))", "SELECT CAST(DATE_TRUNC('MONTH', CAST(ts AS TIMESTAMP)) AS TIMESTAMP)"},
		// Without a known type there is nothing to restore.
		{"snowflake", "SELECT DATE_TRUNC('week', d)", "SELECT DATE_TRUNC('WEEK', d)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, "duckdb", c.sql); got != c.want {
			t.Errorf("[%s -> duckdb] %s:\n got %s\nwant %s", c.read, c.sql, got, c.want)
		}
	}
	// Snowflake round trips are unchanged.
	const sql = "SELECT DATE_TRUNC('WEEK', CAST(d AS DATE))"
	if got := transpileOne(t, "snowflake", "snowflake", sql); got != sql {
		t.Errorf("[snowflake -> snowflake] got %s, want %s", got, sql)
	}
}
