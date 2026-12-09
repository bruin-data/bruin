package sqlengine

import "testing"

// TestClickHouseTimeFormatTranspile checks ClickHouse's own format codes: %i is the minute, %M the
// month name and %W the weekday name, where strftime uses %M, %B and %A.
func TestClickHouseTimeFormatTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"clickhouse", "duckdb", "SELECT formatDateTime(ts, '%Y-%m-%d %H:%i:%S')", "SELECT STRFTIME(ts, '%Y-%m-%d %H:%M:%S')"},
		{"clickhouse", "duckdb", "SELECT formatDateTime(ts, '%M %W %%')", "SELECT STRFTIME(ts, '%B %A %%')"},
		{"clickhouse", "bigquery", "SELECT formatDateTime(ts, '%H:%i')", "SELECT FORMAT_DATE('%H:%M', ts)"},
		{"duckdb", "clickhouse", "SELECT STRFTIME(ts, '%H:%M %B %A')", "SELECT formatDateTime(ts, '%H:%i %M %W')"},
		{"clickhouse", "clickhouse", "SELECT formatDateTime(ts, '%H:%i %M %W')", "SELECT formatDateTime(ts, '%H:%i %M %W')"},
		{"clickhouse", "clickhouse", "SELECT parseDateTime(s, '%Y-%m-%d %H:%i:%s')", "SELECT parseDateTime(s, '%Y-%m-%d %H:%i:%s')"},
		// A format that is not a string literal is not mapped either way.
		{"clickhouse", "clickhouse", "SELECT parseDateTime(s, ('%M %d %Y')), parseDateTime(s, f)", "SELECT parseDateTime(s, ('%M %d %Y')), parseDateTime(s, f)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}
