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

// TestTrinoFormatDatetimeTranspile checks FORMAT_DATETIME, whose format uses Joda fields where
// DATE_FORMAT uses MySQL codes. A format with a field other dialects can't write stays as is.
func TestTrinoFormatDatetimeTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd HH:mm:ss')", "SELECT STRFTIME(ts, '%Y-%m-%d %H:%M:%S')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'EEE, dd MMM yy hh:mm a')", "SELECT STRFTIME(ts, '%a, %d %b %y %I:%M %p')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'EEEE MMMM DDD')", "SELECT STRFTIME(ts, '%A %B %j')"},
		{"trino", "bigquery", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd hh:mm a')", "SELECT FORMAT_DATE('%F %I:%M %p', ts)"},
		{"presto", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd')", "SELECT STRFTIME(ts, '%Y-%m-%d')"},
		{"trino", "postgres", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd HH:mm')", "SELECT TO_CHAR(ts, 'YYYY-MM-DD HH24:MI')"},
		{"trino", "snowflake", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd')", "SELECT TO_CHAR(ts, 'yyyy-mm-DD')"},
		// Quoted text, a field with no mapping, a format that is not a literal, and a third argument.
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd''T''HH')", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd''T''HH')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'yyyy ZZ'), FORMAT_DATETIME(ts, 'MMMM d'), FORMAT_DATETIME(ts, 'y')", "SELECT FORMAT_DATETIME(ts, 'yyyy ZZ'), FORMAT_DATETIME(ts, 'MMMM d'), FORMAT_DATETIME(ts, 'y')"},
		{"trino", "bigquery", "SELECT FORMAT_DATETIME(ts, 'h:mm a'), FORMAT_DATETIME(ts, 'M/dd')", "SELECT FORMAT_DATETIME(ts, 'h:mm a'), FORMAT_DATETIME(ts, 'M/dd')"},
		{"trino", "duckdb", "SELECT FORMAT_DATETIME(ts, 'HH:mm:ss.SSS'), FORMAT_DATETIME(ts, f)", "SELECT FORMAT_DATETIME(ts, 'HH:mm:ss.SSS'), FORMAT_DATETIME(ts, f)"},
		// Trino keeps FORMAT_DATETIME and its Joda fields; DATE_FORMAT stays DATE_FORMAT.
		{"trino", "trino", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd h:mm a'), DATE_FORMAT(ts, '%Y-%m-%d')", "SELECT FORMAT_DATETIME(ts, 'yyyy-MM-dd h:mm a'), DATE_FORMAT(ts, '%Y-%m-%d')"},
		{"duckdb", "trino", "SELECT STRFTIME(ts, '%Y-%m-%d')", "SELECT DATE_FORMAT(ts, '%Y-%m-%d')"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}
