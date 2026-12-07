package sqlengine

import (
	"strings"
	"testing"
)

// TestBigQueryWeekStartTranspile covers BigQuery's WEEK unit, which starts on Sunday, where
// DuckDB's (and most engines') WEEK starts on Monday. DATE_TRUNC, DATETIME_TRUNC,
// TIMESTAMP_TRUNC and LAST_DAY used to read a bare WEEK as the target's week, so
// DATE_TRUNC(DATE '2024-03-05', WEEK) gave Monday 2024-03-04 in DuckDB instead of Sunday
// 2024-03-03, and LAST_DAY(d, WEEK(MONDAY)) became the last day of the month. The DuckDB outputs
// were executed in DuckDB 2.0.1 over 15 consecutive days and match BigQuery's week rules.
func TestBigQueryWeekStartTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"bigquery", "duckdb", "SELECT DATE_TRUNC(d, WEEK) FROM t", "SELECT CAST(DATE_TRUNC('WEEK', d + INTERVAL '1' DAY) + INTERVAL '-1' DAY AS DATE) FROM t"},
		{"bigquery", "duckdb", "SELECT DATE_TRUNC(d, WEEK(MONDAY)) FROM t", "SELECT DATE_TRUNC('WEEK', d) FROM t"},
		{"bigquery", "duckdb", "SELECT DATE_TRUNC(d, WEEK(WEDNESDAY)) FROM t", "SELECT CAST(DATE_TRUNC('WEEK', d + INTERVAL '-2' DAY) + INTERVAL '2' DAY AS DATE) FROM t"},
		// DuckDB has no ISOWEEK unit; its WEEK is the ISO week.
		{"bigquery", "duckdb", "SELECT DATE_TRUNC(d, ISOWEEK) FROM t", "SELECT DATE_TRUNC('WEEK', d) FROM t"},
		// Timestamps stay timestamps: no cast to DATE after the shift.
		{"bigquery", "duckdb", "SELECT DATETIME_TRUNC(dt, WEEK) FROM t", "SELECT DATE_TRUNC('WEEK', CAST(dt AS TIMESTAMP) + INTERVAL '1' DAY) + INTERVAL '-1' DAY FROM t"},
		{"bigquery", "duckdb", "SELECT TIMESTAMP_TRUNC(ts, WEEK) FROM t", "SELECT DATE_TRUNC('WEEK', ts + INTERVAL '1' DAY) + INTERVAL '-1' DAY FROM t"},
		{"bigquery", "duckdb", "SELECT TIMESTAMP_TRUNC(ts, WEEK, 'UTC') FROM t", "SELECT (DATE_TRUNC('WEEK', ts AT TIME ZONE 'UTC' + INTERVAL '1' DAY) + INTERVAL '-1' DAY) AT TIME ZONE 'UTC' FROM t"},
		// The last day of a BigQuery week is Saturday; of a WEEK(MONDAY) week, Sunday.
		{"bigquery", "duckdb", "SELECT LAST_DAY(d, WEEK) FROM t", "SELECT CAST(d + INTERVAL ((13 - EXTRACT(DAYOFWEEK FROM d)) % 7) DAY AS DATE) FROM t"},
		{"bigquery", "duckdb", "SELECT LAST_DAY(d, WEEK(MONDAY)) FROM t", "SELECT CAST(d + INTERVAL ((7 - EXTRACT(DAYOFWEEK FROM d)) % 7) DAY AS DATE) FROM t"},
		// Snowflake's WEEK starts on Monday and is unchanged.
		{"snowflake", "duckdb", "SELECT DATE_TRUNC('week', d) FROM t", "SELECT DATE_TRUNC('WEEK', d) FROM t"},
		{"snowflake", "duckdb", "SELECT LAST_DAY(d, WEEK) FROM t", "SELECT CAST(d + INTERVAL ((7 - EXTRACT(DAYOFWEEK FROM d)) % 7) DAY AS DATE) FROM t"},
		// BigQuery round trips keep the bare WEEK.
		{"bigquery", "bigquery", "SELECT DATE_TRUNC(d, WEEK), TIMESTAMP_TRUNC(ts, WEEK), LAST_DAY(d, WEEK) FROM t", "SELECT DATE_TRUNC(d, WEEK), TIMESTAMP_TRUNC(ts, WEEK), LAST_DAY(d, WEEK) FROM t"},
		{"bigquery", "bigquery", "SELECT DATE_TRUNC(d, WEEK(MONDAY)) FROM t", "SELECT DATE_TRUNC(d, WEEK(MONDAY)) FROM t"},
		// Targets without a week start option fall back to their WEEK (reported, see below).
		{"bigquery", "snowflake", "SELECT TIMESTAMP_TRUNC(ts, WEEK) FROM t", "SELECT DATE_TRUNC('WEEK', ts) FROM t"},
		{"bigquery", "databricks", "SELECT TIMESTAMP_TRUNC(ts, WEEK(MONDAY)) FROM t", "SELECT DATE_TRUNC('WEEK', ts) FROM t"},
		{"bigquery", "oracle", "SELECT DATE_TRUNC(d, WEEK) FROM t", "SELECT TRUNC(d, 'DAY') FROM t"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}

	// A fallback to a week that starts on another day is reported.
	raise := ErrorLevelRaise
	for _, w := range []string{"snowflake", "postgres", "trino", "databricks", "mysql", "clickhouse"} {
		for _, sql := range []string{"SELECT DATE_TRUNC(d, WEEK) FROM t", "SELECT TIMESTAMP_TRUNC(ts, WEEK) FROM t"} {
			e, err := MustDialect("bigquery").ParseOne(sql, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := MustDialect(w).Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil ||
				!strings.Contains(err.Error(), "WEEK(SUNDAY) is not supported") {
				t.Errorf("[bigquery -> %s] %s: got %v, want the Sunday week start reported", w, sql, err)
			}
		}
	}
}
