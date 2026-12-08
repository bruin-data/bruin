package sqlengine

import "testing"

// TestDateDiffBoundariesToPostgres checks that BigQuery's and Snowflake's DATE_DIFF, which count
// unit boundaries, keep counting them in Postgres, including weeks that start on Sunday.
func TestDateDiffBoundariesToPostgres(t *testing.T) {
	t.Parallel()
	weekDiff := func(a, b, shift string) string {
		return "CAST(EXTRACT(days FROM (DATE_TRUNC('WEEK', CAST(" + a + " AS TIMESTAMP)" + shift + ") - DATE_TRUNC('WEEK', CAST(" + b + " AS TIMESTAMP)" + shift + "))) / 7 AS BIGINT)"
	}
	cases := []struct{ read, sql, want string }{
		{"bigquery", "SELECT DATE_DIFF(a, b, WEEK)", "SELECT " + weekDiff("a", "b", " + INTERVAL '1 DAY'")},
		{"bigquery", "SELECT DATE_DIFF(a, b, ISOWEEK)", "SELECT " + weekDiff("a", "b", "")},
		{"bigquery", "SELECT DATE_DIFF(a, b, WEEK(MONDAY))", "SELECT " + weekDiff("a", "b", "")},
		{"bigquery", "SELECT DATE_DIFF(a, b, WEEK(WEDNESDAY))", "SELECT " + weekDiff("a", "b", " + INTERVAL '5 DAY'")},
		{"snowflake", "SELECT DATEDIFF(week, a, b)", "SELECT " + weekDiff("b", "a", "")},
		{"snowflake", "SELECT DATEDIFF(hour, a, b)", "SELECT CAST(EXTRACT(epoch FROM DATE_TRUNC('HOUR', CAST(b AS TIMESTAMP)) - DATE_TRUNC('HOUR', CAST(a AS TIMESTAMP))) / 3600 AS BIGINT)"},
		// Days stay a date subtraction.
		{"bigquery", "SELECT DATE_DIFF(a, b, DAY)", "SELECT (CAST(a AS DATE) - CAST(b AS DATE))"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, "postgres", c.sql); got != c.want {
			t.Errorf("[%s -> postgres] %s:\n got %s\nwant %s", c.read, c.sql, got, c.want)
		}
	}
}
