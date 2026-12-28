package sqlengine

import "testing"

func TestSnowflakeMakeInterval(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ sql, want string }{
		{"d + make_interval(days => n + 1)", "DATEADD(DAY, n + 1, d)"},
		{"ts - make_interval(secs => 1.25, days => n)", "DATEADD(MICROSECOND, -(ROUND((1.25) * 1000000)), DATEADD(DAY, -(n), ts))"},
		{"make_interval(1, 2) + d", "DATEADD(MONTH, (1) * 12 + (2), d)"},
		{"d + make_interval()", "d"},
		{"DATE '2024-01-01' + make_interval(days => 1)", "DATEADD(DAY, 1, CAST(CAST('2024-01-01' AS DATE) AS TIMESTAMPNTZ))"},
		{"DATE '2024-01-01' - make_interval()", "CAST(CAST('2024-01-01' AS DATE) AS TIMESTAMPNTZ)"},
	} {
		if got := transpileOne(t, "postgres", "snowflake", "SELECT "+c.sql); got != "SELECT "+c.want {
			t.Errorf("%s: got %s, want %s", c.sql, got, c.want)
		}
	}
}
