package sqlengine

import (
	"strings"
	"testing"
)

// TestIntervalOfExpressionTranspile checks that computed interval values are preserved in
// Postgres and Redshift, and become DATEADD in Snowflake.
func TestIntervalOfExpressionTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"duckdb", "postgres", "SELECT d + INTERVAL (n % 7) DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * TRUNC(n % 7)) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL (-1.9) DAY", "SELECT d + (INTERVAL '1 DAY' * TRUNC(-1.9))"},
		{"duckdb", "postgres", "SELECT d + INTERVAL n DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * n) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL (-n) HOUR FROM t", "SELECT d + (INTERVAL '1 HOUR' * (-n)) FROM t"},
		{"duckdb", "postgres", "SELECT d - INTERVAL (-5) DAY FROM t", "SELECT d - (INTERVAL '1 DAY' * (-5)) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL (n) QUARTER FROM t", "SELECT d + (INTERVAL '3 MONTH' * (n)) FROM t"},
		{"duckdb", "redshift", "SELECT d + INTERVAL (n % 7) DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * (n % 7)) FROM t"},
		// Constants keep the single string.
		{"duckdb", "postgres", "SELECT d + INTERVAL 5 DAY, d + INTERVAL '5' DAY, d + INTERVAL '5 days' FROM t", "SELECT d + INTERVAL '5 DAY', d + INTERVAL '5 DAY', d + INTERVAL '5 DAYS' FROM t"},
		{"duckdb", "snowflake", "SELECT d + INTERVAL 5 DAY FROM t", "SELECT d + INTERVAL '5 DAY' FROM t"},
		{"postgres", "postgres", "SELECT d + INTERVAL '1 day' * n FROM t", "SELECT d + INTERVAL '1 DAY' * n FROM t"},
		// Snowflake's interval constants cannot be multiplied, so date arithmetic becomes DATEADD.
		{"duckdb", "snowflake", "SELECT d + INTERVAL (n % 7) DAY, d - INTERVAL (n) HOUR, INTERVAL (n) DAY + d FROM t", "SELECT DATEADD(DAY, n % 7, d), DATEADD(HOUR, n * -1, d), DATEADD(DAY, n, d) FROM t"},
		{"duckdb", "snowflake", "SELECT d - INTERVAL (n + 1) WEEK FROM t", "SELECT DATEADD(WEEK, (n + 1) * -1, d) FROM t"},
		{"postgres", "snowflake", "SELECT d + n * INTERVAL '1 day', ts - INTERVAL '2 hours' * (n + 1), d + INTERVAL '1 day' FROM t", "SELECT DATEADD(DAY, n, d), DATEADD(HOURS, ((n + 1) * 2) * -1, ts), d + INTERVAL '1 DAY' FROM t"},
		{"snowflake", "snowflake", "SELECT d + INTERVAL '3 DAY', a - b, DATEADD(DAY, n, d) FROM t", "SELECT d + INTERVAL '3 DAY', a - b, DATEADD(DAY, n, d) FROM t"},
		// In a chain, each computed interval becomes DATEADD around the part before it.
		{"duckdb", "snowflake", "SELECT d + INTERVAL (n) DAY + INTERVAL '3' DAY FROM t", "SELECT DATEADD(DAY, n, d) + INTERVAL '3 DAY' FROM t"},
		{"duckdb", "snowflake", "SELECT d - INTERVAL (n) DAY - INTERVAL '3' DAY - INTERVAL '1' HOUR FROM t", "SELECT DATEADD(DAY, n * -1, d) - INTERVAL '3 DAY' - INTERVAL '1 HOUR' FROM t"},
		{"duckdb", "snowflake", "SELECT d + INTERVAL '3' DAY + INTERVAL (n) DAY FROM t", "SELECT DATEADD(DAY, n, d + INTERVAL '3 DAY') FROM t"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}

	// Outside date arithmetic, Snowflake has no form for the value, also when it is added to
	// another interval rather than to a date.
	raise := ErrorLevelRaise
	for _, sql := range []string{"SELECT INTERVAL (n % 7) DAY FROM t", "SELECT d + (INTERVAL (n) DAY + INTERVAL '3' DAY) FROM t"} {
		e, err := MustDialect("duckdb").ParseOne(sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := MustDialect("snowflake").Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil ||
			!strings.Contains(err.Error(), "INTERVAL of a non-constant value is unsupported in Snowflake") {
			t.Errorf("[duckdb -> snowflake] %s: got %v, want it reported", sql, err)
		}
	}
}
