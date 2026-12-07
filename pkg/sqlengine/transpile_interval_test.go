package sqlengine

import (
	"strings"
	"testing"
)

// TestIntervalOfExpressionTranspile covers intervals of a non-constant value written for
// Postgres, Redshift and Snowflake, whose INTERVAL takes a single constant string. DuckDB's
// d + INTERVAL (n % 7) DAY became d + INTERVAL DAY, dropping the value, and INTERVAL n DAY became
// INTERVAL 'n DAY', the column's name as text. Postgres and Redshift now multiply one unit by
// the value; the Postgres outputs parse with pglast and give the source's dates in DuckDB.
func TestIntervalOfExpressionTranspile(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"duckdb", "postgres", "SELECT d + INTERVAL (n % 7) DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * (n % 7)) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL n DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * n) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL (-n) HOUR FROM t", "SELECT d + (INTERVAL '1 HOUR' * (-n)) FROM t"},
		{"duckdb", "postgres", "SELECT d - INTERVAL (-5) DAY FROM t", "SELECT d - (INTERVAL '1 DAY' * (-5)) FROM t"},
		{"duckdb", "postgres", "SELECT d + INTERVAL (n) QUARTER FROM t", "SELECT d + (INTERVAL '3 MONTH' * (n)) FROM t"},
		{"duckdb", "redshift", "SELECT d + INTERVAL (n % 7) DAY FROM t", "SELECT d + (INTERVAL '1 DAY' * (n % 7)) FROM t"},
		// Constants keep the single string.
		{"duckdb", "postgres", "SELECT d + INTERVAL 5 DAY, d + INTERVAL '5' DAY, d + INTERVAL '5 days' FROM t", "SELECT d + INTERVAL '5 DAY', d + INTERVAL '5 DAY', d + INTERVAL '5 DAYS' FROM t"},
		{"duckdb", "snowflake", "SELECT d + INTERVAL 5 DAY FROM t", "SELECT d + INTERVAL '5 DAY' FROM t"},
		{"postgres", "postgres", "SELECT d + INTERVAL '1 day' * n FROM t", "SELECT d + INTERVAL '1 DAY' * n FROM t"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}

	// Snowflake's interval constants cannot be multiplied, so the value has no form there.
	raise := ErrorLevelRaise
	e, err := MustDialect("duckdb").ParseOne("SELECT d + INTERVAL (n % 7) DAY FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MustDialect("snowflake").Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil ||
		!strings.Contains(err.Error(), "INTERVAL of a non-constant value is unsupported in Snowflake") {
		t.Errorf("[duckdb -> snowflake] INTERVAL (n %% 7) DAY: got %v, want it reported", err)
	}
}
