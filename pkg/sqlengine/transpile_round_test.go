package sqlengine

import (
	"slices"
	"testing"
)

func TestTSQLRoundFlag(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ write, sql, want string }{
		{"duckdb", "SELECT ROUND(1.99,1,1), ROUND(-1.99,1,-2), ROUND(1.99,1,0)", "SELECT TRUNC(1.99, 1), TRUNC(-1.99, 1), ROUND(1.99, 1)"},
		{"postgres", "SELECT ROUND(x,2,f)", "SELECT CASE WHEN f IS NULL THEN NULL WHEN f = 0 THEN ROUND(x, 2) ELSE TRUNC(x, 2) END"},
		{"postgres", "SELECT ROUND(CAST(1.99 AS DOUBLE PRECISION),1,(SELECT 1))", "SELECT CASE WHEN (SELECT 1) IS NULL THEN NULL WHEN (SELECT 1) = 0 THEN ROUND(CAST(CAST(1.99 AS DOUBLE PRECISION) AS DECIMAL), 1) ELSE TRUNC(CAST(CAST(1.99 AS DOUBLE PRECISION) AS DECIMAL), 1) END"},
		{"tsql", "SELECT ROUND(x, 2, 1)", "SELECT ROUND(x, 2, 1)"},
	} {
		if got := transpileOne(t, "tsql", c.write, c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}

// TestRoundHalfEven checks rounding halves to even across dialects: Postgres's ROUND of a
// double, DuckDB's ROUND_EVEN, Spark's BROUND, ClickHouse's roundBankers, and the mode argument
// of Snowflake and BigQuery. Other ROUNDs round halves away from zero.
func TestRoundHalfEven(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"postgres", "duckdb", "SELECT ROUND(x::float8), ROUND(CAST(x AS REAL)), ROUND(x), ROUND(2.5)", "SELECT ROUND_EVEN(CAST(x AS DOUBLE), 0), ROUND_EVEN(CAST(x AS REAL), 0), ROUND(x), ROUND(2.5)"},
		{"postgres", "spark", "SELECT ROUND(CAST(x AS DOUBLE PRECISION))", "SELECT BROUND(CAST(x AS DOUBLE))"},
		// The type is inferred through parentheses and arithmetic.
		{"postgres", "duckdb", "SELECT ROUND((x::float8)), ROUND(x::float8 * 2)", "SELECT ROUND_EVEN((CAST(x AS DOUBLE)), 0), ROUND_EVEN(CAST(x AS DOUBLE) * 2, 0)"},
		{"postgres", "postgres", "SELECT ROUND((2.5::float8))", "SELECT ROUND((CAST(2.5 AS DOUBLE PRECISION)))"},
		// Postgres has exact forms of SQRT, POWER and AVG, so a function's result is not assumed
		// to be floating-point.
		{"postgres", "duckdb", "SELECT ROUND(SQRT(6.25::numeric)), ROUND(AVG(x))", "SELECT ROUND(SQRT(CAST(6.25 AS DECIMAL))), ROUND(AVG(x))"},
		// A conditional is floating-point when one of its branches is.
		{"postgres", "duckdb", "SELECT ROUND(COALESCE(2.5::float8, x)), ROUND(CASE WHEN b THEN x ELSE y::float8 END), ROUND(NULLIF(x::real, 0))", "SELECT ROUND_EVEN(COALESCE(CAST(2.5 AS DOUBLE), x), 0), ROUND_EVEN(CASE WHEN b THEN x ELSE CAST(y AS DOUBLE) END, 0), ROUND_EVEN(NULLIF(CAST(x AS REAL), 0), 0)"},
		// Redshift does not document its ties, so its ROUND keeps none.
		{"redshift", "duckdb", "SELECT ROUND(CAST(x AS DOUBLE PRECISION))", "SELECT ROUND(CAST(x AS DOUBLE))"},
		{"postgres", "clickhouse", "SELECT ROUND(CAST(x AS DOUBLE PRECISION))", "SELECT roundBankers(CAST(x AS Nullable(Float64)))"},
		{"duckdb", "postgres", "SELECT ROUND(CAST(x AS DOUBLE)), ROUND(x)", "SELECT ROUND(CAST(CAST(x AS DOUBLE PRECISION) AS DECIMAL)), ROUND(x)"},
		{"duckdb", "spark", "SELECT ROUND_EVEN(x, 1), ROUND(x, 1)", "SELECT BROUND(x, 1), ROUND(x, 1)"},
		{"spark", "duckdb", "SELECT BROUND(x), BROUND(x, 2)", "SELECT ROUND_EVEN(x, 0), ROUND_EVEN(x, 2)"},
		{"clickhouse", "duckdb", "SELECT roundBankers(x)", "SELECT ROUND_EVEN(x, 0)"},
		{"clickhouse", "postgres", "SELECT round(2.5), round(-2.5), round(2)", "SELECT ROUND(CAST(2.5 AS DOUBLE PRECISION)), ROUND(CAST(-2.5 AS DOUBLE PRECISION)), ROUND(2)"},
		{"clickhouse", "postgres", "SELECT round(CAST(2.5 AS Float64)), round(CAST(-2.5 AS Float32)), round(CAST(2.5 AS Decimal(4, 1)))", "SELECT ROUND(CAST(2.5 AS DOUBLE PRECISION)), ROUND(CAST(-2.5 AS REAL)), ROUND(CAST(2.5 AS DECIMAL(4, 1)))"},
		{"clickhouse", "duckdb", "SELECT round(CAST(x AS Float64), 1), round(x)", "SELECT ROUND_EVEN(CAST(x AS DOUBLE), 1), ROUND(x)"},
		{"snowflake", "spark", "SELECT ROUND(x, 1, 'HALF_TO_EVEN')", "SELECT BROUND(x, 1)"},
		{"snowflake", "bigquery", "SELECT ROUND(x, 1, 'HALF_TO_EVEN')", "SELECT ROUND(x, 1, 'ROUND_HALF_EVEN')"},
		{"bigquery", "snowflake", "SELECT ROUND(CAST(x AS NUMERIC), 1, 'ROUND_HALF_EVEN')", "SELECT ROUND(CAST(x AS DECIMAL), 1, 'HALF_TO_EVEN')"},
		{"duckdb", "snowflake", "SELECT ROUND_EVEN(x, 0)", "SELECT ROUND(x, 0, 'HALF_TO_EVEN')"},
		// T-SQL's third argument truncates; it is not a rounding mode.
		{"tsql", "tsql", "SELECT ROUND(x, 2, 1)", "SELECT ROUND(x, 2, 1)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	for _, c := range []struct{ dialect, sql string }{
		{"postgres", "SELECT ROUND(CAST(x AS DOUBLE PRECISION)), ROUND(x), ROUND(x, 2)"},
		{"postgres", "SELECT ROUND(COALESCE(CAST(2.5 AS DOUBLE PRECISION), x)), ROUND(SQRT(2.5)), ROUND(2.5)"},
		{"redshift", "SELECT ROUND(CAST(x AS DOUBLE PRECISION)), ROUND(x, 2)"},
		{"duckdb", "SELECT ROUND_EVEN(x, 1), ROUND(x)"},
		{"spark", "SELECT BROUND(x, 2), ROUND(x)"},
		{"snowflake", "SELECT ROUND(x, 1, 'HALF_TO_EVEN'), ROUND(x, 1, 'HALF_AWAY_FROM_ZERO')"},
		{"bigquery", "SELECT ROUND(x, 1, 'ROUND_HALF_EVEN')"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
}

// TestRoundHalfEvenUnsupported checks that a target with no way to round halves to even warns,
// instead of silently rounding them away from zero.
func TestRoundHalfEvenUnsupported(t *testing.T) { //nolint:paralleltest // Replaces the package Logger.
	var logged []string
	defer func(prev func(string)) { Logger = prev }(Logger)
	Logger = func(msg string) { logged = append(logged, msg) }

	cases := []struct{ read, write, sql, want, warning string }{
		{"postgres", "mysql", "SELECT ROUND(x::float8)", "SELECT ROUND(CAST(x AS DOUBLE))", "MySQL has no rounding half to even; rounding half away from zero"},
		{"postgres", "snowflake", "SELECT ROUND(x::float8)", "SELECT ROUND(CAST(x AS DOUBLE))", "Snowflake rounds a floating-point number half away from zero only"},
		{"postgres", "bigquery", "SELECT ROUND(x::float8)", "SELECT ROUND(CAST(x AS FLOAT64))", "BigQuery rounds a floating-point number half away from zero only"},
		{"duckdb", "postgres", "SELECT ROUND_EVEN(x, 2)", "SELECT ROUND(x, 2)", "Postgres rounds to decimal places half away from zero only"},
		{"duckdb", "bigquery", "SELECT ROUND_EVEN((CAST(x AS DOUBLE)), 0)", "SELECT ROUND((CAST(x AS FLOAT64)), 0)", "BigQuery rounds a floating-point number half away from zero only"},
		{"redshift", "redshift", "SELECT ROUND(CAST(x AS DOUBLE PRECISION))", "SELECT ROUND(CAST(x AS DOUBLE PRECISION))", ""},
	}
	for _, c := range cases {
		logged = nil
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
		var want []string
		if c.warning != "" {
			want = []string{c.warning}
		}
		if !slices.Equal(logged, want) {
			t.Errorf("[%s -> %s] warnings %q, want %q", c.read, c.write, logged, c.warning)
		}
	}
}
