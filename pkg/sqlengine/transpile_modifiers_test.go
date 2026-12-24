package sqlengine

import (
	"strings"
	"testing"
)

// TestTranspileKeepsDroppedModifiers covers modifiers that used to vanish without a report when
// transpiling, each changing what the query returns:
//   - Spark's EXISTS(array, x -> predicate) lost its predicate, so it tested for a non-empty array;
//   - ARRAY_AGG(x IGNORE NULLS) lost IGNORE NULLS in DuckDB and Postgres, whose ARRAY_AGG keeps
//     NULLs, so NULLs were aggregated;
//   - Snowflake's TRY_TO_NUMBER became a plain CAST, which fails where it returned NULL.
//
// The DuckDB outputs were executed in DuckDB 2.0.1 to check their values.
func TestTranspileKeepsDroppedModifiers(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		// EXISTS with a lambda predicate.
		{"databricks", "duckdb", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT (ARRAY_LENGTH(LIST_FILTER(col, LAMBDA x : 1 <= x)) <> 0) FROM t"},
		{"databricks", "postgres", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT (CARDINALITY(CASE WHEN col IS NULL THEN NULL ELSE ARRAY(SELECT x FROM UNNEST(col) AS _t0(x) WHERE 1 <= x) END) <> 0) FROM t"},
		{"databricks", "bigquery", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT (ARRAY_LENGTH(CASE WHEN col IS NULL THEN NULL ELSE ARRAY(SELECT x FROM UNNEST(col) AS x WHERE 1 <= x) END) <> 0) FROM t"},
		// UNNEST(NULL) has no rows, so filtering a NULL array must not make it empty; an array
		// literal is never NULL.
		{"databricks", "postgres", "SELECT FILTER(col, x -> x > 0) FROM t", "SELECT CASE WHEN col IS NULL THEN NULL ELSE ARRAY(SELECT x FROM UNNEST(col) AS _t0(x) WHERE x > 0) END FROM t"},
		{"databricks", "bigquery", "SELECT EXISTS(ARRAY(1, 2), x -> x > 1)", "SELECT (ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST([1, 2]) AS x WHERE x > 1)) <> 0)"},
		{"databricks", "clickhouse", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT (LENGTH(arrayFilter(x -> 1 <= x, col)) <> 0) FROM t"},
		{"databricks", "trino", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT ANY_MATCH(col, x -> 1 <= x) FROM t"},
		{"databricks", "spark", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT EXISTS(col, x -> 1 <= x) FROM t"},
		{"databricks", "snowflake", "SELECT EXISTS(col, x -> 1 <= x) FROM t", "SELECT EXISTS(col, x -> 1 <= x) FROM t"},
		{"databricks", "duckdb", "SELECT * FROM t WHERE EXISTS(SELECT 1 FROM u)", "SELECT * FROM t WHERE EXISTS(SELECT 1 FROM u)"},
		// Postgres sizes a one-dimensional array with CARDINALITY: ARRAY_LENGTH(a, 1) is NULL when
		// the array is empty. Redshift arrays are SUPER values, sized with GET_ARRAY_LENGTH.
		{"snowflake", "postgres", "SELECT ARRAY_SIZE(a) FROM t", "SELECT CARDINALITY(a) FROM t"},
		{"snowflake", "redshift", "SELECT ARRAY_SIZE(a) FROM t", "SELECT GET_ARRAY_LENGTH(a) FROM t"},
		{"postgres", "postgres", "SELECT ARRAY_LENGTH(a, 1), ARRAY_LENGTH(a, 2) FROM t", "SELECT ARRAY_LENGTH(a, 1), ARRAY_LENGTH(a, 2) FROM t"},
		// ARRAY_AGG ... IGNORE NULLS.
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(x IGNORE NULLS) FROM t", "SELECT ARRAY_AGG(x) FILTER(WHERE x IS NOT NULL) FROM t"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(x IGNORE NULLS ORDER BY y) FROM t", "SELECT ARRAY_AGG(x ORDER BY y NULLS FIRST) FILTER(WHERE x IS NOT NULL) FROM t"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(DISTINCT x IGNORE NULLS) FROM t", "SELECT ARRAY_AGG(DISTINCT x) FILTER(WHERE x IS NOT NULL) FROM t"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(x IGNORE NULLS ORDER BY z) FILTER (WHERE y > 0) FROM t", "SELECT ARRAY_AGG(x ORDER BY z NULLS FIRST) FILTER(WHERE y > 0 AND NOT x IS NULL) FROM t"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(DISTINCT x IGNORE NULLS) FILTER (WHERE y > 0) FROM t", "SELECT ARRAY_AGG(DISTINCT x) FILTER(WHERE y > 0 AND NOT x IS NULL) FROM t"},
		// An input without a column can still be NULL.
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(CAST(NULL AS INT64) IGNORE NULLS) FROM t", "SELECT ARRAY_AGG(CAST(NULL AS BIGINT)) FILTER(WHERE CAST(NULL AS BIGINT) IS NOT NULL) FROM t"},
		{"bigquery", "postgres", "SELECT ARRAY_AGG(x IGNORE NULLS) FROM t", "SELECT ARRAY_AGG(x) FILTER(WHERE x IS NOT NULL) FROM t"},
		{"bigquery", "postgres", "SELECT ARRAY_AGG(x IGNORE NULLS) FILTER (WHERE y > 0) FROM t", "SELECT ARRAY_AGG(x) FILTER(WHERE y > 0 AND NOT x IS NULL) FROM t"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(x) FROM t", "SELECT ARRAY_AGG(x) FROM t"},
		{"bigquery", "duckdb", "SELECT FIRST_VALUE(x IGNORE NULLS) OVER (ORDER BY y) FROM t", "SELECT FIRST_VALUE(x IGNORE NULLS) OVER (ORDER BY y NULLS FIRST) FROM t"},
		{"bigquery", "bigquery", "SELECT ARRAY_AGG(x IGNORE NULLS ORDER BY y) FROM t", "SELECT ARRAY_AGG(x IGNORE NULLS ORDER BY y) FROM t"},
		// TRY_TO_NUMBER keeps returning NULL for text that is not a number.
		{"snowflake", "trino", "SELECT TRY_TO_NUMBER(s) FROM t", "SELECT TRY_CAST(s AS DOUBLE) FROM t"},
		{"snowflake", "bigquery", "SELECT TRY_TO_NUMBER(s) FROM t", "SELECT SAFE_CAST(s AS FLOAT64) FROM t"},
		{"snowflake", "databricks", "SELECT TRY_TO_NUMBER(s) FROM t", "SELECT TRY_CAST(s AS DOUBLE) FROM t"},
		{"snowflake", "tsql", "SELECT TRY_TO_NUMBER(s) FROM t", "SELECT TRY_CAST(s AS FLOAT) FROM t"},
		{"snowflake", "duckdb", "SELECT TRY_TO_NUMBER(s) FROM t", "SELECT TRY_CAST(s AS DECIMAL(38, 0)) FROM t"},
		{"snowflake", "duckdb", "SELECT TRY_TO_NUMBER(s, 10, 2) FROM t", "SELECT TRY_CAST(s AS DECIMAL(10, 2)) FROM t"},
		{"snowflake", "trino", "SELECT TO_NUMBER(s) FROM t", "SELECT CAST(s AS DOUBLE) FROM t"},
		{"snowflake", "duckdb", "SELECT TO_NUMBER(s, 10, 2) FROM t", "SELECT CAST(s AS DECIMAL(10, 2)) FROM t"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}

	// Where the predicate cannot be rewritten, the call is kept and reported.
	raise := ErrorLevelRaise
	e, err := MustDialect("databricks").ParseOne("SELECT EXISTS(col, x -> 1 <= x) FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"snowflake", "tsql"} {
		if _, err := MustDialect(w).Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil ||
			!strings.Contains(err.Error(), "EXISTS with a lambda predicate is unsupported") {
			t.Errorf("[databricks -> %s] EXISTS with a lambda: got %v, want it reported", w, err)
		}
	}

	// The NULL checks repeat their input, so a non-deterministic input, which could give a
	// different value each time, is reported instead.
	for _, c := range []struct{ read, write, sql, msg string }{
		{"databricks", "postgres", "SELECT EXISTS(IF(RAND() < 0.5, NULL, ARRAY(1)), x -> x > 0)", "turns a NULL array into an empty one"},
		{"databricks", "bigquery", "SELECT FILTER(IF(RAND() < 0.5, NULL, ARRAY(1)), x -> x > 0)", "turns a NULL array into an empty one"},
		{"bigquery", "duckdb", "SELECT ARRAY_AGG(IF(RAND() < 0.5, NULL, 1) IGNORE NULLS) FROM t", "ARRAY_AGG of a non-deterministic value"},
		{"bigquery", "postgres", "SELECT ARRAY_AGG(IF(RAND() < 0.5, NULL, 1) IGNORE NULLS) FROM t", "ARRAY_AGG of a non-deterministic value"},
	} {
		e, err := MustDialect(c.read).ParseOne(c.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := MustDialect(c.write).Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("[%s -> %s] %s: got %v, want a report containing %q", c.read, c.write, c.sql, err, c.msg)
		}
	}
	// Spark's COLLECT_LIST of a value without a column gets no FILTER, so nothing is repeated.
	e, err = MustDialect("spark").ParseOne("SELECT COLLECT_LIST(RAND()) FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := MustDialect("duckdb").Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err != nil || got != "SELECT ARRAY_AGG(RANDOM()) FROM t" {
		t.Errorf("[spark -> duckdb] COLLECT_LIST(RAND()): got %s, %v", got, err)
	}
}
