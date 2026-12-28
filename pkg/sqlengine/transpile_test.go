package sqlengine

import (
	"slices"
	"strings"
	"testing"
)

type transpileCase struct{ read, write, sql, want string }

func checkTranspiles(t *testing.T, cases []transpileCase) {
	t.Helper()
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}

// generatorDialects are the dialects with their own generator, used as transpile targets.
var generatorDialects = []string{
	"", "athena", "bigquery", "clickhouse", "databricks", "doris", "duckdb", "fabric", "hive",
	"mysql", "oracle", "postgres", "presto", "redshift", "snowflake", "spark", "spark2", "sqlite",
	"starrocks", "trino", "tsql",
}

// TestRedshiftDistributionPropertiesTranspile covers Redshift's DISTKEY, DISTSTYLE and SORTKEY.
// Only Redshift has them; other targets used to place them in the schema section and then fail
// with "Unsupported expression type list". They are now dropped and reported as unsupported.
func TestRedshiftDistributionPropertiesTranspile(t *testing.T) {
	t.Parallel()
	const (
		distKey   = "Unsupported property distkeyproperty"
		distStyle = "Unsupported property diststyleproperty"
		sortKey   = "Unsupported property sortkeyproperty"
	)
	cases := []struct {
		sql, postgres string
		// reported are the drops reported under UnsupportedLevel Raise, in order.
		reported []string
	}{
		{"CREATE TABLE t (a INTEGER) DISTKEY(a)", "CREATE TABLE t (a INT)", []string{distKey}},
		{"CREATE TABLE t (a INTEGER) SORTKEY(a)", "CREATE TABLE t (a INT)", []string{sortKey}},
		{"CREATE TABLE t (a INTEGER) DISTSTYLE EVEN", "CREATE TABLE t (a INT)", []string{distStyle}},
		{"CREATE TABLE t (a INTEGER, b INTEGER) DISTKEY(a) SORTKEY(a, b)", "CREATE TABLE t (a INT, b INT)", []string{distKey, sortKey}},
		{"CREATE TABLE t (a INTEGER) DISTSTYLE KEY DISTKEY(a) COMPOUND SORTKEY(a)", "CREATE TABLE t (a INT)", []string{distStyle, distKey, sortKey}},
		{"CREATE TABLE t DISTSTYLE ALL AS SELECT 1 AS a", "CREATE TABLE t AS SELECT 1 AS a", []string{distStyle}},
	}
	raise := ErrorLevelRaise
	for _, c := range cases {
		e, err := MustDialect("redshift").ParseOne(c.sql, nil)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got, err := MustDialect("redshift").Generate(e, nil); err != nil || got != c.sql {
			t.Errorf("[redshift] %s: got %q, %v", c.sql, got, err)
		}
		for _, w := range generatorDialects {
			if w == "redshift" {
				continue
			}
			got, err := MustDialect(w).Generate(e, nil)
			if err != nil {
				t.Errorf("[redshift -> %s] %s: %v", w, c.sql, err)
				continue
			}
			// Targets differ in how they write the rest of the statement; the properties must be gone.
			for _, kw := range []string{"DISTKEY", "DISTSTYLE", "SORTKEY"} {
				if strings.Contains(got, kw) {
					t.Errorf("[redshift -> %s] %s: kept %s: %s", w, c.sql, kw, got)
				}
			}
			if w == "postgres" && got != c.postgres {
				t.Errorf("[redshift -> postgres] %s:\n got %s\nwant %s", c.sql, got, c.postgres)
			}
			// T-SQL writes CTAS as SELECT ... INTO, which drops every property without a report.
			if (w == "tsql" || w == "fabric") && strings.Contains(c.sql, " AS SELECT") {
				continue
			}
			_, err = MustDialect(w).Generate(e, &GenerateOptions{UnsupportedLevel: &raise, MaxUnsupported: 10})
			var reported []string
			if err != nil {
				reported = strings.Split(err.Error(), "\n\n")
			}
			if !slices.Equal(reported, c.reported) {
				t.Errorf("[redshift -> %s] %s:\n reported %q\n want     %q", w, c.sql, reported, c.reported)
			}
		}
	}
}

// TestRegexpReplaceDefaultReplacement covers Oracle's and Snowflake's two-argument
// REGEXP_REPLACE(s, pattern), which removes the matches. Spark, Databricks and BigQuery used to
// fail with "'replacement'", and Postgres and Redshift wrote REGEXP_REPLACE(s, 'x', 'g'), which
// replaces every match with the letter g.
func TestRegexpReplaceDefaultReplacement(t *testing.T) {
	t.Parallel()
	sql := "SELECT REGEXP_REPLACE(s, 'x') FROM t"
	want := map[string]string{
		"bigquery":   "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"spark":      "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"spark2":     "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"databricks": "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"hive":       "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"postgres":   "SELECT REGEXP_REPLACE(s, 'x', '', 'g') FROM t",
		"redshift":   "SELECT REGEXP_REPLACE(s, 'x', '') FROM t",
		"duckdb":     "SELECT REGEXP_REPLACE(s, 'x', '', 'g') FROM t",
	}
	for _, read := range []string{"oracle", "snowflake"} {
		for write, w := range want {
			checkTranspiles(t, []transpileCase{{read, write, sql, w}})
		}
	}
	// An explicit replacement is kept as written.
	checkTranspiles(t, []transpileCase{
		{"oracle", "postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 'g') FROM t"},
		{"oracle", "spark", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t"},
		{"oracle", "bigquery", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t"},
	})
}

// TestRedshiftRegexpReplace covers Redshift's REGEXP_REPLACE(source, pattern, replacement,
// position, parameters), which replaces every match. It was read and written as Postgres's, whose
// 4th argument may be flags and which replaces one match without 'g': Redshift's own calls became
// single replacements elsewhere, and other dialects' calls got a 'g' or an occurrence Redshift
// rejects.
func TestRedshiftRegexpReplace(t *testing.T) {
	t.Parallel()
	checkTranspiles(t, []transpileCase{
		{"redshift", "redshift", "SELECT REGEXP_REPLACE(s, 'x', 'y', 3) FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 3) FROM t"},
		{"redshift", "redshift", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'i') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'i') FROM t"},
		{"redshift", "postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 'g') FROM t"},
		{"redshift", "postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'i') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'ig') FROM t"},
		{"redshift", "snowflake", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t"},
		{"snowflake", "redshift", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y') FROM t"},
		{"snowflake", "redshift", "SELECT REGEXP_REPLACE(s, 'x', 'y', 2, 0, 'i') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 2, 'i') FROM t"},
		{"postgres", "redshift", "SELECT REGEXP_REPLACE(s, 'x', 'y', 'gi') FROM t", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'i') FROM t"},
	})

	// A 'g' flag or an occurrence of 0 replaces every match, as Redshift does: nothing to report.
	raise := ErrorLevelRaise
	for _, c := range []struct{ read, sql, want string }{
		{"postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y', 'gi')", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 'i')"},
		{"postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y', 'g')", "SELECT REGEXP_REPLACE(s, 'x', 'y')"},
		{"snowflake", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 0)", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1)"},
	} {
		e, err := MustDialect(c.read).ParseOne(c.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := MustDialect("redshift").Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err != nil || got != c.want {
			t.Errorf("[%s -> redshift] %s: got %s, %v; want %s", c.read, c.sql, got, err, c.want)
		}
	}

	// Redshift cannot replace only one match, nor take other flags.
	for _, c := range []struct{ read, sql, msg string }{
		{"postgres", "SELECT REGEXP_REPLACE(s, 'x', 'y')", "REGEXP_REPLACE of a single occurrence is unsupported in Redshift"},
		{"snowflake", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 2)", "REGEXP_REPLACE of a single occurrence is unsupported in Redshift"},
		{"snowflake", "SELECT REGEXP_REPLACE(s, 'x', 'y', 1, 0, 'm')", "REGEXP_REPLACE flags m are unsupported in Redshift"},
	} {
		e, err := MustDialect(c.read).ParseOne(c.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := MustDialect("redshift").Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("[%s -> redshift] %s: got %v, want a report containing %q", c.read, c.sql, err, c.msg)
		}
	}
}
