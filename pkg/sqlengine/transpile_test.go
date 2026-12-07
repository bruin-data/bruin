package sqlengine

import (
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
	inputs := map[string]string{
		"CREATE TABLE t (a INTEGER, b INTEGER) DISTKEY(a) SORTKEY(a, b)":          "CREATE TABLE t (a INT, b INT)",
		"CREATE TABLE t (a INTEGER) DISTSTYLE KEY DISTKEY(a) COMPOUND SORTKEY(a)": "CREATE TABLE t (a INT)",
		"CREATE TABLE t DISTSTYLE ALL AS SELECT 1 AS a":                           "CREATE TABLE t AS SELECT 1 AS a",
	}
	raise := ErrorLevelRaise
	for sql, want := range inputs {
		e, err := MustDialect("redshift").ParseOne(sql, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if got, err := MustDialect("redshift").Generate(e, nil); err != nil || got != sql {
			t.Errorf("[redshift] %s: got %q, %v", sql, got, err)
		}
		for _, w := range generatorDialects {
			if w == "redshift" {
				continue
			}
			got, err := MustDialect(w).Generate(e, nil)
			if err != nil {
				t.Errorf("[redshift -> %s] %s: %v", w, sql, err)
				continue
			}
			// Targets differ in how they write the rest of the statement; the properties must be gone.
			for _, kw := range []string{"DISTKEY", "DISTSTYLE", "SORTKEY"} {
				if strings.Contains(got, kw) {
					t.Errorf("[redshift -> %s] %s: kept %s: %s", w, sql, kw, got)
				}
			}
			if w == "postgres" && got != want {
				t.Errorf("[redshift -> postgres] %s:\n got %s\nwant %s", sql, got, want)
			}
			// T-SQL writes CTAS as SELECT ... INTO, which drops every property without a report.
			if (w == "tsql" || w == "fabric") && strings.Contains(sql, " AS SELECT") {
				continue
			}
			if _, err := MustDialect(w).Generate(e, &GenerateOptions{UnsupportedLevel: &raise}); err == nil ||
				!strings.Contains(err.Error(), "Unsupported property") {
				t.Errorf("[redshift -> %s] %s: dropping a property must be reported, got %v", w, sql, err)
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
		"redshift":   "SELECT REGEXP_REPLACE(s, 'x', '', 'g') FROM t",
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
