package sqlengine

import (
	"slices"
	"testing"
)

// TestGeneratorWarnings covers the unsupported-feature messages of a transpile at the default
// ErrorLevelWarn. They used to be dropped, so a BigQuery PIVOT written for Postgres vanished from
// the query with no sign anything was lost. They now go to Logger and are returned by Warnings.
func TestGeneratorWarnings(t *testing.T) { //nolint:paralleltest // Replaces the package Logger.
	var logged []string
	defer func(prev func(string)) { Logger = prev }(Logger)
	Logger = func(msg string) { logged = append(logged, msg) }

	pivot, err := MustDialect("bigquery").ParseOne("SELECT * FROM t PIVOT (SUM(v) FOR k IN ('a', 'b'))", nil)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := MustDialect("bigquery").ParseOne("SELECT * FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}

	g := MustDialect("postgres").NewGenerator(nil)
	out, err := g.Generate(pivot, true)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"PIVOT unsupported"}
	if out != "SELECT * FROM t" || !slices.Equal(g.Warnings(), want) || !slices.Equal(logged, want) {
		t.Errorf("PIVOT to Postgres: got %q, warnings %q, logged %q; want warnings and log %q", out, g.Warnings(), logged, want)
	}

	// Athena renders through a Trino generator; its warnings are the caller's too.
	logged = nil
	athena := MustDialect("athena").NewGenerator(nil)
	if _, err := athena.Generate(pivot, true); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(athena.Warnings(), want) || !slices.Equal(logged, want) {
		t.Errorf("PIVOT to Athena: got warnings %q, logged %q; want %q", athena.Warnings(), logged, want)
	}

	// Each Generate reports only its own warnings.
	logged = nil
	if _, err := g.Generate(plain, true); err != nil {
		t.Fatal(err)
	}
	if len(g.Warnings()) != 0 || len(logged) != 0 {
		t.Errorf("plain SELECT: got warnings %q, logged %q; want none", g.Warnings(), logged)
	}

	// ErrorLevelIgnore still collects them, without logging.
	ignore := ErrorLevelIgnore
	g = MustDialect("postgres").NewGenerator(&GenerateOptions{UnsupportedLevel: &ignore})
	if _, err := g.Generate(pivot, true); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(g.Warnings(), want) || len(logged) != 0 {
		t.Errorf("ErrorLevelIgnore: got warnings %q, logged %q; want warnings %q and no log", g.Warnings(), logged, want)
	}
}

// TestGenerateVerify checks the Verify option, which re-parses the generated SQL with the target
// dialect and reports output that does not parse or parses only as an opaque Command.
func TestGenerateVerify(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		// Athena's TBLPROPERTIES lose their keyword in Redshift.
		{"athena", "redshift", "CREATE TABLE t (name STRING) LOCATION 's3://b/t/' TBLPROPERTIES ('table_type'='iceberg')", "The generated SQL does not parse as Redshift: Expecting ) (line 1, column 68)"},
		// T-SQL's IIF cannot take DISTINCT.
		{"snowflake", "tsql", "SELECT COUNT_IF(DISTINCT c) FROM t", "The generated SQL does not parse as TSQL: Required keyword: 'true' missing for If (line 1, column 37)"},
		// BigQuery has no stages, so the output parses only as an opaque Command.
		{"snowflake", "bigquery", "CREATE OR REPLACE STAGE s", "The generated SQL parses as BigQuery only as an unparsed command"},
		// Athena writes the statement with its Hive or Trino generator and verifies it with its own
		// parser, which reads Athena-only syntax.
		{"snowflake", "athena", "CREATE OR REPLACE STAGE s", "The generated SQL parses as Athena only as an unparsed command"},
		{"athena", "athena", "CREATE TABLE t WITH (format='PARQUET') AS USING EXTERNAL FUNCTION f(x VARCHAR) RETURNS VARCHAR LAMBDA 'l' SELECT f('a') AS b", ""},
		// Valid output reports nothing.
		{"duckdb", "postgres", "SELECT a, d + INTERVAL 1 DAY FROM t WHERE b > 1", ""},
		{"bigquery", "snowflake", "SELECT DATE_TRUNC(d, MONTH) FROM t", ""},
	}
	for _, c := range cases {
		e, err := MustDialect(c.read).ParseOne(c.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		ignore := ErrorLevelIgnore
		for _, opts := range []*GenerateOptions{{Verify: true}, {Verify: true, UnsupportedLevel: &ignore}, nil} {
			g := MustDialect(c.write).NewGenerator(opts)
			if _, err := g.Generate(e, true); err != nil {
				t.Fatal(err)
			}
			var want []string
			// Verification is off by default, and off under ErrorLevelIgnore.
			if c.want != "" && opts != nil && opts.UnsupportedLevel == nil {
				want = []string{c.want}
			}
			if got := g.Warnings(); !slices.Equal(got, want) {
				t.Errorf("[%s -> %s] %s, options %+v: warnings %q, want %q", c.read, c.write, c.sql, opts, got, want)
			}
		}
	}

	// ErrorLevelRaise fails the generation.
	raise := ErrorLevelRaise
	e, err := MustDialect("snowflake").ParseOne("SELECT COUNT_IF(DISTINCT c) FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MustDialect("tsql").Generate(e, &GenerateOptions{Verify: true, UnsupportedLevel: &raise}); err == nil {
		t.Error("ErrorLevelRaise: got no error for SQL that does not parse")
	}
}
