package sqlengine

import (
	"slices"
	"testing"
)

// TestGeneratorWarnings covers the unsupported-feature messages of a transpile at the default
// ErrorLevelWarn. They used to be dropped, so a BigQuery PIVOT written for Postgres vanished from
// the query with no sign anything was lost. They now go to Logger and are returned by Warnings.
// The test replaces the package Logger, so it does not run in parallel.
func TestGeneratorWarnings(t *testing.T) {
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
