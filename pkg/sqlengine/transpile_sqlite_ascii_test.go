package sqlengine

import (
	"strings"
	"testing"
)

func TestSQLiteASCIIFold(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{"SELECT s LIKE p", "SELECT s COLLATE NOCASE <> p"} {
		if got := transpileOne(t, "sqlite", "duckdb", sql); strings.Count(got, "TRANSLATE(") != 2 {
			t.Errorf("expected ASCII folding on both operands: %s", got)
		}
		if got := transpileOne(t, "duckdb", "duckdb", sql); got != sql {
			t.Errorf("unexpected change to DuckDB input: %s", got)
		}
	}
}
