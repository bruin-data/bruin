package sqlengine

import "testing"

func TestDuckDBSubstringStart(t *testing.T) {
	t.Parallel()
	sql := "SELECT SUBSTRING(s, -1, 1), SUBSTR(s, 0, 2)"
	if got := transpileOne(t, "duckdb", "postgres", sql); got != "SELECT SUBSTRING(s FROM LENGTH(s) + 1 - 1 FOR 1), SUBSTRING(s FROM 0 FOR 2)" {
		t.Error(got)
	}
	if got := transpileOne(t, "postgres", "postgres", sql); got != "SELECT SUBSTRING(s FROM -1 FOR 1), SUBSTRING(s FROM 0 FOR 2)" {
		t.Error(got)
	}
}
