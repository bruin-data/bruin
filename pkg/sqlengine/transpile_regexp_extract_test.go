package sqlengine

import "testing"

func TestDuckDBRegexpExtractToPostgres(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ sql, want string }{
		{"SELECT regexp_extract('abc','z')", "SELECT CASE WHEN ('abc') IS NULL OR ('z') IS NULL THEN NULL ELSE COALESCE(REGEXP_SUBSTR('abc', 'z'), '') END"},
		{"SELECT regexp_extract(s,p,(1))", "SELECT CASE WHEN (s) IS NULL OR (p) IS NULL THEN NULL ELSE COALESCE(REGEXP_SUBSTR(s, p, 1, 1, '', 1), '') END"},
		{"SELECT regexp_extract(NULL,p)", "SELECT CASE WHEN (NULL) IS NULL OR (p) IS NULL THEN NULL ELSE COALESCE(REGEXP_SUBSTR(NULL, p), '') END"},
	} {
		if got := transpileOne(t, "duckdb", "postgres", c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}
