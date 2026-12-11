package sqlengine

import "testing"

func TestPostgresRegexpMatchesRows(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ sql, want string }{
		{"SELECT regexp_matches('abc','z')", "SELECT LIST_VALUE(UNNEST(LIST_SLICE(REGEXP_EXTRACT_ALL('abc', 'z', 0), 1, 1)))"},
		{"SELECT regexp_matches('abc','(b)')", "SELECT LIST_VALUE(UNNEST(LIST_SLICE(REGEXP_EXTRACT_ALL('abc', '(b)', 1), 1, 1)))"},
		{"SELECT regexp_matches('abb','(b)','g')", "SELECT LIST_VALUE(UNNEST(REGEXP_EXTRACT_ALL('abb', '(b)', 1)))"},
	} {
		if got := transpileOne(t, "postgres", "duckdb", c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
	e, err := MustDialect("postgres").ParseOne("SELECT regexp_matches(s,'(a)(b)')", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MustDialect("duckdb").Generate(e, nil); err == nil {
		t.Error("expected unsupported capture pattern")
	}
}
