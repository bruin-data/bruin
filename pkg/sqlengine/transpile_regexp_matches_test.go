package sqlengine

import "testing"

func TestPostgresRegexpMatchesRows(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ sql, want string }{
		{"SELECT regexp_matches('abc','z')", "SELECT UNNEST(LIST_TRANSFORM(LIST_SLICE(REGEXP_EXTRACT_ALL('abc', 'z', 0, 's'), 1, 1), LAMBDA x : [x]))"},
		{"SELECT regexp_matches('abc','(b)')", "SELECT UNNEST(LIST_TRANSFORM(LIST_SLICE(REGEXP_EXTRACT_ALL('abc', '(b)', 1, 's'), 1, 1), LAMBDA x : [x]))"},
		{"SELECT regexp_matches('abb','(b)','g')", "SELECT UNNEST(LIST_TRANSFORM(REGEXP_EXTRACT_ALL('abb', '(b)', 1, 's'), LAMBDA x : [x]))"},
	} {
		if got := transpileOne(t, "postgres", "duckdb", c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
	want := "SELECT UNNEST(LIST_TRANSFORM(LIST_SLICE(REGEXP_EXTRACT_ALL('abc', '(b)', 1, 's'), 1, 1), x -> [x]))"
	if got := transpileOne(t, "postgres", "duckdb, version=1.2", "SELECT regexp_matches('abc','(b)')"); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	e, err := MustDialect("postgres").ParseOne("SELECT regexp_matches(s,'(a)(b)')", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MustDialect("duckdb").Generate(e, nil); err == nil {
		t.Error("expected unsupported capture pattern")
	}
}
