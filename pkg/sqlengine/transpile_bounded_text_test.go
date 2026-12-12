package sqlengine

import "testing"

func TestPostgresBoundedText(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ sql, want string }{
		{"SELECT 'abc'::varchar(2)", "SELECT LEFT(CAST('abc' AS TEXT), 2)"},
		{"SELECT ('a'::char(3))::text", "SELECT RTRIM(RPAD(CAST('a' AS TEXT), 3, ' '), ' ')"},
		{"SELECT 'a '::char(2) = 'a'::char(2)", "SELECT RPAD(CAST('a ' AS TEXT), 2, ' ') = RPAD(CAST('a' AS TEXT), 2, ' ')"},
		{"SELECT CAST('é\u4e2dx' AS CHAR(2)), x::varchar", "SELECT RPAD(CAST('é\u4e2dx' AS TEXT), 2, ' '), CAST(x AS TEXT)"},
	} {
		if got := transpileOne(t, "postgres", "duckdb", c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}
