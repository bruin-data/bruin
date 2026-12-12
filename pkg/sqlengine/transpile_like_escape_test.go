package sqlengine

import "testing"

func TestPostgresLikeEscape(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ read, sql, want string }{
		{"postgres", `SELECT 'a_c' LIKE 'a\_c'`, `SELECT 'a_c' LIKE 'a\_c' ESCAPE '\'`},
		{"postgres", `SELECT s NOT ILIKE pattern`, `SELECT s NOT ILIKE pattern ESCAPE '\'`},
		{"postgres", `SELECT s LIKE 'a!%' ESCAPE '!'`, `SELECT s LIKE 'a!%' ESCAPE '!'`},
		{"duckdb", `SELECT s LIKE 'a\_c'`, `SELECT s LIKE 'a\_c'`},
	} {
		if got := transpileOne(t, c.read, "duckdb", c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}
