package sqlengine

import "testing"

func TestModuloPrecedence(t *testing.T) {
	t.Parallel()
	for _, read := range []string{"postgres", "duckdb", "sqlite"} {
		for _, tc := range []struct{ sql, want string }{
			{"SELECT 1 + 5 % 3 * 2", "SELECT 1 + MOD(5, 3) * 2"},
			{"SELECT 2 * 5 % 3 % 2", "SELECT MOD(MOD(2 * 5, 3), 2)"},
			{"SELECT (1 + 5) % (3 * 2)", "SELECT MOD(1 + 5, 3 * 2)"},
		} {
			if got := transpileOne(t, read, "bigquery", tc.sql); got != tc.want {
				t.Errorf("[%s] %s: got %s, want %s", read, tc.sql, got, tc.want)
			}
		}
	}
}
