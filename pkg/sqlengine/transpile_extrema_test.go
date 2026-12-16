package sqlengine

import "testing"

func TestSQLiteExtrema(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ read, want string }{
		{"postgres", "SELECT (SELECT MAX(v) FROM (SELECT 1 AS v UNION ALL SELECT NULL)), (SELECT MIN(v) FROM (SELECT a AS v UNION ALL SELECT b))"},
		{"mysql", "SELECT MAX(1, NULL), MIN(a, b)"},
	} {
		if got := transpileOne(t, c.read, "sqlite", "SELECT greatest(1,NULL), least(a,b)"); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}
