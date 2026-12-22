package sqlengine

import "testing"

func TestSQLiteExtrema(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ read, want string }{
		{"postgres", "SELECT MAX(1, COALESCE(NULL, 1)), MIN(COALESCE(a, a, b), COALESCE(b, a, b))"},
		{"mysql", "SELECT MAX(1, NULL), MIN(a, b)"},
	} {
		if got := transpileOne(t, c.read, "sqlite", "SELECT greatest(1,NULL), least(a,b)"); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
	if got := transpileOne(t, "postgres", "sqlite", "SELECT least(abs(random()),1) FROM t"); got != "SELECT MIN(COALESCE(ABS(RANDOM()), 1), 1) FROM t" {
		t.Error(got)
	}
}
