package sqlengine

import "testing"

func TestSQLiteStrftime(t *testing.T) {
	t.Parallel()
	e, err := MustDialect("duckdb").ParseOne("SELECT strftime(ts, '%S.%f')", nil)
	if err != nil {
		t.Fatal(err)
	}
	level := ErrorLevelRaise
	if _, err := MustDialect("sqlite").Generate(e, &GenerateOptions{UnsupportedLevel: &level}); err == nil {
		t.Error("expected a precision loss error")
	}
	for _, c := range []struct{ read, write, sql, want string }{
		{"sqlite", "duckdb", "SELECT strftime('%F %R:%f %%f', ts)", "SELECT STRFTIME(CAST(ts AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%g %%f')"},
		{"duckdb", "sqlite", "SELECT strftime(ts, '%S.%g')", "SELECT STRFTIME('%f', ts)"},
		{"sqlite", "sqlite", "SELECT strftime('%T %f', ts)", "SELECT STRFTIME('%T %f', ts)"},
	} {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}
