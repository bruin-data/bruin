package sqlengine

import "testing"

func TestTemporalToCharColumn(t *testing.T) {
	t.Parallel()
	const fm = `SELECT TO_CHAR(ts, 'FMYYYY-MM-DD') FROM t`
	if got := transpileOne(t, "oracle", "postgres", fm); got != fm {
		t.Error(got)
	}
	if got := transpileOne(t, "oracle", "duckdb", `SELECT TO_CHAR(ts, 'IW'), TO_CHAR(ts, 'WW') FROM t`); got != `SELECT STRFTIME(ts, '%V'), STRFTIME(ts, '%W') FROM t` {
		t.Error(got)
	}
	for _, read := range []string{"oracle", "snowflake"} {
		sql := `SELECT TO_CHAR(ts, 'YYYY-MM-DD"T"HH24:MI:SS.FF3') FROM t`
		if got := transpileOne(t, read, "duckdb", sql); got != `SELECT STRFTIME(ts, '%Y-%m-%dT%H:%M:%S.%g') FROM t` {
			t.Errorf("%s: %s", read, got)
		}
		for _, query := range []string{sql, `SELECT TO_CHAR(n, '999D99MI') FROM t`} {
			if got := transpileOne(t, read, read, query); got != query {
				t.Errorf("%s: %s", read, got)
			}
		}
	}
}
