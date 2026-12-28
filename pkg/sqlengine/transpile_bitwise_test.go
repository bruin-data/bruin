package sqlengine

import "testing"

func TestBigQueryBitwisePrecedence(t *testing.T) {
	t.Parallel()
	d := MustDialect("bigquery")
	parse := func(sql string) *Expr {
		t.Helper()
		e, err := d.ParseOne("SELECT "+sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		return e.Transform((*Expr).Unnest, false)
	}
	for _, tc := range []struct{ sql, grouped string }{
		{"1 | 2 & 4", "1 | (2 & 4)"},
		{"1 | 2 ^ 3", "1 | (2 ^ 3)"},
		{"1 ^ 2 & 3", "1 ^ (2 & 3)"},
		{"3 & 4 >> 1", "3 & (4 >> 1)"},
		{"8 >> 2 << 1", "(8 >> 2) << 1"},
		{"1 << 2 + 3", "1 << (2 + 3)"},
	} {
		if !parse(tc.sql).Equal(parse(tc.grouped)) {
			t.Errorf("%s should group as %s", tc.sql, tc.grouped)
		}
	}
}

// TestMySQLBitwisePrecedence covers the precedence of MySQL's bitwise operators. From tightest
// to loosest: ^, then * and /, then + and -, then << and >>, then &, then |. They were read as one
// left-to-right level, which changes values: 2 & 3 << 1 is 2 & 6 = 2 in MySQL but was read as
// (2 & 3) << 1 = 4, and 1 | 2 & 2 is 1 | 2 = 3 but was read as (1 | 2) & 2 = 2.
func TestMySQLBitwisePrecedence(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, sql, want string }{
		{"mysql", "SELECT 1 & 2 << 1", "SELECT BITAND(1, BITSHIFTLEFT(2, 1))"},
		{"mysql", "SELECT 1 | 2 & 3", "SELECT BITOR(1, BITAND(2, 3))"},
		{"mysql", "SELECT 1 << 2 | 3", "SELECT BITOR(BITSHIFTLEFT(1, 2), 3)"},
		{"mysql", "SELECT 1 + 2 << 1", "SELECT BITSHIFTLEFT(1 + 2, 1)"},
		{"mysql", "SELECT a & b = c", "SELECT BITAND(a, b) = c"},
		{"mysql", "SELECT (1 & 2) << 1", "SELECT BITSHIFTLEFT((BITAND(1, 2)), 1)"},
		// ^ binds tighter than * in MySQL.
		{"mysql", "SELECT 1 ^ 2 * 3, 1 ^ 2 & 3", "SELECT BITXOR(1, 2) * 3, BITAND(BITXOR(1, 2), 3)"},
		{"doris", "SELECT 1 & 2 << 1, 1 ^ 2 * 3", "SELECT BITAND(1, BITSHIFTLEFT(2, 1)), BITXOR(1, 2) * 3"},
		{"starrocks", "SELECT 1 | 2 & 3", "SELECT BITOR(1, BITAND(2, 3))"},
		// Postgres reads its operators left to right, as before.
		{"postgres", "SELECT 1 & 2 << 1", "SELECT BITSHIFTLEFT(BITAND(1, 2), 1)"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, "snowflake", c.sql); got != c.want {
			t.Errorf("[%s -> snowflake] %s:\n got %s\nwant %s", c.read, c.sql, got, c.want)
		}
	}
	// MySQL round trips keep the text.
	const sql = "SELECT 1 & 2 << 1, (1 & 2) << 1, 1 | 2 & 3, 1 ^ 2 * 3"
	if got := transpileOne(t, "mysql", "mysql", sql); got != sql {
		t.Errorf("[mysql -> mysql] got %s, want %s", got, sql)
	}
}
