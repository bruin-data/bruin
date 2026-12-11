package sqlengine

import "testing"

func TestMySQLExecutableComments(t *testing.T) {
	t.Parallel()
	d := MustDialect("mysql")
	for _, tc := range []struct {
		sql, want string
		where     bool
	}{
		{"SELECT * FROM src /*! WHERE active=1 */", "SELECT * FROM src WHERE active = 1", true},
		{"SELECT * FROM src /*!WHERE active=1*/ ORDER BY id", "SELECT * FROM src WHERE active = 1 ORDER BY id", true},
		{"SELECT 1 /*! + 2 */ + 3", "SELECT 1 + 2 + 3", false},
		{"/*! REPLACE INTO dst VALUES (1) */", "REPLACE INTO dst VALUES (1)", false},
		{"REPLACE INTO dst SELECT 1 /*! + 2 */", "REPLACE INTO dst SELECT 1     + 2", false},
		{"SELECT '/*! WHERE active=1 */'", "SELECT '/*! WHERE active=1 */'", false},
		{"SELECT * FROM src /* ! WHERE active=1 */", "SELECT * FROM src /* ! WHERE active=1 */", false},
		{"SELECT * FROM src /*!80000 WHERE active=1 */", "SELECT * FROM src /*!80000 WHERE active=1 */", true},
		{"SELECT * FROM src /*!100000 WHERE active=1 */ LIMIT 5", "SELECT * FROM src /*!100000 WHERE active=1 */ LIMIT 5", true},
		{"SELECT /*!40101 SQL_NO_CACHE */ id FROM src", "SELECT /*!40101 SQL_NO_CACHE */ id FROM src", false},
		{"/*!40101 SET @x=1 */", "/*!40101 SET @x=1 */", false},
	} {
		e, err := d.ParseOne(tc.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if (e.Find(KWhere) != nil) != tc.where {
			t.Errorf("%s: expected WHERE node: %t", tc.sql, tc.where)
		}
		if got, err := d.Generate(e, nil); err != nil || got != tc.want {
			t.Errorf("%s: got %q, want %q: %v", tc.sql, got, tc.want, err)
		}
	}
	if _, err := d.ParseOne("SELECT * FROM src /*! WHERE active=1", nil); err == nil {
		t.Error("accepted unterminated executable comment")
	}
	guarded, err := d.ParseOne("SELECT * FROM src /*!80000 WHERE active=1 */", nil)
	if err != nil {
		t.Fatal(err)
	}
	appended := guarded.QueryWhere([]*Expr{VarExpr("visible")}, true, true)
	if sql, err := d.Generate(appended, nil); err == nil {
		t.Errorf("combined an opaque version guard with another predicate: %s", sql)
	}
	if e, err := MustDialect("postgres").ParseOne("SELECT * FROM src /*! WHERE active=1 */", nil); err != nil || e.Find(KWhere) != nil {
		t.Errorf("expected an ordinary comment in PostgreSQL: %v", err)
	}
}
