package sqlengine

import (
	"slices"
	"testing"
)

// TestSnowflakeScripting checks Snowflake Scripting blocks: each script parses into one statement
// per top-level statement, is written back as Snowflake SQL that parses back to itself, and
// exposes every table it reads or writes.
func TestSnowflakeScripting(t *testing.T) {
	t.Parallel()
	cases := []struct {
		sql    string
		want   []string
		tables []string
	}{
		{
			"EXECUTE IMMEDIATE $$ BEGIN INSERT INTO dst SELECT * FROM src; END; $$;",
			[]string{"EXECUTE IMMEDIATE $$ BEGIN INSERT INTO dst SELECT * FROM src; END; $$"},
			[]string{".dst", ".src"},
		},
		{
			"CREATE OR REPLACE PROCEDURE p() RETURNS VARCHAR LANGUAGE SQL AS $$ BEGIN INSERT INTO dst SELECT * FROM src; RETURN 'ok'; END; $$;",
			[]string{"CREATE OR REPLACE PROCEDURE p() RETURNS VARCHAR LANGUAGE SQL AS $$ BEGIN INSERT INTO dst SELECT * FROM src; RETURN 'ok'; END; $$"},
			[]string{".dst", ".src"},
		},
		{
			"CREATE PROCEDURE s.p() RETURNS VARCHAR LANGUAGE SQL AS $$ BEGIN RETURN 'ok'; END; $$; SELECT * FROM s.next_table",
			[]string{"CREATE PROCEDURE s.p() RETURNS VARCHAR LANGUAGE SQL AS $$ BEGIN RETURN 'ok'; END; $$", "SELECT * FROM s.next_table"},
			[]string{"s.next_table"},
		},
		{"EXECUTE IMMEDIATE 'SELECT * FROM s.t'", []string{"EXECUTE IMMEDIATE 'SELECT * FROM s.t'"}, []string{"s.t"}},
		{
			"EXECUTE IMMEDIATE 'SELECT * FROM s.t WHERE id = ?' USING (id)",
			[]string{"EXECUTE IMMEDIATE 'SELECT * FROM s.t WHERE id = ?' USING (id)"},
			[]string{"s.t"},
		},
		{"EXECUTE IMMEDIATE 'SELECT * FROM s.t' || suffix", []string{"EXECUTE IMMEDIATE 'SELECT * FROM s.t' || suffix"}, nil},
		{"EXECUTE IMMEDIATE $stmt", []string{"EXECUTE IMMEDIATE $stmt"}, nil},
		{
			"CREATE PROCEDURE p() RETURNS VARCHAR LANGUAGE JAVASCRIPT AS 'SELECT * FROM s.fake'",
			[]string{"CREATE PROCEDURE p() RETURNS VARCHAR LANGUAGE JAVASCRIPT AS 'SELECT * FROM s.fake'"},
			nil,
		},
		// Every block form failed to parse.
		{"BEGIN INSERT INTO a.t SELECT * FROM a.s; END", []string{"BEGIN INSERT INTO a.t SELECT * FROM a.s; END"}, []string{"a.s", "a.t"}},
		{
			"DECLARE x INT DEFAULT 0; BEGIN x := 1; INSERT INTO a.t SELECT * FROM a.s; RETURN x; END; SELECT * FROM a.u",
			[]string{"DECLARE x INT DEFAULT 0; BEGIN x := 1; INSERT INTO a.t SELECT * FROM a.s; RETURN x; END", "SELECT * FROM a.u"},
			[]string{"a.s", "a.t", "a.u"},
		},
		{
			"BEGIN LET c INT := (SELECT COUNT(*) FROM a.s); IF (c > 0) THEN INSERT INTO a.t SELECT * FROM a.s; ELSEIF (c = 0) THEN DELETE FROM a.u; ELSE RETURN 'x'; END IF; END",
			[]string{"BEGIN LET c INT := (SELECT COUNT(*) FROM a.s); IF (c > 0) THEN INSERT INTO a.t SELECT * FROM a.s; ELSEIF (c = 0) THEN DELETE FROM a.u; ELSE RETURN 'x'; END IF; END"},
			[]string{"a.s", "a.t", "a.u"},
		},
		// A command in a branch keeps its whole text, as it does at the start of the script.
		{
			"BEGIN IF (x = 1) THEN EXECUTE IMMEDIATE 'SELECT 1'; ELSE CALL a.p(1); END IF; WHILE (i < 3) DO EXECUTE IMMEDIATE 'SELECT 2'; END WHILE; END",
			[]string{"BEGIN IF (x = 1) THEN EXECUTE IMMEDIATE 'SELECT 1'; ELSE CALL a.p(1); END IF; WHILE (i < 3) DO EXECUTE IMMEDIATE 'SELECT 2'; END WHILE; END"},
			nil,
		},
		// A quoted "DECLARE" is a variable, not the start of a declaration section.
		{
			`BEGIN LET "DECLARE" INT := 0; "DECLARE" := 1; SELECT * FROM a.s; END`,
			[]string{`BEGIN LET "DECLARE" INT := 0; "DECLARE" := 1; SELECT * FROM a.s; END`},
			[]string{"a.s"},
		},
		// Cursors, result sets and exceptions are declared, not tables.
		{
			"DECLARE c CURSOR FOR SELECT id FROM a.s; res RESULTSET DEFAULT (SELECT * FROM a.u); e EXCEPTION (-20001, 'bad'); BEGIN FOR r IN c DO INSERT INTO a.t VALUES (r.id); END FOR; RETURN TABLE(res); END",
			[]string{"DECLARE c CURSOR FOR SELECT id FROM a.s; res RESULTSET DEFAULT (SELECT * FROM a.u); e EXCEPTION (-20001, 'bad'); BEGIN FOR r IN c DO INSERT INTO a.t VALUES (r.id); END FOR; RETURN TABLE(res); END"},
			[]string{"a.s", "a.t", "a.u"},
		},
		// SELECT ... INTO :variable assigns a variable: it is not CREATE TABLE :n AS ...
		{
			"BEGIN FOR i IN REVERSE 1 TO 3 DO CONTINUE; END FOR lbl; SELECT COUNT(*), MAX(id) INTO :n, :m FROM a.s; RETURN n; END",
			[]string{"BEGIN FOR i IN REVERSE 1 TO 3 DO CONTINUE; END FOR lbl; SELECT COUNT(*), MAX(id) INTO :n, :m FROM a.s; RETURN n; END"},
			[]string{"a.s"},
		},
		{
			"BEGIN REPEAT x := x + 1; UNTIL (x > 3) END REPEAT; WHILE (x < 3) LOOP BREAK; END LOOP; LOOP EXIT; END LOOP; END",
			[]string{"BEGIN REPEAT x := x + 1; UNTIL (x > 3) END REPEAT; WHILE (x < 3) DO BREAK; END WHILE; LOOP BREAK; END LOOP; END"},
			nil,
		},
		{
			"BEGIN CASE (x) WHEN 1 THEN RETURN 'a'; ELSE RETURN 'b'; END CASE; END",
			[]string{"BEGIN CASE (x) WHEN 1 THEN RETURN 'a'; ELSE RETURN 'b'; END CASE; END"},
			nil,
		},
		{
			"BEGIN SELECT * FROM a.t; EXCEPTION WHEN statement_error OR expression_error THEN INSERT INTO a.log VALUES (:sqlerrm); RAISE; WHEN OTHER THEN RETURN 0; END",
			[]string{"BEGIN SELECT * FROM a.t; EXCEPTION WHEN statement_error OR expression_error THEN INSERT INTO a.log VALUES (:sqlerrm); RAISE; WHEN OTHER THEN RETURN 0; END"},
			[]string{"a.log", "a.t"},
		},
		{
			"BEGIN BEGIN SELECT * FROM a.t; END; OPEN c; FETCH c INTO x; CLOSE c; RETURN; END",
			[]string{"BEGIN BEGIN SELECT * FROM a.t; END; OPEN c; FETCH c INTO x; CLOSE c; RETURN; END"},
			[]string{"a.t"},
		},
		// A handler may say whether the block exits or continues after it.
		{
			"BEGIN SELECT 1; EXCEPTION WHEN OTHER CONTINUE THEN INSERT INTO a.log VALUES (1); WHEN statement_error EXIT THEN RETURN 1; END",
			[]string{"BEGIN SELECT 1; EXCEPTION WHEN OTHER CONTINUE THEN INSERT INTO a.log VALUES (1); WHEN statement_error EXIT THEN RETURN 1; END"},
			[]string{"a.log"},
		},
		// Inside a block, BEGIN TRANSACTION is a transaction and keeps its keyword.
		{
			"BEGIN BEGIN TRANSACTION; INSERT INTO a.t VALUES (1); COMMIT; END",
			[]string{"BEGIN BEGIN TRANSACTION; INSERT INTO a.t VALUES (1); COMMIT; END"},
			[]string{"a.t"},
		},
		{
			"BEGIN IF (x) THEN BEGIN WORK; DELETE FROM a.t; COMMIT; END IF; END",
			[]string{"BEGIN IF (x) THEN BEGIN TRANSACTION; DELETE FROM a.t; COMMIT; END IF; END"},
			[]string{"a.t"},
		},
		// BEGIN alone, or with TRANSACTION, WORK or NAME, starts a transaction.
		{"BEGIN; SELECT 1; COMMIT", []string{"BEGIN", "SELECT 1", "COMMIT"}, nil},
		{"BEGIN TRANSACTION; SELECT 1; COMMIT", []string{"BEGIN", "SELECT 1", "COMMIT"}, nil},
		{"BEGIN NAME tx; SELECT 1; COMMIT", []string{"BEGIN NAME tx", "SELECT 1", "COMMIT"}, nil},
		// The keywords are still names, and CASE / IFF are still expressions.
		{"SELECT declare, loop, let FROM a.t", []string{"SELECT declare, loop, let FROM a.t"}, []string{"a.t"}},
		{"SELECT CASE WHEN a THEN 1 ELSE 2 END, IFF(a, 1, 2) FROM a.t", []string{"SELECT CASE WHEN a THEN 1 ELSE 2 END, IFF(a, 1, 2) FROM a.t"}, []string{"a.t"}},
	}
	d := MustDialect("snowflake")
	for _, c := range cases {
		statements, err := d.Parse(c.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		var got, tables []string
		for _, e := range statements {
			sql, err := d.Generate(e, nil)
			if err != nil {
				t.Errorf("%s: %v", c.sql, err)
			}
			got = append(got, sql)
			for tb := range e.FindAll(KTable) {
				name := tb.DbName() + "." + tb.Name()
				if !slices.Contains(tables, name) {
					tables = append(tables, name)
				}
			}
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q", c.sql, got, c.want)
			continue
		}
		slices.Sort(tables)
		if !slices.Equal(tables, c.tables) {
			t.Errorf("%s: tables %v, want %v", c.sql, tables, c.tables)
		}
		for _, sql := range got {
			again, err := d.ParseOne(sql, nil)
			if err != nil {
				t.Errorf("%s: output does not parse: %v", sql, err)
			} else if out, _ := d.Generate(again, nil); out != sql {
				t.Errorf("%s: round trip gives %s", sql, out)
			}
		}
	}

	// A block without its END is an error, not a statement with the rest of the script dropped.
	for _, sql := range []string{
		"BEGIN SELECT 1; SELECT 2", "DECLARE x INT; SELECT 1", "BEGIN IF (x) THEN SELECT 1; END",
		// An END without its keyword does not close a loop.
		"BEGIN WHILE (TRUE) DO SELECT 1; END; END", "BEGIN REPEAT SELECT 1; UNTIL (TRUE) END; END",
		"BEGIN FOR i IN 1 TO 3 DO SELECT 1; END; END",
	} {
		if _, err := d.Parse(sql, nil); err == nil {
			t.Errorf("%s: parsed without its END", sql)
		}
	}
}
