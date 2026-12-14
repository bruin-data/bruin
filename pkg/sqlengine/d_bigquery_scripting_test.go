package sqlengine

import (
	"slices"
	"strings"
	"testing"
)

// TestBigQueryScripting checks BigQuery's procedural statements: each script parses into one
// statement per top-level statement, is written back as BigQuery SQL that parses back to itself,
// and exposes every table it reads or writes.
func TestBigQueryScripting(t *testing.T) {
	t.Parallel()
	cases := []struct {
		sql    string
		want   []string
		tables []string
	}{
		{"ASSERT TRUE AS 'no ' 'rows'", []string{"ASSERT TRUE AS 'no rows'"}, nil},
		{"BEGIN ASSERT TRUE AS 'no ' 'rows'; END", []string{"BEGIN ASSERT TRUE AS 'no rows'; END"}, nil},
		{
			"ASSERT EXISTS (SELECT 1 FROM raw.events) AS 'no rows';",
			[]string{"ASSERT EXISTS(SELECT 1 FROM raw.events) AS 'no rows'"},
			[]string{"raw.events"},
		},
		{
			"BEGIN ASSERT EXISTS (SELECT 1 FROM raw.events) AS 'no rows'; ASSERT x > 0 AND y IS NOT NULL; END;",
			[]string{"BEGIN ASSERT EXISTS(SELECT 1 FROM raw.events) AS 'no rows'; ASSERT x > 0 AND NOT y IS NULL; END"},
			[]string{"raw.events"},
		},
		{
			"ASSERT (SELECT COUNT(*) > 0 FROM raw.events) AS 'no rows';",
			[]string{"ASSERT (SELECT COUNT(*) > 0 FROM raw.events) AS 'no rows'"},
			[]string{"raw.events"},
		},
		// The ELSE branch, and every statement after it, used to be dropped.
		{
			"IF x > 1 THEN SELECT * FROM a.t1; ELSEIF x = 0 THEN SELECT * FROM a.t2; ELSE INSERT INTO a.t3 SELECT * FROM a.t4; END IF; SELECT * FROM a.t5",
			[]string{"IF x > 1 THEN SELECT * FROM a.t1; ELSEIF x = 0 THEN SELECT * FROM a.t2; ELSE INSERT INTO a.t3 SELECT * FROM a.t4; END IF", "SELECT * FROM a.t5"},
			[]string{"a.t1", "a.t2", "a.t3", "a.t4", "a.t5"},
		},
		{
			"IF (SELECT COUNT(*) FROM a.s) > 0 THEN BEGIN DELETE FROM a.t WHERE TRUE; INSERT INTO a.t SELECT * FROM a.s; END; END IF",
			[]string{"IF (SELECT COUNT(*) FROM a.s) > 0 THEN BEGIN DELETE FROM a.t WHERE TRUE; INSERT INTO a.t SELECT * FROM a.s; END; END IF"},
			[]string{"a.s", "a.t"},
		},
		{
			"DECLARE i INT64 DEFAULT 0; LOOP SET i = i + 1; IF i > 3 THEN LEAVE; END IF; INSERT INTO a.t SELECT i; END LOOP",
			[]string{"DECLARE i INT64 DEFAULT 0", "LOOP SET i = i + 1; IF i > 3 THEN LEAVE; END IF; INSERT INTO a.t SELECT i; END LOOP"},
			[]string{"a.t"},
		},
		{
			"WHILE i < 3 DO INSERT INTO a.t SELECT * FROM a.s; SET i = i + 1; END WHILE",
			[]string{"WHILE i < 3 DO INSERT INTO a.t SELECT * FROM a.s; SET i = i + 1; END WHILE"},
			[]string{"a.s", "a.t"},
		},
		{"REPEAT SET i = i + 1; UNTIL i > 3 END REPEAT", []string{"REPEAT SET i = i + 1; UNTIL i > 3 END REPEAT"}, nil},
		{"WHILE TRUE DO BREAK; END WHILE", []string{"WHILE TRUE DO LEAVE; END WHILE"}, nil},
		{"lbl: LOOP CONTINUE lbl; END LOOP lbl", []string{"lbl: LOOP ITERATE lbl; END LOOP"}, nil},
		{
			"FOR r IN (SELECT id FROM a.s) DO INSERT INTO a.t VALUES (r.id); DELETE FROM a.u WHERE id = r.id; END FOR",
			[]string{"FOR r IN (SELECT id FROM a.s) DO INSERT INTO a.t VALUES (r.id); DELETE FROM a.u WHERE id = r.id; END FOR"},
			[]string{"a.s", "a.t", "a.u"},
		},
		{
			"CASE WHEN x = 1 THEN SELECT * FROM a.t; ELSE SELECT * FROM a.u; END CASE",
			[]string{"CASE WHEN x = 1 THEN SELECT * FROM a.t; ELSE SELECT * FROM a.u; END CASE"},
			[]string{"a.t", "a.u"},
		},
		// A CASE expression inside a branch, or a CASE statement nested in one, does not end the
		// outer CASE statement.
		{
			"CASE WHEN x = 1 THEN SET y = CASE WHEN z THEN 1 END; INSERT INTO a.t SELECT y; END CASE",
			[]string{"CASE WHEN x = 1 THEN SET y = CASE WHEN z THEN 1 END; INSERT INTO a.t SELECT y; END CASE"},
			[]string{"a.t"},
		},
		{
			"CASE WHEN x = 1 THEN CASE WHEN y = 1 THEN SELECT * FROM a.t; END CASE; ELSE SELECT * FROM a.u; END CASE",
			[]string{"CASE WHEN x = 1 THEN CASE WHEN y = 1 THEN SELECT * FROM a.t; END CASE; ELSE SELECT * FROM a.u; END CASE"},
			[]string{"a.t", "a.u"},
		},
		// A command in a branch keeps its whole text, as it does at the start of the script.
		{
			"IF x THEN EXECUTE IMMEDIATE 'SELECT 1'; ELSE CALL a.p(1); END IF; WHILE TRUE DO EXECUTE IMMEDIATE 'SELECT 2' USING 1 AS y; END WHILE",
			[]string{"IF x THEN EXECUTE IMMEDIATE 'SELECT 1'; ELSE CALL a.p(1); END IF", "WHILE TRUE DO EXECUTE IMMEDIATE 'SELECT 2' USING 1 AS y; END WHILE"},
			nil,
		},
		// A block with an exception handler.
		{
			"BEGIN SELECT * FROM a.t; EXCEPTION WHEN ERROR THEN INSERT INTO a.log SELECT @@error.message; END",
			[]string{"BEGIN SELECT * FROM a.t; EXCEPTION WHEN ERROR THEN INSERT INTO a.log SELECT @@error.message; END"},
			[]string{"a.log", "a.t"},
		},
		{"lbl: BEGIN SELECT 1; END lbl", []string{"lbl: BEGIN SELECT 1; END"}, nil},
		// BEGIN alone, or BEGIN TRANSACTION, is a transaction.
		{"BEGIN; SELECT 2; COMMIT", []string{"BEGIN TRANSACTION", "SELECT 2", "COMMIT TRANSACTION"}, nil},
		{"BEGIN TRANSACTION; SELECT 2; COMMIT TRANSACTION", []string{"BEGIN TRANSACTION", "SELECT 2", "COMMIT TRANSACTION"}, nil},
		// A procedure body runs to its END; the statements after it are the script's.
		{
			"CREATE OR REPLACE PROCEDURE a.p(x INT64) BEGIN DECLARE y INT64; INSERT INTO a.t SELECT * FROM a.s WHERE id = x; END; SELECT * FROM a.u",
			[]string{"CREATE OR REPLACE PROCEDURE a.p(x INT64) BEGIN DECLARE y INT64; INSERT INTO a.t SELECT * FROM a.s WHERE id = x; END", "SELECT * FROM a.u"},
			[]string{"a.p", "a.s", "a.t", "a.u"},
		},
		// The procedure's options keep their text: only the body drops AS.
		{
			"CREATE PROCEDURE a.p() OPTIONS (description=' AS BEGIN') BEGIN SELECT 1; END",
			[]string{"CREATE PROCEDURE a.p() OPTIONS (description=' AS BEGIN') BEGIN SELECT 1; END"},
			[]string{"a.p"},
		},
		{"DECLARE x INT64; IF x = 1 THEN RETURN; END IF", []string{"DECLARE x INT64", "IF x = 1 THEN RETURN; END IF"}, nil},
		// IF and CASE expressions are not statements.
		{"SELECT IF(a > 1, 'x', 'y') AS v FROM a.t", []string{"SELECT IF(a > 1, 'x', 'y') AS v FROM a.t"}, []string{"a.t"}},
		{"IF(a > 1, 'x', 'y')", []string{"IF(a > 1, 'x', 'y')"}, nil},
		{"CASE a WHEN 1 THEN 'x' ELSE 'y' END", []string{"CASE a WHEN 1 THEN 'x' ELSE 'y' END"}, nil},
		{"CASE WHEN a THEN 1 END + 1", []string{"CASE WHEN a THEN 1 END + 1"}, nil},
		// The keywords are still names.
		{"SELECT loop, repeat FROM a.t AS while", []string{"SELECT loop, repeat FROM a.t AS while"}, []string{"a.t"}},
	}
	d := MustDialect("bigquery")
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

	for _, sql := range []string{"ASSERT", "ASSERT TRUE AS", "BEGIN ASSERT TRUE AS message; END"} {
		if _, err := d.Parse(sql, nil); err == nil {
			t.Errorf("accepted malformed assertion: %s", sql)
		}
	}

	// A block that never ends is an error, not a statement with the rest of the script dropped.
	for _, sql := range []string{"IF x THEN SELECT 1", "LOOP SELECT 1", "BEGIN SELECT 1; SELECT 2"} {
		if _, err := d.Parse(sql, nil); err == nil {
			t.Errorf("%s: parsed without its END", sql)
		}
	}

	// A block whose END lacks its keyword, or that misses THEN or DO, is an error too, so the
	// output never adds a keyword the input did not have.
	for _, sql := range []string{
		"IF TRUE THEN SELECT 1; END",
		"REPEAT SELECT 1; UNTIL TRUE",
		"REPEAT SELECT 1; UNTIL TRUE END",
		"WHILE TRUE DO SELECT 1; END",
		"WHILE TRUE SELECT 1; END WHILE",
		"LOOP SELECT 1; END",
		"CASE WHEN TRUE THEN SELECT 1; END",
		"FOR r IN (SELECT 1 AS x) DO SELECT r.x; END",
	} {
		if _, err := d.Parse(sql, nil); err == nil {
			t.Errorf("%s: parsed without its closing keyword", sql)
		}
	}

	// Blocks nested past the parser's depth limit return its error instead of exhausting the stack.
	deep := strings.Repeat("BEGIN ", 5000) + "SELECT 1;" + strings.Repeat(" END;", 5000)
	if _, err := d.Parse(deep, nil); err == nil || !strings.Contains(err.Error(), "recursion") {
		t.Errorf("deeply nested blocks: got %v, want the depth limit error", err)
	}
}
