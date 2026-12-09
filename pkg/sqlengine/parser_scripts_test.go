package sqlengine

import (
	"strings"
	"testing"
)

// parseScript parses sql and returns each statement's kind and regenerated SQL, one per line.
func parseScript(t *testing.T, dialect, sql string) (string, error) {
	t.Helper()
	d := MustDialect(dialect)
	stmts, err := d.Parse(sql, nil)
	if err != nil {
		return "", err
	}
	lines := make([]string, len(stmts))
	for i, e := range stmts {
		out, err := d.Generate(e, nil)
		if err != nil {
			t.Fatalf("[%s] generate %q: %v", dialect, sql, err)
		}
		lines[i] = e.Kind().String() + ": " + out
	}
	return strings.Join(lines, "\n"), nil
}

// TestTopLevelElseKeepsTheRestOfTheScript checks that a statement starting with ELSE no longer
// ends the script: it and every statement after it are kept.
func TestTopLevelElseKeepsTheRestOfTheScript(t *testing.T) {
	t.Parallel()
	cases := []struct{ dialect, sql, want string }{
		{"", "SELECT 1; ELSE SELECT 2; SELECT 3", "Select: SELECT 1\nCommand: ELSE SELECT 2\nSelect: SELECT 3"},
		{
			"bigquery",
			`DECLARE d DATE DEFAULT CURRENT_DATE(); IF d > DATE "2024-01-01" THEN INSERT INTO ds.out SELECT * FROM ds.src; ELSE DELETE FROM ds.out WHERE TRUE; END IF; SELECT * FROM ds.out`,
			// BigQuery scripting parses the IF with both branches into one statement.
			"Declare: DECLARE d DATE DEFAULT CURRENT_DATE\n" +
				"IfBlock: IF d > CAST('2024-01-01' AS DATE) THEN INSERT INTO ds.out SELECT * FROM ds.src; ELSE DELETE FROM ds.out WHERE TRUE; END IF\n" +
				"Select: SELECT * FROM ds.out",
		},
		{"snowflake", "SELECT 1; ELSE; SELECT 2", "Select: SELECT 1\nCommand: ELSE\nSelect: SELECT 2"},
	}
	for _, c := range cases {
		got, err := parseScript(t, c.dialect, c.sql)
		if err != nil {
			t.Errorf("[%s] %s: %v", c.dialect, c.sql, err)
			continue
		}
		if got != c.want {
			t.Errorf("[%s] %s:\n got %s\nwant %s", c.dialect, c.sql, got, c.want)
		}
	}

	// T-SQL's ELSE still closes the IF block it belongs to.
	stmts, err := MustDialect("tsql").Parse("IF @x = 1 SELECT 1; ELSE SELECT 2", nil)
	if err != nil || len(stmts) != 1 || !stmts[0].IsA(KIfBlock) || !stmts[0].ArgB("false") {
		t.Errorf("tsql IF ... ; ELSE ...: got %v (%v), want one IfBlock with an ELSE branch", stmts, err)
	}

	// In T-SQL IF is a real statement, so an ELSE with no IF before it is a syntax error.
	for _, dialect := range []string{"tsql", "fabric"} {
		_, err := parseScript(t, dialect, "SELECT 1; ELSE SELECT 2; SELECT 3")
		if err == nil || firstLine(err.Error()) != "ELSE without a matching IF. Line 1, Col: 14." {
			t.Errorf("[%s] stray ELSE: got %v, want an ELSE without a matching IF error", dialect, err)
		}
	}
}
