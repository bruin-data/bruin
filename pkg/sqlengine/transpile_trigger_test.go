package sqlengine

import (
	"slices"
	"strings"
	"testing"
)

// TestTriggerTranspileKeepsStatement covers CREATE TRIGGER written for DuckDB and SQLite. Both
// used to drop every trigger property and emit just `CREATE TRIGGER name`, which no engine
// accepts and which loses the table, timing and body without a word. The statement is now
// written in full, and each clause the target cannot run is reported as unsupported.
func TestTriggerTranspileKeepsStatement(t *testing.T) {
	t.Parallel()
	raise := ErrorLevelRaise
	cases := []struct {
		read, write, sql, want string
		// reported are all the unsupported messages expected under UnsupportedLevel Raise, in
		// order; none means generation must succeed under Raise.
		reported []string
	}{
		{
			"postgres", "duckdb",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION check_balance()",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION CHECK_BALANCE()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB; the trigger body must be a SQL statement", "Trigger WHEN conditions are not supported by DuckDB"},
		},
		{
			"postgres", "duckdb",
			"CREATE TRIGGER t1 AFTER INSERT OR DELETE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t1 AFTER INSERT OR DELETE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB; the trigger body must be a SQL statement", "Triggers on several events (OR) are not supported by DuckDB"},
		},
		{
			"postgres", "duckdb",
			"CREATE TRIGGER t2 AFTER TRUNCATE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t2 AFTER TRUNCATE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB; the trigger body must be a SQL statement", "TRUNCATE triggers are not supported by DuckDB"},
		},
		{
			"postgres", "sqlite",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION check_balance()",
			// SQLite's IS NOT is its null-safe inequality.
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS NOT NEW.balance) EXECUTE FUNCTION CHECK_BALANCE()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by SQLite; the trigger body must be a SQL statement"},
		},
		{
			"postgres", "sqlite",
			"CREATE TRIGGER t3 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t3 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by SQLite; the trigger body must be a SQL statement", "FOR EACH STATEMENT triggers are not supported by SQLite", "Trigger REFERENCING clauses are not supported by SQLite"},
		},
		// DuckDB runs statement-level triggers with REFERENCING; only EXECUTE FUNCTION is reported.
		{
			"postgres", "duckdb",
			"CREATE TRIGGER t4 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t4 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB; the trigger body must be a SQL statement"},
		},
		// SQLite runs WHEN conditions and INSTEAD OF triggers.
		{
			"postgres", "sqlite",
			"CREATE TRIGGER t5 INSTEAD OF INSERT ON v FOR EACH ROW WHEN (NEW.a > 0) EXECUTE FUNCTION f()",
			"CREATE TRIGGER t5 INSTEAD OF INSERT ON v FOR EACH ROW WHEN (NEW.a > 0) EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by SQLite; the trigger body must be a SQL statement"},
		},
		// Postgres to Postgres keeps the trigger as written and reports nothing.
		{
			"postgres", "postgres",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION check_balance()",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION CHECK_BALANCE()",
			nil,
		},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
		e, err := MustDialect(c.read).ParseOne(c.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = MustDialect(c.write).Generate(e, &GenerateOptions{UnsupportedLevel: &raise, MaxUnsupported: 10})
		if len(c.reported) == 0 {
			if err != nil {
				t.Errorf("[%s -> %s] %s: unexpected report %v", c.read, c.write, c.sql, err)
			}
			continue
		}
		var got []string
		if err != nil {
			got = strings.Split(err.Error(), "\n\n")
		}
		if !slices.Equal(got, c.reported) {
			t.Errorf("[%s -> %s] %s:\n reported %q\n want     %q", c.read, c.write, c.sql, got, c.reported)
		}
	}
}
