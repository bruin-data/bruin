package sqlengine

import (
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
		// reported are the unsupported messages expected under UnsupportedLevel Raise; none
		// means generation must succeed under Raise.
		reported []string
	}{
		{
			"postgres", "duckdb",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION check_balance()",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION CHECK_BALANCE()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB", "Trigger WHEN conditions are not supported by DuckDB"},
		},
		{
			"postgres", "duckdb",
			"CREATE TRIGGER t1 AFTER INSERT OR DELETE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t1 AFTER INSERT OR DELETE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by DuckDB", "Triggers on several events (OR) are not supported by DuckDB"},
		},
		{
			"postgres", "duckdb",
			"CREATE TRIGGER t2 AFTER TRUNCATE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t2 AFTER TRUNCATE ON accounts FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"TRUNCATE triggers are not supported by DuckDB"},
		},
		{
			"postgres", "sqlite",
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance) EXECUTE FUNCTION check_balance()",
			// SQLite's IS NOT is its null-safe inequality.
			"CREATE TRIGGER conditional_trigger BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS NOT NEW.balance) EXECUTE FUNCTION CHECK_BALANCE()",
			[]string{"EXECUTE FUNCTION in a trigger is not supported by SQLite"},
		},
		{
			"postgres", "sqlite",
			"CREATE TRIGGER t3 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION f()",
			"CREATE TRIGGER t3 AFTER INSERT ON accounts REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION F()",
			[]string{"FOR EACH STATEMENT triggers are not supported by SQLite", "Trigger REFERENCING clauses are not supported by SQLite"},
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
		if err == nil {
			t.Errorf("[%s -> %s] %s: nothing reported, want %q", c.read, c.write, c.sql, c.reported)
			continue
		}
		for _, msg := range c.reported {
			if !strings.Contains(err.Error(), msg) {
				t.Errorf("[%s -> %s] %s: report %q lacks %q", c.read, c.write, c.sql, err, msg)
			}
		}
	}
}
