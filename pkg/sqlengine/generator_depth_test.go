package sqlengine

import "testing"

// TestNullOrderingInsideAggregateTerminates covers ORDER BY keys inside an aggregate that share a
// name with the aggregate's own projection alias. Trino sorts NULLs last and MySQL / T-SQL sort
// them first, so the generator adds a CASE key to keep Trino's order. That key used to resolve
// `v` to the projection `ARRAY_AGG(...) AS v`, which contains the key itself, and generation
// recursed until the Go stack overflowed and killed the process.
func TestNullOrderingInsideAggregateTerminates(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{
			"trino", "mysql",
			"SELECT ARRAY_AGG(v ORDER BY v) AS v FROM t",
			"SELECT GROUP_CONCAT(v ORDER BY CASE WHEN v IS NULL THEN 1 ELSE 0 END, v) AS v FROM t",
		},
		{
			"trino", "mysql",
			"SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS v FROM t",
			"SELECT GROUP_CONCAT(v ORDER BY CASE WHEN v IS NULL THEN 1 ELSE 0 END, v SEPARATOR ',') AS v FROM t",
		},
		{
			"trino", "tsql",
			"SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS v FROM t",
			"SELECT STRING_AGG(v, ',') WITHIN GROUP (ORDER BY CASE WHEN v IS NULL THEN 1 ELSE 0 END, v) AS v FROM t",
		},
		// The key names another projection: inside the aggregate it is still the column, not
		// the alias, because an aggregate's ORDER BY cannot see projection aliases.
		{
			"trino", "mysql",
			"SELECT a + 1 AS v, ARRAY_AGG(b ORDER BY v) AS w FROM t",
			"SELECT a + 1 AS v, GROUP_CONCAT(b ORDER BY CASE WHEN v IS NULL THEN 1 ELSE 0 END, v) AS w FROM t",
		},
		// A query's own ORDER BY still resolves the alias, because MySQL evaluates the CASE
		// in FROM-clause scope where the alias is not visible.
		{
			"trino", "mysql",
			"SELECT a + 1 AS v FROM t ORDER BY v",
			"SELECT a + 1 AS v FROM t ORDER BY CASE WHEN a + 1 IS NULL THEN 1 ELSE 0 END, a + 1",
		},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
}

// TestGenerateDepthLimit checks that a tree nested beyond maxGenerateDepth fails with an error
// instead of overflowing the Go stack, which recover cannot catch.
func TestGenerateDepthLimit(t *testing.T) {
	t.Parallel()
	e := New(KColumn, "this", New(KIdentifier, "this", "a"))
	for range maxGenerateDepth + 1 {
		e = Paren(e)
	}
	if out, err := MustDialect("").Generate(e, nil); err == nil || err.Error() != "maximum recursion depth exceeded" {
		t.Fatalf("got %d bytes, err %v; want maximum recursion depth exceeded", len(out), err)
	}

	e = New(KColumn, "this", New(KIdentifier, "this", "a"))
	for range maxGenerateDepth / 2 {
		e = Paren(e)
	}
	if _, err := MustDialect("").Generate(e, nil); err != nil {
		t.Fatalf("depth %d: %v", maxGenerateDepth/2, err)
	}
}
