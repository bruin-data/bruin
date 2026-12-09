package sqlengine

import "testing"

// TestDremio checks Dremio's version references and CREATE TABLE layout clauses: each parses and
// is written back as Dremio SQL, and the output parses back to itself.
func TestDremio(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		// AT <reference> after a table failed to parse under Trino.
		{"SELECT * FROM nessie.sch.t AT BRANCH main", "SELECT * FROM nessie.sch.t AT BRANCH main"},
		{"SELECT * FROM nessie.sch.t AT TAG v1", "SELECT * FROM nessie.sch.t AT TAG v1"},
		{"SELECT * FROM nessie.sch.t AT COMMIT \"7f6a2b\"", "SELECT * FROM nessie.sch.t AT COMMIT \"7f6a2b\""},
		{"SELECT * FROM nessie.sch.t AT REF dev", "SELECT * FROM nessie.sch.t AT REF dev"},
		{"SELECT * FROM nessie.sch.t AT SNAPSHOT '5393090506354317772'", "SELECT * FROM nessie.sch.t AT SNAPSHOT '5393090506354317772'"},
		{"SELECT * FROM nessie.sch.t AT TIMESTAMP '2024-01-01 00:00:00'", "SELECT * FROM nessie.sch.t AT TIMESTAMP '2024-01-01 00:00:00'"},
		{"SELECT * FROM nessie.sch.t AT BRANCH main AS OF '2024-01-01'", "SELECT * FROM nessie.sch.t AT BRANCH main AS OF '2024-01-01'"},
		// The reference comes before the alias.
		{
			"SELECT a.x FROM nessie.sch.t AT BRANCH main AS a JOIN nessie.sch.u AT TAG v1 b ON a.id = b.id",
			"SELECT a.x FROM nessie.sch.t AT BRANCH main AS a JOIN nessie.sch.u AT TAG v1 AS b ON a.id = b.id",
		},
		// An INSERT writes to a branch; the branch comes before the column list.
		{"INSERT INTO nessie.sch.t AT BRANCH dev SELECT * FROM nessie.sch.s AT BRANCH main", "INSERT INTO nessie.sch.t AT BRANCH dev SELECT * FROM nessie.sch.s AT BRANCH main"},
		{"INSERT INTO nessie.sch.t AT BRANCH dev (a, b) SELECT a, b FROM s", "INSERT INTO nessie.sch.t AT BRANCH dev (a, b) SELECT a, b FROM s"},
		// Standard time travel is written the Dremio way.
		{"SELECT * FROM s.t FOR VERSION AS OF 5", "SELECT * FROM s.t AT SNAPSHOT 5"},
		// AT is still a column name.
		{"SELECT at FROM s.t WHERE at = 1", "SELECT at FROM s.t WHERE at = 1"},
		// CREATE TABLE with PARTITION BY / LOCALSORT BY was kept as unparsed text under Trino, and
		// Trino would write the clauses into WITH (...).
		{"CREATE TABLE s.t PARTITION BY (d) LOCALSORT BY (a) AS SELECT * FROM s.src", "CREATE TABLE s.t PARTITION BY (d) LOCALSORT BY (a) AS SELECT * FROM s.src"},
		{"CREATE TABLE s.t (a INT, d DATE) PARTITION BY (month(d)) LOCALSORT BY (a, b)", "CREATE TABLE s.t (a INTEGER, d DATE) PARTITION BY (MONTH(d)) LOCALSORT BY (a, b)"},
		// Dremio writes LIMIT before OFFSET.
		{"SELECT a FROM s.t LIMIT 7 OFFSET 2", "SELECT a FROM s.t LIMIT 7 OFFSET 2"},
	}
	d := MustDialect("dremio")
	for _, c := range cases {
		e, err := d.ParseOne(c.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		got, err := d.Generate(e, nil)
		if err != nil || got != c.want {
			t.Errorf("%s:\n got %s (%v)\nwant %s", c.sql, got, err, c.want)
			continue
		}
		if again, err := d.ParseOne(got, nil); err != nil {
			t.Errorf("%s: output does not parse: %v", got, err)
		} else if out, _ := d.Generate(again, nil); out != got {
			t.Errorf("%s: round trip gives %s", got, out)
		}
	}

	// Trino keeps its own syntax: no AT references, and partitioning in WITH (...).
	trino := MustDialect("trino")
	if _, err := trino.ParseOne("SELECT * FROM s.t AT BRANCH main", nil); err == nil {
		t.Error("trino parsed AT BRANCH")
	}
	e, err := trino.ParseOne("CREATE TABLE s.t (a INT) WITH (partitioned_by = ARRAY['a'])", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := trino.Generate(e, nil); got != "CREATE TABLE s.t (a INTEGER) WITH (PARTITIONED_BY=ARRAY['a'])" {
		t.Errorf("trino partitioning: %s", got)
	}
}
