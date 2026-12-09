package sqlengine

import "testing"

// TestVertica checks Vertica's table layout clauses and date functions: each parses and is
// written back as Vertica SQL, and the output parses back to itself.
func TestVertica(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		// CREATE TABLE with layout clauses was kept as unparsed text under Postgres.
		{"CREATE TABLE s.t (a INT, b VARCHAR(10)) ORDER BY a SEGMENTED BY HASH(a) ALL NODES", "CREATE TABLE s.t (a INT, b VARCHAR(10)) ORDER BY a SEGMENTED BY HASH(a) ALL NODES"},
		{"CREATE TABLE s.t (a INT) UNSEGMENTED ALL NODES KSAFE", "CREATE TABLE s.t (a INT) UNSEGMENTED ALL NODES KSAFE"},
		{
			"CREATE TABLE s.t (a INT, d DATE) ORDER BY a SEGMENTED BY HASH(a) ALL NODES OFFSET 1 KSAFE 1 PARTITION BY YEAR(d) GROUP BY d",
			"CREATE TABLE s.t (a INT, d DATE) ORDER BY a SEGMENTED BY HASH(a) ALL NODES OFFSET 1 KSAFE 1 PARTITION BY YEAR(d) GROUP BY d",
		},
		// In a CREATE TABLE ... AS the clauses follow the query; SEGMENTED is not the table's alias.
		{"CREATE TABLE s.t AS SELECT * FROM s.src SEGMENTED BY HASH(a) ALL NODES", "CREATE TABLE s.t AS SELECT * FROM s.src SEGMENTED BY HASH(a) ALL NODES"},
		{"CREATE TABLE s.t AS SELECT * FROM s.src ORDER BY a UNSEGMENTED ALL NODES KSAFE 1", "CREATE TABLE s.t AS SELECT * FROM s.src ORDER BY a UNSEGMENTED ALL NODES KSAFE 1"},
		// An ordinary alias still works.
		{"SELECT x.a FROM s.src x", "SELECT x.a FROM s.src AS x"},
		{`SELECT "segmented".a FROM s.src "segmented"`, `SELECT "segmented".a FROM s.src AS "segmented"`},
		{`CREATE TABLE s.t ("segmented" INT) ORDER BY "segmented" UNSEGMENTED ALL NODES`, `CREATE TABLE s.t ("segmented" INT) ORDER BY "segmented" UNSEGMENTED ALL NODES`},
		// Unquoted date parts are date parts, not columns.
		{"SELECT DATEDIFF(day, a, b), DATEADD(hour, 1, a) FROM s.t", "SELECT DATEDIFF(DAY, a, b), DATEADD(HOUR, 1, a) FROM s.t"},
		// DATEDIFF / DATEADD take a date part first; Postgres read it as a date.
		{"SELECT DATEDIFF('day', a, b), TIMESTAMPADD('hour', 1, a) FROM s.t", "SELECT DATEDIFF(DAY, a, b), DATEADD(HOUR, 1, a) FROM s.t"},
	}
	d := MustDialect("vertica")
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

	// Postgres keeps its storage parameters in WITH (...).
	pg := MustDialect("postgres")
	e, err := pg.ParseOne("CREATE TABLE s.t (a INT) WITH (fillfactor = 70)", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := pg.Generate(e, nil); got != "CREATE TABLE s.t (a INT) WITH (fillfactor=70)" {
		t.Errorf("postgres storage parameters: %s", got)
	}
}
