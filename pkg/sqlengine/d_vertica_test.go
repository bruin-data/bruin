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
		// CREATE PROJECTION was unparsed text; it is a Create with the CTAS shape.
		{
			"CREATE PROJECTION s.t_p (a, b) AS SELECT a, b FROM s.t ORDER BY a SEGMENTED BY HASH(a) ALL NODES",
			"CREATE PROJECTION s.t_p (a, b) AS SELECT a, b FROM s.t ORDER BY a SEGMENTED BY HASH(a) ALL NODES",
		},
		{
			"CREATE PROJECTION IF NOT EXISTS s.t_p AS SELECT * FROM s.t ORDER BY a UNSEGMENTED ALL NODES KSAFE 1",
			"CREATE PROJECTION IF NOT EXISTS s.t_p AS SELECT * FROM s.t ORDER BY a UNSEGMENTED ALL NODES KSAFE 1",
		},
		// PROJECTION is still a name elsewhere.
		{"CREATE TABLE projection (a INT)", "CREATE TABLE projection (a INT)"},
		// TIMESERIES and LIMIT ... OVER failed to parse; TIMESERIES is not the table's alias.
		{
			"SELECT slice_time, symbol, TS_FIRST_VALUE(bid) AS b FROM s.ticks WHERE bid > 0 TIMESERIES slice_time AS '3 seconds' OVER (PARTITION BY symbol ORDER BY ts) ORDER BY slice_time",
			"SELECT slice_time, symbol, TS_FIRST_VALUE(bid) AS b FROM s.ticks WHERE bid > 0 TIMESERIES slice_time AS '3 seconds' OVER (PARTITION BY symbol ORDER BY ts) ORDER BY slice_time",
		},
		{"SELECT * FROM s.t LIMIT 2 OVER (PARTITION BY a ORDER BY b DESC)", "SELECT * FROM s.t LIMIT 2 OVER (PARTITION BY a ORDER BY b DESC)"},
		{"SELECT timeseries FROM s.t", "SELECT timeseries FROM s.t"},
		{`SELECT "timeseries".a, "segmented".b FROM s.t "timeseries" JOIN s.u "segmented" ON TRUE`, `SELECT "timeseries".a, "segmented".b FROM s.t AS "timeseries" JOIN s.u AS "segmented" ON TRUE`},
		// An event series join failed to parse.
		{
			"SELECT * FROM s.a LEFT OUTER JOIN s.b ON a.k = b.k AND a.ts INTERPOLATE PREVIOUS VALUE b.ts",
			"SELECT * FROM s.a LEFT OUTER JOIN s.b ON a.k = b.k AND a.ts INTERPOLATE PREVIOUS VALUE b.ts",
		},
		// A historical query failed to parse.
		{"AT EPOCH LATEST SELECT * FROM s.t", "AT EPOCH LATEST SELECT * FROM s.t"},
		{"AT TIME '2024-01-01' SELECT * FROM s.t", "AT TIME '2024-01-01' SELECT * FROM s.t"},
		{
			"AT EPOCH 42 WITH c AS (SELECT a FROM s.u) SELECT * FROM c UNION ALL SELECT a FROM s.t",
			"AT EPOCH 42 WITH c AS (SELECT a FROM s.u) SELECT * FROM c UNION ALL SELECT a FROM s.t",
		},
		// Hints stay where they are written; Postgres moved them before the statement as comments.
		{"INSERT /*+ DIRECT */ INTO s.t SELECT * FROM s.u", "INSERT /*+ DIRECT */ INTO s.t SELECT * FROM s.u"},
		{"SELECT /*+ LABEL(x) */ a FROM s.t", "SELECT /*+ LABEL(x) */ a FROM s.t"},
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
