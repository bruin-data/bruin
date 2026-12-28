package sqlengine

import "testing"

// TestSyntaxRoundTrip checks vendor syntax that has to parse, because `bruin validate` rejects an
// asset that doesn't, and to be written back without losing any of it.
func TestSyntaxRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct{ dialect, sql, want string }{
		{"clickhouse", "SELECT groupArraySorted(3)(number), sparkbar(9)(a, b), my_udf(1)(x) AS z FROM t", ""},
		{"clickhouse", "SELECT * FROM t ORDER BY a LIMIT 2 BY id LIMIT 9", ""},
		{"clickhouse", "SELECT arrayMax(x -> x * 2, arr), arrayMin(arr) FROM t", ""},
		{"clickhouse", "SELECT arrayMap(x -> x = 0 ? NULL : x, arr) FROM t", "SELECT arrayMap(x -> CASE WHEN x = 0 THEN NULL ELSE x END, arr) FROM t"},
		{"clickhouse", "SELECT count(DISTINCT a ? b : c) FROM t", "SELECT count(DISTINCT CASE WHEN a THEN b ELSE c END) FROM t"},
		{"clickhouse", "SELECT sum(1 - x AS i), i FROM t", ""},
		{"clickhouse", "INSERT INTO FUNCTION file('x.csv') (a, b) SELECT 1, 2", ""},
		{"clickhouse", "INSERT INTO FUNCTION file('x.csv') (SELECT 1)", ""},

		{"databricks", "MERGE WITH SCHEMA EVOLUTION INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *", ""},
		{"databricks", "INSERT WITH SCHEMA EVOLUTION INTO t SELECT * FROM s", ""},
		{"databricks", "INSERT WITH SCHEMA EVOLUTION OVERWRITE TABLE t SELECT * FROM s", ""},

		{"bigquery", "SELECT * FROM APPENDS(TABLE d.t, NULL, NULL) AS a", ""},
		{"bigquery", "SELECT * FROM ML.WEIGHTS(MODEL `p.d.m`)", ""},
		{"bigquery", "SELECT * FROM d.f(input_table => TABLE d.t, input_model => MODEL d.m)", ""},
		{"bigquery", "SELECT MAX(model.x), CONCAT(model, a), f(model => 1) FROM d.t", ""},
		{"bigquery", "SELECT * FROM d.t MATCH_RECOGNIZE (PARTITION BY a ORDER BY b MEASURES MAX(x) AS m PATTERN (low+ high) DEFINE low AS x < 1, high AS x > 1)", ""},

		{"tsql", "SELECT * FROM t WHERE c = @c OPTION(OPTIMIZE FOR (@c = 'S', @p UNKNOWN), RECOMPILE, USE HINT ('A', 'B'), MAXDOP 2)", ""},
		{"tsql", "SELECT * FROM t OPTION(OPTIMIZE FOR UNKNOWN)", ""},
		{"tsql", "SELECT * FROM t AS e OPTION(TABLE HINT (e, FORCESEEK))", ""},
		{"tsql", "SET @i += 1", ""},
		{"tsql", "WHILE @i < 10 BEGIN SET @i -= 1 + 2; END", ""},
		{"tsql", "UPDATE t SET a += 1, b *= c + 2 WHERE d = 1", ""},
		{"tsql", "SELECT @i |= 8, @x ^= 2, @y %= 3, @z /= 2, @w &= 1", ""},
		{"tsql", "SELECT @total += amount FROM raw.t", ""},
		{"tsql", "SELECT a FROM t WHERE a =-1 AND b >=+1", "SELECT a FROM t WHERE a = -1 AND b >= 1"},
		{"fabric", "UPDATE t SET a += 1", ""},

		{"postgres", "SELECT 1_000_000 AS n", "SELECT 1000000 AS n"},
	}
	for _, c := range cases {
		d := MustDialect(c.dialect)
		e, err := d.ParseOne(c.sql, nil)
		if err != nil {
			t.Errorf("%s: %s: %v", c.dialect, c.sql, err)
			continue
		}
		got, err := d.Generate(e, nil)
		want := c.want
		if want == "" {
			want = c.sql
		}
		if err != nil || got != want {
			t.Errorf("%s:\n in   %s\n got  %s (%v)\n want %s", c.dialect, c.sql, got, err, want)
			continue
		}
		if again, err := d.ParseOne(got, nil); err != nil {
			t.Errorf("%s: output does not parse: %s: %v", c.dialect, got, err)
		} else if out, _ := d.Generate(again, nil); out != got {
			t.Errorf("%s: round trip of %s gives %s", c.dialect, got, out)
		}
	}
}

// TestLateralSubqueryLineage checks that the columns of a LATERAL or APPLY subquery trace to what
// that subquery selects, and not to whatever columns it is correlated on.
func TestLateralSubqueryLineage(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ dialect, sql, want string }{
		{"tsql", "SELECT x.amount FROM users u CROSS APPLY (SELECT TOP 1 o.amount FROM orders o WHERE o.user_id = u.id) x", "amount=[orders.amount]"},
		{"tsql", "SELECT v.k FROM orders o CROSS APPLY (VALUES (o.amount), (o.user_id)) v(k)", "k=[orders.amount orders.user_id]"},
		{"postgres", "SELECT x.b FROM users u, LATERAL (SELECT o.user_id, o.amount FROM orders o WHERE o.user_id = u.id) x(a, b)", "b=[orders.amount]"},
		{"postgres", "SELECT x.k FROM users u CROSS JOIN LATERAL (SELECT u.id + o.amount AS k FROM orders o) x", "k=[orders.amount users.id]"},
		{"postgres", "SELECT y.b FROM users u, LATERAL (SELECT u.id AS a) x, LATERAL (SELECT x.a + 1 AS b) y", "b=[users.id]"},
		// These read themselves, which must not recurse forever.
		{"postgres", "SELECT x.a FROM LATERAL (SELECT x.a AS a) x", "a=[]"},
		{"postgres", "SELECT x.a, y.b FROM LATERAL (SELECT y.b AS a) x, LATERAL (SELECT x.a AS b) y", "a=[] b=[]"},
		{"postgres", "WITH RECURSIVE t AS (SELECT id AS n FROM users UNION ALL SELECT l.m FROM t, LATERAL (SELECT t.n + 1 AS m) l) SELECT n FROM t", "n=[users.id]"},
	} {
		if got, _ := regressionLineage(c.dialect, c.sql, nil); got != c.want {
			t.Errorf("%s: %s\n got  %s\n want %s", c.dialect, c.sql, got, c.want)
		}
	}
}
