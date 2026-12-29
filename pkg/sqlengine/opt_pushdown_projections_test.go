package sqlengine

import "testing"

// A column nobody reads can only go if it does not multiply the rows.
func TestPushdownProjectionsSetReturningFunctions(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct{ name, dialect, sql, want string }{
		{
			"in the column itself", "duckdb",
			"SELECT s.a FROM (SELECT x.a AS a, ABS(UNNEST(x.l)) AS b FROM x) AS s",
			"SELECT s.a FROM (SELECT x.a AS a, ABS(UNNEST(x.l)) AS b FROM x) AS s",
		},
		{
			"in a subquery of the column", "duckdb",
			"SELECT s.a FROM (SELECT x.a AS a, (SELECT MAX(v.i) FROM UNNEST(x.l) AS v(i)) AS b FROM x) AS s",
			"SELECT s.a FROM (SELECT x.a AS a FROM x) AS s",
		},
		{
			"in both", "duckdb",
			"SELECT s.a FROM (SELECT x.a AS a, UNNEST(x.l) + (SELECT MAX(v.i) FROM UNNEST(x.l) AS v(i)) AS b FROM x) AS s",
			"SELECT s.a FROM (SELECT x.a AS a, UNNEST(x.l) + (SELECT MAX(v.i) FROM UNNEST(x.l) AS v(i)) AS b FROM x) AS s",
		},
		{
			"UNNEST before IN", "duckdb",
			"SELECT s.a FROM (SELECT x.a AS a, UNNEST(x.l) IN (1, 2) AS b FROM x) AS s",
			"SELECT s.a FROM (SELECT x.a AS a, UNNEST(x.l) IN (1, 2) AS b FROM x) AS s",
		},
		{
			"IN UNNEST", "bigquery",
			"SELECT s.a FROM (SELECT x.a AS a, x.b IN UNNEST(x.l) AS b FROM x) AS s",
			"SELECT s.a FROM (SELECT x.a AS a FROM x) AS s",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d := MustDialect(tt.dialect)
			tree, err := d.ParseOne(tt.sql, nil)
			if err != nil {
				t.Fatal(err)
			}
			got, err := d.Generate(PushdownProjections(tree, nil, true, d), nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got  %s\nwant %s", got, tt.want)
			}
		})
	}
}
