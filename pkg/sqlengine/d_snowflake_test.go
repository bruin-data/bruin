package sqlengine

import "testing"

func TestSnowflakeModelCTE(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		{"WITH m AS MODEL db.models.my_model VERSION v1 SELECT m!PREDICT(x => 1) AS p", ""},
		{"WITH m AS MODEL my_model SELECT m!PREDICT(x => 1) AS p", ""},
		{"with m as model my_model version v1 select m!predict(x => 1) as p", "WITH m AS MODEL my_model VERSION v1 SELECT m!PREDICT(x => 1) AS p"},
		{"WITH m AS MODEL my_model, src AS (SELECT * FROM t) SELECT m!PREDICT(INPUT_DATA => {*}) AS p FROM src", ""},
		{"WITH model AS (SELECT 1 AS x) SELECT * FROM model", ""},
	}
	for _, c := range cases {
		want := c.want
		if want == "" {
			want = c.sql
		}
		if got := transpileOne(t, "snowflake", "snowflake", c.sql); got != want {
			t.Errorf("%s:\n got %s\nwant %s", c.sql, got, want)
		}
	}
	for _, sql := range []string{
		"WITH m AS SELECT 1",
		"WITH m AS MODEL my_model VERSION, src AS (SELECT * FROM t) SELECT * FROM src",
		"WITH m AS MODEL my_model VERSION SELECT m!PREDICT(x => 1) AS p",
		"WITH m AS MODEL SELECT 1",
	} {
		if _, err := MustDialect("snowflake").Parse(sql, nil); err == nil {
			t.Errorf("%s: expected a parse error", sql)
		}
	}
}
