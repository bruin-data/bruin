package sqlengine

import (
	"strings"
	"testing"
)

// TestJoinUnnestToLateralViewKeepsJoinSemantics covers joins over UNNEST written for the
// dialects that turn them into LATERAL VIEW EXPLODE. A LEFT JOIN used to become a plain LATERAL
// VIEW, an inner join, so rows whose array is empty or NULL disappeared; an inner join's ON
// condition was dropped; and RIGHT/FULL joins and LEFT joins with a condition silently became
// inner joins.
func TestJoinUnnestToLateralViewKeepsJoinSemantics(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, sql, want string }{
		// LATERAL VIEW OUTER keeps the outer row, with NULLs, like LEFT JOIN ... ON TRUE.
		{"trino", "SELECT x FROM a LEFT JOIN UNNEST(a.arr) AS t(x) ON TRUE", "SELECT x FROM a LATERAL VIEW OUTER EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT x FROM a LEFT OUTER JOIN UNNEST(a.arr) AS t(x) ON TRUE", "SELECT x FROM a LATERAL VIEW OUTER EXPLODE(a.arr) t AS x"},
		{"bigquery", "SELECT x FROM a LEFT JOIN UNNEST(a.arr) AS x", "SELECT x FROM a LATERAL VIEW OUTER EXPLODE(a.arr) AS x"},
		{"postgres", "SELECT x FROM a LEFT JOIN LATERAL UNNEST(a.arr) AS t(x) ON TRUE", "SELECT x FROM a LATERAL VIEW OUTER EXPLODE(a.arr) t AS x"},
		// Inner joins stay plain LATERAL VIEWs; a join condition moves to WHERE.
		{"trino", "SELECT x FROM a CROSS JOIN UNNEST(a.arr) AS t(x)", "SELECT x FROM a LATERAL VIEW EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT x FROM a JOIN UNNEST(a.arr) AS t(x) ON TRUE", "SELECT x FROM a LATERAL VIEW EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT x FROM a JOIN UNNEST(a.arr) AS t(x) ON x > 0", "SELECT x FROM a LATERAL VIEW EXPLODE(a.arr) t AS x WHERE x > 0"},
		{"trino", "SELECT x FROM a INNER JOIN UNNEST(a.arr) AS t(x) ON x > 0 WHERE a.id = 1", "SELECT x FROM a LATERAL VIEW EXPLODE(a.arr) t AS x WHERE a.id = 1 AND x > 0"},
		// A RIGHT join before the unnest keeps its place: LATERAL VIEW follows it either way, and a
		// later LEFT join commutes with the unnest of a's array.
		{"trino", "SELECT x FROM a RIGHT JOIN b ON a.id = b.id CROSS JOIN UNNEST(a.arr) AS t(x)", "SELECT x FROM a RIGHT JOIN b ON a.id = b.id LATERAL VIEW EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT x FROM a CROSS JOIN UNNEST(a.arr) AS t(x) LEFT JOIN b ON a.id = b.id", "SELECT x FROM a LEFT JOIN b ON a.id = b.id LATERAL VIEW EXPLODE(a.arr) t AS x"},
		// A later UNNEST may unnest an earlier one: its LATERAL VIEW follows it.
		{
			"trino",
			"SELECT y FROM a CROSS JOIN UNNEST(a.arr) AS t(x) CROSS JOIN UNNEST(t.x) AS u(y)",
			"SELECT y FROM a LATERAL VIEW EXPLODE(a.arr) t AS x LATERAL VIEW EXPLODE(t.x) u AS y",
		},
		// A later join may reuse the unnest's names for its own: a table named x, or a column x
		// of its own nested query.
		{"trino", "SELECT t.x FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN t.b ON a.id = t.b.id", "SELECT t.x FROM a JOIN t.b ON a.id = t.b.id LATERAL VIEW EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT t.x FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN x ON a.id = x.id", "SELECT t.x FROM a JOIN x ON a.id = x.id LATERAL VIEW EXPLODE(a.arr) t AS x"},
		{"trino", "SELECT t.x FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN (SELECT x FROM b) AS s ON a.id = s.x", "SELECT t.x FROM a JOIN (SELECT x FROM b) AS s ON a.id = s.x LATERAL VIEW EXPLODE(a.arr) t AS x"},
		// Each join keeps its own kind when there are several.
		{
			"trino",
			"SELECT x, y FROM a LEFT JOIN UNNEST(a.xs) AS t(x) ON TRUE CROSS JOIN UNNEST(a.ys) AS u(y)",
			"SELECT x, y FROM a LATERAL VIEW OUTER EXPLODE(a.xs) t AS x LATERAL VIEW EXPLODE(a.ys) u AS y",
		},
	}
	for _, write := range []string{"spark", "spark2", "hive", "databricks"} {
		for _, c := range cases {
			if got := transpileOne(t, c.read, write, c.sql); got != c.want {
				t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, write, c.sql, got, c.want)
			}
		}
	}
}

// TestJoinUnnestWithoutLateralViewFormIsReported covers joins over UNNEST that LATERAL VIEW
// cannot express. They used to become inner joins without a word; now they are reported.
func TestJoinUnnestWithoutLateralViewFormIsReported(t *testing.T) {
	t.Parallel()
	raise := ErrorLevelRaise
	cases := map[string]string{
		"SELECT x FROM a LEFT JOIN UNNEST(a.arr) AS t(x) ON x > 0": "LEFT JOIN UNNEST with a join condition other than TRUE",
		"SELECT x FROM a RIGHT JOIN UNNEST(a.arr) AS t(x) ON TRUE": "RIGHT JOIN UNNEST cannot be transpiled",
		"SELECT x FROM a FULL JOIN UNNEST(a.arr) AS t(x) ON TRUE":  "FULL JOIN UNNEST cannot be transpiled",
		// NATURAL joins match on the shared column x, which no ON clause names.
		"SELECT x FROM a NATURAL LEFT JOIN UNNEST(a.arr) AS t(x)": "NATURAL JOIN UNNEST cannot be transpiled",
		// LATERAL VIEW applies after every join, so a later RIGHT or FULL join would run first.
		"SELECT b.id FROM a JOIN UNNEST(a.arr) AS t(x) ON a.id > 0 RIGHT JOIN b ON a.id = b.id": "followed by a RIGHT JOIN",
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(x) FULL JOIN b ON a.id = b.id":        "followed by a FULL JOIN",
		// A later join that uses the unnested values would run before they exist.
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN b ON b.id = x":                           "used by a later join condition",
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN b ON b.id = t.x":                         "used by a later join condition",
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(x) JOIN b ON b.id = t.x.id":                      "used by a later join condition",
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(X) JOIN b ON b.id = T.x.id":                      "used by a later join condition",
		"SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS t(X) JOIN b ON b.id = x":                           "used by a later join condition",
		"SELECT s.z FROM a CROSS JOIN UNNEST(a.arr) AS t(x) CROSS JOIN LATERAL (SELECT t.x + 1 AS z) AS s": "used by a later join condition",
		"SELECT s.z FROM a CROSS JOIN UNNEST(a.arr) AS t(x) CROSS JOIN LATERAL (SELECT x + 1 AS z) AS s":   "used by a later join condition",
	}
	// BigQuery's UNNEST(arr) AS x names the value, so x.id is a field of it.
	cases["bigquery:SELECT b.id FROM a CROSS JOIN UNNEST(a.arr) AS x JOIN b ON b.id = x.id"] = "used by a later join condition"
	for sql, msg := range cases {
		read := "trino"
		if r, rest, ok := strings.Cut(sql, ":"); ok && r == "bigquery" {
			read, sql = r, rest
		}
		e, err := MustDialect(read).ParseOne(sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, write := range []string{"spark", "spark2", "hive", "databricks"} {
			_, err := MustDialect(write).Generate(e, &GenerateOptions{UnsupportedLevel: &raise})
			if err == nil || !strings.Contains(err.Error(), msg) {
				t.Errorf("[%s -> %s] %s: got %v, want a report containing %q", read, write, sql, err, msg)
			}
		}
	}
}
