package sqlparser

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompareQueries(t *testing.T) {
	t.Parallel()

	equivalent := QueryComparison{Verdict: QueryEquivalent}
	rows := QueryComparison{Verdict: QueryChanged, RowsChanged: true}
	changed := func(columns ...string) QueryComparison {
		return QueryComparison{Verdict: QueryChanged, Changed: columns}
	}
	upstream := func(oldSQL, newSQL string) map[string]*QueryComparison {
		return map[string]*QueryComparison{"stg.orders": CompareQueries(oldSQL, newSQL, "duckdb", KnownTables{}, nil)}
	}
	taxChanged := upstream("SELECT id, amount, amount * 0.2 AS tax FROM raw", "SELECT id, amount, amount * 0.25 AS tax FROM raw")

	tests := []struct {
		name      string
		dialect   string
		old, new  string
		tables    KnownTables
		upstreams map[string]*QueryComparison
		want      QueryComparison
	}{
		{
			name: "names, comments and operand order",
			old:  "WITH a AS (SELECT x.id FROM t AS x WHERE x.p = 1 AND x.q > 2) SELECT a.id FROM a",
			new:  "with b as (select y.id from t y where 2 < y.q and 1 = y.p /* same */) select z.id from b z",
			want: equivalent,
		},
		{name: "one expression", old: "SELECT a, b + 1 AS b FROM t", new: "SELECT a, b + 2 AS b FROM t", want: changed("b")},
		{name: "filter", old: "SELECT a FROM t WHERE b > 1", new: "SELECT a FROM t WHERE c > 1", want: rows},
		{name: "NOT IN is not NOT EXISTS", old: "SELECT a FROM t WHERE a NOT IN (SELECT a FROM u)", new: "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a)", want: rows},
		{
			name: "added, removed and changed columns", old: "SELECT a, b, c FROM t", new: "SELECT a, b + 1 AS b, d FROM t",
			want: QueryComparison{Verdict: QueryChanged, Changed: []string{"b"}, Added: []string{"d"}, Removed: []string{"c"}},
		},
		{name: "unused column of a subquery", old: "SELECT x.a FROM (SELECT a, b FROM t) x", new: "SELECT x.a FROM (SELECT a, c FROM t) x", want: equivalent},
		{name: "column behind a star", old: "SELECT * FROM t", new: "SELECT * REPLACE (a + 1 AS a) FROM t", dialect: "bigquery", want: changed("a")},
		{name: "renamed column behind a star", old: "SELECT * FROM (SELECT * RENAME (b AS p) FROM t) x", new: "SELECT * FROM (SELECT * FROM t) x", want: QueryComparison{Verdict: QueryChanged, Added: []string{"b"}, Removed: []string{"p"}}},

		{name: "ORDER BY that picks the row of DISTINCT ON", dialect: "postgres", old: "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b", new: "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC", want: rows},
		{name: "named column moved behind a star that may repeat it", old: "SELECT SUM(a) AS n FROM (SELECT g AS a, * FROM t)", new: "SELECT SUM(a) AS n FROM (SELECT *, g AS a FROM t)", want: changed("n")},
		{name: "named column that stays behind a star", old: "SELECT a FROM (SELECT *, g AS a FROM t)", new: "SELECT a FROM (SELECT *, h, g AS a FROM t)", want: equivalent},
		{name: "UNNEST before IN repeats rows", old: "SELECT x.a FROM (SELECT a, UNNEST(l) IN (1, 2) AS b FROM t) x", new: "SELECT a FROM t", want: rows},
		{name: "variable set from another one", dialect: "bigquery", old: "DECLARE x INT64 DEFAULT 1; DECLARE y INT64 DEFAULT x; SELECT y AS a", new: "DECLARE x INT64 DEFAULT 2; DECLARE y INT64 DEFAULT x; SELECT y AS a", want: changed("a")},
		{
			name: "windows whose names differ in case", dialect: "postgres",
			old: `SELECT a, RANK() OVER "W" AS n FROM t WINDOW "W" AS (ORDER BY a), w AS (ORDER BY b)`, new: `SELECT a, RANK() OVER w AS n FROM t WINDOW "W" AS (ORDER BY a), w AS (ORDER BY b)`, want: changed("n"),
		},

		// Subqueries that only pick columns or filter.
		{
			name: "CTE moved into the query",
			old:  "WITH c AS (SELECT a AS k, b FROM t WHERE b > 1) SELECT c.k AS p, u.d FROM c LEFT JOIN u ON u.a = c.k WHERE c.k < 9",
			new:  "SELECT t.a AS p, u.d FROM t LEFT JOIN u ON u.a = t.a WHERE t.a < 9 AND t.b > 1",
			want: equivalent,
		},
		{name: "another column in the CTE", old: "WITH c AS (SELECT a, b AS k FROM t) SELECT c.a, c.k FROM c", new: "SELECT t.a, t.c AS k FROM t", want: changed("k")},
		{name: "filter moved out of an outer join", old: "SELECT u.d FROM u LEFT JOIN (SELECT a FROM t WHERE b > 1) x ON x.a = u.a", new: "SELECT u.d FROM u LEFT JOIN t x ON x.a = u.a WHERE x.b > 1", want: rows},
		{name: "random filter moved out of a join", old: "SELECT u.d FROM (SELECT a FROM t WHERE random() < 0.5) x JOIN u ON x.a = u.a", new: "SELECT u.d FROM t x JOIN u ON x.a = u.a WHERE random() < 0.5", want: rows},
		{name: "filter moved out of the optional side of a join", old: "SELECT u.d FROM (SELECT a FROM t WHERE b > 1) x RIGHT JOIN u ON x.a = u.a", new: "SELECT u.d FROM t x RIGHT JOIN u ON x.a = u.a WHERE x.b > 1", want: rows},
		{name: "column name that becomes a field", dialect: "bigquery", old: "SELECT x.c, STRUCT(x.k) AS s FROM (SELECT a AS k, c FROM t) x", new: "SELECT x.c, STRUCT(x.a) AS s FROM t x", want: changed("s")},
		{name: "subquery with LIMIT", old: "SELECT x.a FROM (SELECT a FROM t LIMIT 3) x", new: "SELECT x.a FROM t x", want: rows},

		{name: "named window", old: "SELECT a, SUM(b) OVER w AS s FROM t WINDOW w AS (PARTITION BY a ORDER BY c ROWS 2 PRECEDING)", new: "SELECT a, SUM(b) OVER (PARTITION BY a ORDER BY c ROWS 2 PRECEDING) AS s FROM t", want: equivalent},
		{name: "named window that changes", old: "SELECT a, SUM(b) OVER w AS s FROM t WINDOW w AS (PARTITION BY a ORDER BY c)", new: "SELECT a, SUM(b) OVER w AS s FROM t WINDOW w AS (PARTITION BY a ORDER BY d)", want: changed("s")},
		{name: "named window that filters", old: "SELECT a FROM t WINDOW w AS (PARTITION BY a ORDER BY c) QUALIFY ROW_NUMBER() OVER w = 1", new: "SELECT a FROM t WINDOW w AS (PARTITION BY a ORDER BY d) QUALIFY ROW_NUMBER() OVER w = 1", want: rows},
		{name: "window that adds to a named one", old: "SELECT a, SUM(b) OVER (w ORDER BY c) AS s FROM t WINDOW w AS (PARTITION BY a)", new: "SELECT a, SUM(b) OVER (w ORDER BY c) AS s FROM t WINDOW w AS (PARTITION BY d)", want: rows},

		// Columns that decide which rows are returned.
		{name: "grouping key", old: "SELECT a AS p, SUM(b) AS s FROM t GROUP BY p", new: "SELECT c AS p, SUM(b) AS s FROM t GROUP BY p", want: rows},
		{name: "GROUP BY ALL", old: "SELECT a, SUM(b) AS s FROM t GROUP BY ALL", new: "SELECT a + 1 AS a, SUM(b) AS s FROM t GROUP BY ALL", want: rows},
		{name: "ORDER BY ALL with LIMIT", old: "SELECT a, b FROM t ORDER BY ALL LIMIT 3", new: "SELECT a, b + 1 AS b FROM t ORDER BY ALL LIMIT 3", want: rows},
		{
			name: "LIMIT after a set operation",
			old:  "SELECT x.a FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u ORDER BY b LIMIT 3) x",
			new:  "SELECT x.a FROM (SELECT a, b FROM t UNION ALL SELECT a, c FROM u ORDER BY b LIMIT 3) x",
			want: rows,
		},
		{name: "DISTINCT", old: "SELECT x.a FROM (SELECT DISTINCT a, b FROM t) x", new: "SELECT x.a FROM (SELECT DISTINCT a, c FROM t) x", want: rows},

		// Names whose meaning depends on columns the query does not show.
		{name: "GROUP BY an alias that may be a column", old: "SELECT a + 1 AS p, COUNT(*) AS n FROM t GROUP BY p", new: "SELECT a + 1 AS p, COUNT(*) AS n FROM t GROUP BY 1", want: rows},
		{name: "GROUP BY an alias that is no column", old: "SELECT x.a + 1 AS p, COUNT(*) AS n FROM (SELECT a FROM t) x GROUP BY p", new: "SELECT x.a + 1 AS p, COUNT(*) AS n FROM (SELECT a FROM t) x GROUP BY 1", want: equivalent},
		{
			name: "a subquery may read a column of the query around it",
			old:  "SELECT x.a FROM (SELECT a, b AS p FROM t) x WHERE x.a IN (SELECT c FROM u WHERE d = p)",
			new:  "SELECT x.a FROM (SELECT a, b + 1 AS p FROM t) x WHERE x.a IN (SELECT c FROM u WHERE d = p)",
			want: rows,
		},
		{
			name: "whole row", dialect: "bigquery",
			old:  "SELECT x.a, TO_JSON(x) AS j FROM (SELECT a, b FROM t) x",
			new:  "SELECT x.a, TO_JSON(x) AS j FROM (SELECT a, c AS b FROM t) x",
			want: changed("j"),
		},
		{name: "whole row in another order", dialect: "bigquery", old: "SELECT TO_JSON(x) AS j FROM (SELECT * FROM t) x", new: "SELECT TO_JSON(x) AS j FROM (SELECT b, * EXCEPT (b) FROM t) x", want: changed("j")},
		{name: "struct in another order", dialect: "bigquery", old: "SELECT a, ARRAY(SELECT AS STRUCT * FROM u) AS s FROM t", new: "SELECT a, ARRAY(SELECT AS STRUCT b, * EXCEPT (b) FROM u) AS s FROM t", want: changed("s")},

		{
			name: "a guessed column does not hide one of the query around it",
			old:  "SELECT x.a, (SELECT MAX(z.b) FROM (SELECT * FROM t) z WHERE z.a = p) AS m FROM (SELECT a, b AS p FROM u) x",
			new:  "SELECT x.a, (SELECT MAX(z.b) FROM (SELECT * FROM t) z WHERE z.a = p) AS m FROM (SELECT a, b + 1 AS p FROM u) x",
			want: changed("m"),
		},
		{name: "key that a FULL JOIN fills in", old: "SELECT COALESCE(x.a, y.a) AS a FROM t x FULL JOIN u y ON y.a = x.a", new: "SELECT x.a FROM t x FULL JOIN u y ON y.a = x.a", want: changed("a")},
		{name: "key that a LEFT JOIN cannot fill in", old: "SELECT COALESCE(x.a, y.a) AS a FROM t x LEFT JOIN u y ON y.a = x.a", new: "SELECT x.a FROM t x LEFT JOIN u y ON y.a = x.a", want: equivalent},
		{name: "a name the * may also have", old: "SELECT s.g FROM (SELECT t.* EXCLUDE (g), b + 1 AS g FROM t) s", new: "SELECT s.g FROM (SELECT t.*, b + 1 AS g FROM t) s", want: changed("g")},
		{
			name: "a name that EXCLUDE leaves to another output column",
			old:  "SELECT b + 1 AS a, a AS c FROM (SELECT * EXCLUDE (a) FROM t) x",
			new:  "SELECT b + 1 AS a, a AS c FROM (SELECT * EXCLUDE (g) FROM t) x",
			want: changed("c"),
		},
		{name: "the same where repeated names are an error", dialect: "bigquery", old: "SELECT * EXCEPT (g) FROM (SELECT t.*, b + 1 AS g FROM t)", new: "SELECT * EXCEPT (g) FROM (SELECT t.*, b + 2 AS g FROM t)", want: equivalent},
		{
			name: "REPLACE of a column that a joined table may also have", dialect: "bigquery",
			old:  "SELECT * REPLACE (a + 1 AS d) FROM t JOIN (SELECT d, k FROM u) x ON t.b = x.k",
			new:  "SELECT * REPLACE (a + 2 AS d) FROM t JOIN (SELECT d, k FROM u) x ON t.b = x.k",
			want: changed("d"),
		},
		{name: "repeated output name", old: "SELECT a AS p, b AS p FROM t", new: "SELECT a AS p FROM t", want: QueryComparison{Verdict: QueryChanged, RowsChanged: true, Reason: "old version: two output columns have the same name"}},

		// Fields of a struct.
		{name: "column next to a struct", dialect: "bigquery", old: "SELECT f(x).*, a FROM t", new: "SELECT f(x).*, a + 1 AS a FROM t", want: changed("a")},
		{name: "field read from a struct that changes", dialect: "bigquery", old: "SELECT s.p, s.a FROM (SELECT f(x).*, a FROM t) s", new: "SELECT s.p, s.a FROM (SELECT f(x + 1).*, a FROM t) s", want: QueryComparison{Verdict: QueryChanged, Changed: []string{"p"}}},
		{name: "table and struct may both have the column", dialect: "bigquery", old: "SELECT s.p FROM (SELECT t.*, f(t.x).* FROM t) s", new: "SELECT s.p FROM (SELECT t.*, f(t.x + 1).* FROM t) s", want: changed("p")},

		// Columns that are matched or picked by position, which a * does not show.
		{name: "column under a * in a UNION", old: "SELECT * FROM t UNION ALL SELECT b + 1 AS q, a FROM u", new: "SELECT * FROM t UNION ALL SELECT b + 2 AS q, a FROM u", want: changed("other columns of t")},
		{name: "column after a * in a UNION", old: "SELECT *, 'x' AS app FROM t UNION ALL SELECT *, 'y' AS app FROM u", new: "SELECT *, 'x' AS app FROM t UNION ALL SELECT *, 'z' AS app FROM u", want: changed("app")},
		{name: "a * in another order in a UNION", old: "SELECT x.a FROM (SELECT * FROM t UNION ALL SELECT * FROM u) x", new: "SELECT x.a FROM (SELECT * FROM t UNION ALL SELECT b, * EXCLUDE (b) FROM u) x", want: changed("a")},
		{name: "a * renamed by position", old: "SELECT x.p FROM (SELECT * FROM t) x(p, q)", new: "SELECT x.p FROM (SELECT * FROM t) x(q, p)", want: QueryComparison{Verdict: QueryUnknown, Reason: "old version: the columns of a * are renamed by position"}},
		{name: "columns of a join in another order", old: "SELECT * FROM (SELECT * FROM t JOIN (SELECT d, a FROM u) x USING (a)) y", new: "SELECT * FROM (SELECT a, * EXCLUDE (a) FROM t JOIN (SELECT d, a FROM u) x USING (a)) y", want: QueryComparison{Verdict: QueryChanged, Reordered: true}},
		{name: "columns that only the right side of a UNION BY NAME may have", old: "SELECT * FROM u UNION ALL BY NAME SELECT g, c FROM t", new: "SELECT * FROM u UNION ALL BY NAME SELECT c, g FROM t", want: QueryComparison{Verdict: QueryChanged, Reordered: true}},
		{name: "UNION BY NAME in another order", old: "SELECT a, b FROM t UNION ALL BY NAME SELECT b, a FROM u", new: "SELECT a, b FROM t UNION ALL BY NAME SELECT a, b FROM u", want: equivalent},
		{
			name: "UNION of a * by name instead of by position", dialect: "bigquery",
			old:  "SELECT x.a, x.c FROM (SELECT g AS a, b, c, a AS g FROM t UNION ALL SELECT * FROM (SELECT * FROM t) j) x",
			new:  "SELECT x.a, x.c FROM (SELECT g AS a, b, c, a AS g FROM t UNION ALL BY NAME SELECT * FROM (SELECT * FROM t) j) x",
			want: changed("a", "c"),
		},
		{name: "UNION in another order", old: "SELECT a, b FROM t UNION ALL SELECT b, a FROM u", new: "SELECT a, b FROM t UNION ALL SELECT a, b FROM u", want: changed("a", "b")},
		{name: "ORDER BY 1 over a *", old: "SELECT * FROM t ORDER BY 1 LIMIT 3", new: "SELECT a, * EXCLUDE (a) FROM t ORDER BY 1 LIMIT 3", want: rows},
		{name: "columns in another order", old: "SELECT * FROM t", new: "SELECT b, * EXCLUDE (b) FROM t", want: QueryComparison{Verdict: QueryChanged, Reordered: true}},

		// What the statements before the query define.
		{name: "function", dialect: "bigquery", old: "CREATE TEMP FUNCTION f(x INT64) AS (x + 1); SELECT f(a) AS p, b FROM t", new: "CREATE TEMP FUNCTION f(x INT64) AS (x + 2); SELECT f(a) AS p, b FROM t", want: changed("p")},
		{name: "variable", dialect: "bigquery", old: "DECLARE n INT64 DEFAULT 1; SELECT a + n AS a, b FROM t", new: "DECLARE n INT64 DEFAULT 2; SELECT a + n AS a, b FROM t", want: changed("a")},
		{name: "random values read twice", old: "WITH r AS (SELECT random() AS x) SELECT p.x, q.x AS y FROM r p, r q", new: "SELECT p.x, q.x AS y FROM (SELECT random() AS x) p, (SELECT random() AS x) q", want: rows},

		// A subquery in a column adds no rows of its own.
		{name: "new column with an aggregate in a subquery", old: "SELECT c, x FROM m", new: "SELECT c, x, (SELECT SUM(v.a) FROM v WHERE v.b = m.c) AS y FROM m", want: QueryComparison{Verdict: QueryChanged, Added: []string{"y"}}},
		{name: "new column that reads an array", dialect: "bigquery", old: "SELECT c, SUM(x) AS x FROM m GROUP BY c", new: "SELECT c, SUM(x) AS x, SUM((SELECT SUM(v) FROM UNNEST(m.y) AS v)) AS y FROM m GROUP BY c", want: QueryComparison{Verdict: QueryChanged, Added: []string{"y"}}},
		{name: "column only read by an array subquery", dialect: "bigquery", old: "WITH p AS (SELECT c, MAX(x) AS l FROM t GROUP BY c) SELECT c, ARRAY(SELECT v FROM UNNEST(p.l) AS v) AS l FROM p", new: "WITH p AS (SELECT c, MAX(z) AS l FROM t GROUP BY c) SELECT c, ARRAY(SELECT v FROM UNNEST(p.l) AS v) AS l FROM p", want: changed("l")},
		{name: "new column that multiplies the rows", old: "SELECT c FROM m", new: "SELECT c, UNNEST(y) AS y FROM m", want: QueryComparison{Verdict: QueryChanged, RowsChanged: true, Added: []string{"y"}}},
		{name: "column that the engine's placeholder is named like", old: "SELECT s.a FROM (SELECT a, MAX(x) AS _ FROM t GROUP BY a) s WHERE s._ IS NULL", new: "SELECT s.a FROM (SELECT a, MAX(y) AS _ FROM t GROUP BY a) s WHERE s._ IS NULL", want: rows},

		// Changes in the tables a query reads.
		{name: "upstream column not read", old: "SELECT id, SUM(amount) AS s FROM stg.orders GROUP BY 1", new: "SELECT id, SUM(amount) AS s FROM stg.orders GROUP BY 1", upstreams: taxChanged, want: equivalent},
		{name: "upstream column read", old: "SELECT id, tax * 2 AS t FROM stg.orders", new: "SELECT id, tax * 2 AS t FROM stg.orders", upstreams: taxChanged, want: changed("t")},
		{name: "upstream column filters", old: "SELECT id FROM stg.orders WHERE tax > 1", new: "SELECT id FROM stg.orders WHERE tax > 1", upstreams: taxChanged, want: rows},
		{name: "upstream column behind a star", old: "SELECT * FROM stg.orders", new: "SELECT * FROM stg.orders", upstreams: taxChanged, want: changed("tax")},
		{name: "a CTE named like the changed table", old: "WITH orders AS (SELECT * FROM stg.orders) SELECT tax FROM orders", new: "WITH orders AS (SELECT * FROM stg.orders) SELECT tax FROM orders", upstreams: taxChanged, want: changed("tax")},
		{name: "a CTE that hides the changed table", old: "WITH orders AS (SELECT 1 AS tax) SELECT tax FROM orders", new: "WITH orders AS (SELECT 1 AS tax) SELECT tax FROM orders", upstreams: taxChanged, want: equivalent},
		{name: "upstream rows", old: "SELECT u.a, (SELECT MAX(id) FROM stg.orders) AS m FROM u", new: "SELECT u.a, (SELECT MAX(id) FROM stg.orders) AS m FROM u", upstreams: upstream("SELECT id FROM raw", "SELECT id FROM raw WHERE id > 1"), want: changed("m")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dialect := tt.dialect
			if dialect == "" {
				dialect = "duckdb"
			}
			got := *CompareQueries(tt.old, tt.new, dialect, tt.tables, tt.upstreams)
			got.oldColumns, got.newColumns, got.ordered = nil, nil, false
			got.RowChanges, got.RowsExplained = nil, false // tested on their own
			require.Equal(t, tt.want, got)
		})
	}

	for name, sql := range map[string]string{
		"not a query":                       "DELETE FROM t",
		"a statement before reads a change": "CREATE TEMP TABLE x AS SELECT tax FROM stg.orders; SELECT * FROM x",
	} {
		require.Equal(t, QueryUnknown, CompareQueries(sql, sql, "duckdb", KnownTables{}, taxChanged).Verdict, name)
	}
}

func TestCompareQueriesWithEveryColumn(t *testing.T) {
	t.Parallel()

	tables := KnownTables{Complete: []TableColumns{
		{Name: "raw.t", Columns: []string{"b", "a", "s"}, Types: []string{"INT64", "INT64", "STRUCT<p STRING, q STRUCT<r INT64>>"}},
		{Name: "raw.u", Columns: []string{"a", "b", "s"}, Types: []string{"INT64", "INT64", "STRUCT<p STRING, q STRUCT<r INT64>>"}},
	}}
	tests := []struct {
		name     string
		old, new string
		want     QueryComparison
	}{
		{name: "a * written out", old: "SELECT * FROM raw.t", new: "SELECT b, a, s FROM raw.t", want: QueryComparison{Verdict: QueryEquivalent}},
		{name: "a * written out in another order", old: "SELECT * FROM raw.t", new: "SELECT a, b, s FROM raw.t", want: QueryComparison{Verdict: QueryChanged, Reordered: true}},
		{name: "a * written out without a column", old: "SELECT * FROM raw.t", new: "SELECT b, a FROM raw.t", want: QueryComparison{Verdict: QueryChanged, Removed: []string{"s"}}},
		{
			name: "a UNION matches columns by position", old: "SELECT * FROM raw.t UNION ALL SELECT * FROM raw.u", new: "SELECT * FROM raw.t UNION ALL SELECT a, b + 1, s FROM raw.u",
			want: QueryComparison{Verdict: QueryChanged, Changed: []string{"a"}},
		},
		{name: "fields of a struct", old: "SELECT s.* FROM raw.t", new: "SELECT s.p, s.q FROM raw.t", want: QueryComparison{Verdict: QueryEquivalent}},
		{name: "fields of a struct in a struct", old: "SELECT x.k.q.* FROM (SELECT s AS k FROM raw.t) x", new: "SELECT x.k.q.r + 1 AS r FROM (SELECT s AS k FROM raw.t) x", want: QueryComparison{Verdict: QueryChanged, Changed: []string{"r"}}},
		{
			name: "fields of a struct that may be NULL", old: "SELECT IF(a > 1, s, NULL).*, b FROM raw.t", new: "SELECT IF(a > 1, s, NULL).p, IF(a > 1, s, NULL).q, b + 1 AS b FROM raw.t",
			want: QueryComparison{Verdict: QueryChanged, Changed: []string{"b"}},
		},
		{
			name: "fields of one struct or another", old: "SELECT CASE WHEN a > 1 THEN s ELSE STRUCT(b AS q, b AS p) END.* FROM raw.t", new: "SELECT CASE WHEN a > 1 THEN s ELSE STRUCT(b AS q, a AS p) END.* FROM raw.t",
			want: QueryComparison{Verdict: QueryChanged, Changed: []string{"other columns of case when a > 1 then s else struct(...)"}},
		},
		{name: "a column that the list lacks", old: "SELECT a, z FROM raw.t", new: "SELECT a, z + 1 AS z FROM raw.t", want: QueryComparison{Verdict: QueryChanged, Changed: []string{"z"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := *CompareQueries(tt.old, tt.new, "bigquery", tables, nil)
			got.oldColumns, got.newColumns, got.ordered = nil, nil, false
			require.Equal(t, tt.want, got)
		})
	}
}

func TestCompareQueriesRowDirection(t *testing.T) {
	t.Parallel()

	const eitherWay = RowDirection("either way")
	fewer := map[string]*QueryComparison{"stg.orders": CompareQueries("SELECT id, amount FROM raw", "SELECT id, amount FROM raw WHERE amount > 1", "bigquery", KnownTables{}, nil)}
	tests := []struct {
		name      string
		old, new  string
		upstreams map[string]*QueryComparison
		want      RowDirection // empty if the rows stay the same
		changed   []string
		added     []string
	}{
		{name: "new filter", old: "SELECT a, b FROM t", new: "SELECT a, b + 1 AS b FROM t WHERE a > 1", want: RowsOnlyRemoved, changed: []string{"b"}},
		{name: "filter gone", old: "SELECT a FROM t WHERE a > 1 AND b > 1", new: "SELECT a FROM t WHERE b > 1", want: RowsOnlyAdded},
		{name: "another filter", old: "SELECT a FROM t WHERE a > 1", new: "SELECT a FROM t WHERE b > 1", want: eitherWay},
		{name: "filter under a LIMIT", old: "SELECT a FROM t ORDER BY a LIMIT 5", new: "SELECT a FROM t WHERE b > 1 ORDER BY a LIMIT 5", want: eitherWay},
		{name: "filter under a GROUP BY", old: "SELECT a, SUM(b) AS s FROM t GROUP BY a", new: "SELECT a, SUM(b) AS s FROM t WHERE c > 1 GROUP BY a", want: RowsOnlyRemoved, changed: []string{"s"}},
		{name: "filter under an aggregate that decides the rows", old: "SELECT a FROM t GROUP BY a HAVING SUM(b) > 1", new: "SELECT a FROM t WHERE c > 1 GROUP BY a HAVING SUM(b) > 1", want: eitherWay},
		{name: "filter under a window", old: "SELECT a FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) = 1", new: "SELECT a FROM t WHERE c > 1 QUALIFY ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) = 1", want: eitherWay},
		{name: "filter under a DISTINCT ON", old: "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, c", new: "SELECT DISTINCT ON (a) a, b FROM t WHERE c > 1 ORDER BY a, c", want: eitherWay},
		{name: "new UNION ALL branch", old: "SELECT a FROM t", new: "SELECT a FROM t UNION ALL SELECT a FROM u", want: RowsOnlyAdded},
		{name: "new branch that also drops repeated rows", old: "SELECT x.a FROM (SELECT a FROM t) x WHERE x.a > 1", new: "SELECT x.a FROM (SELECT a FROM t UNION DISTINCT SELECT a FROM u) x WHERE x.a > 1", want: eitherWay},
		{name: "filter on the optional side of a join", old: "SELECT t.a FROM t LEFT JOIN u ON u.k = t.a", new: "SELECT t.a FROM t LEFT JOIN (SELECT k FROM u WHERE c > 1) u ON u.k = t.a", want: eitherWay},
		{name: "filter on a side that a FULL JOIN fills in", old: "SELECT u.a FROM t FULL JOIN u ON u.k = t.a", new: "SELECT u.a FROM (SELECT a FROM t WHERE c > 1) t FULL JOIN u ON u.k = t.a", want: eitherWay},

		{name: "LEFT JOIN on any key", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN u ON u.k = t.a", want: RowsOnlyAdded, added: []string{"b"}},
		{name: "LEFT JOIN on a grouped key", old: "SELECT a FROM t", new: "SELECT t.a, u.n FROM t LEFT JOIN (SELECT k, COUNT(*) AS n FROM u GROUP BY k) u ON u.k = t.a", added: []string{"n"}},
		{name: "LEFT JOIN on part of a grouped key", old: "SELECT a FROM t", new: "SELECT t.a, u.n FROM t LEFT JOIN (SELECT k, j, COUNT(*) AS n FROM u GROUP BY k, j) u ON u.k = t.a", want: RowsOnlyAdded, added: []string{"n"}},
		{name: "LEFT JOIN on another condition than equality", old: "SELECT a FROM t", new: "SELECT t.a, u.n FROM t LEFT JOIN (SELECT k, COUNT(*) AS n FROM u GROUP BY k) u ON u.k > t.a", want: RowsOnlyAdded, added: []string{"n"}},
		{name: "LEFT JOIN on the first row of each key", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN (SELECT k, b FROM u QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY c) = 1) u ON u.k = t.a", added: []string{"b"}},
		{name: "LEFT JOIN on the first row of each other key", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN (SELECT k, b FROM u QUALIFY ROW_NUMBER() OVER (PARTITION BY j ORDER BY c) = 1) u ON u.k = t.a", want: RowsOnlyAdded, added: []string{"b"}},
		{name: "LEFT JOIN on part of the distinct values", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN (SELECT DISTINCT k, b FROM u) u ON u.k = t.a", want: RowsOnlyAdded, added: []string{"b"}},
		{name: "LEFT JOIN on the first row of each key of a named window", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN (SELECT k, b FROM u QUALIFY ROW_NUMBER() OVER (w ORDER BY c) = 1 WINDOW w AS (PARTITION BY k)) u ON TRUE", want: RowsOnlyAdded, added: []string{"b"}},
		{name: "LEFT JOIN on the first two rows of each key", old: "SELECT a FROM t", new: "SELECT t.a, u.b FROM t LEFT JOIN (SELECT k, b FROM u QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY c) <= 2) u ON u.k = t.a", want: RowsOnlyAdded, added: []string{"b"}},
		{
			name: "LEFT JOIN on a subquery that now has one row for each key", old: "SELECT t.a, u.n FROM t LEFT JOIN (SELECT k, b AS n FROM u) u ON u.k = t.a",
			new: "SELECT t.a, u.n FROM t LEFT JOIN (SELECT k, MAX(b) AS n FROM u GROUP BY k) u ON u.k = t.a", want: RowsOnlyRemoved, changed: []string{"n"},
		},
		{name: "new HAVING under a window", old: "SELECT a, COUNT(*) OVER () AS n FROM t GROUP BY a", new: "SELECT a, COUNT(*) OVER () AS n FROM t GROUP BY a HAVING SUM(b) > 1", want: RowsOnlyRemoved, changed: []string{"n"}},
		{name: "filter on a unique join", old: "SELECT t.a FROM t", new: "SELECT t.a FROM t LEFT JOIN (SELECT k, COUNT(*) AS n FROM u GROUP BY k) u ON u.k = t.a WHERE u.n > 1", want: RowsOnlyRemoved},
		{name: "JOIN on a grouped key", old: "SELECT a FROM t", new: "SELECT t.a FROM t JOIN (SELECT k FROM u GROUP BY k) u ON u.k = t.a", want: RowsOnlyRemoved},
		{name: "JOIN on any key", old: "SELECT a FROM t", new: "SELECT t.a FROM t JOIN u ON u.k = t.a", want: eitherWay},
		{
			name: "key of a USING", old: "SELECT k, n FROM (SELECT k FROM t) LEFT JOIN (SELECT k, MAX(a) AS n FROM u GROUP BY k) USING (k)",
			new: "SELECT k, n FROM (SELECT k FROM t) LEFT JOIN (SELECT k, MAX(b) AS n FROM u GROUP BY k) USING (k)", changed: []string{"n"},
		},

		{name: "table with fewer rows", old: "SELECT id FROM stg.orders WHERE id > 1", new: "SELECT id FROM stg.orders WHERE id > 1", upstreams: fewer, want: RowsOnlyRemoved},
		{name: "table with fewer rows in a NOT IN", old: "SELECT a FROM t WHERE a NOT IN (SELECT id FROM stg.orders)", new: "SELECT a FROM t WHERE a NOT IN (SELECT id FROM stg.orders)", upstreams: fewer, want: eitherWay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := CompareQueries(tt.old, tt.new, "bigquery", KnownTables{}, tt.upstreams)
			direction := got.RowsOnly
			if got.RowsChanged && direction == "" {
				direction = eitherWay
			}
			require.Equal(t, tt.want, direction)
			require.Equal(t, tt.changed, got.Changed)
			require.Equal(t, tt.added, got.Added)
		})
	}

	// Functions that return several rows for one group.
	for _, n := range []string{"UNNEST(ARRAY[1, 2])", "GENERATE_SERIES(1, 3)", "my_rows(k)"} {
		got := CompareQueries("SELECT a FROM t", "SELECT t.a FROM t LEFT JOIN (SELECT k, "+n+" AS n FROM u GROUP BY k) u ON u.k = t.a", "postgres", KnownTables{}, nil)
		require.Equal(t, RowsOnlyAdded, got.RowsOnly, n)
	}
	got := CompareQueries("SELECT a FROM t", "SELECT t.a FROM t LEFT JOIN (SELECT k, (SELECT MAX(v) FROM UNNEST(ARRAY[1, 2]) AS w(v)) AS n FROM u GROUP BY k) u ON u.k = t.a", "postgres", KnownTables{}, nil)
	require.Equal(t, QueryEquivalent, got.Verdict)
}

func TestCompareQueriesFilters(t *testing.T) {
	t.Parallel()

	const same = RowDirection("same")
	tests := []struct {
		narrow, wide string
		want         RowDirection // from wide to narrow
	}{
		{narrow: "a > 2", wide: "a > 1", want: RowsOnlyRemoved},
		{narrow: "a > 10", wide: "a > 9.5", want: RowsOnlyRemoved},
		{narrow: "a > 1", wide: "a >= 1", want: RowsOnlyRemoved},
		{narrow: "a >= 1.0000000000000001", wide: "a > 1.0"}, // the same number to a column of floats
		{narrow: "a = 1.00000001", wide: "a > 1"},
		{narrow: "a >= 1.0000000000000001", wide: "a >= 1.0", want: RowsOnlyRemoved},
		{narrow: "a < -2", wide: "a <= -1", want: RowsOnlyRemoved},
		{narrow: "2 < a", wide: "a > 1", want: RowsOnlyRemoved},
		{narrow: "2 > a", wide: "a < 3", want: RowsOnlyRemoved},
		{narrow: "a = 1", wide: "NOT a = 1"},
		{narrow: "a = 1", wide: "a > 1 OR a < 1"},
		{narrow: "a > 2", wide: "a < 1"},
		{narrow: "a > 2", wide: "b > 1"},
		{narrow: "a > '10'", wide: "a > '9'"},
		{narrow: "a > '2024-02-01'", wide: "a > '2024-01-01'", want: RowsOnlyRemoved},
		{narrow: "a >= '2024-01-01 00:00:00'", wide: "a > '2024-01-01'"},
		{narrow: "a > '2024-01-01 10:00:00'", wide: "a > '2024-01-01T09:00:00'"},
		{narrow: "a > DATE '2024-02-01'", wide: "a > DATE '2024-01-01'", want: RowsOnlyRemoved},
		{narrow: "a = 5", wide: "a > 4", want: RowsOnlyRemoved},
		{narrow: "a = 5", wide: "a > 5"},
		{narrow: "a = 5", wide: "a >= 5", want: RowsOnlyRemoved},
		{narrow: "a BETWEEN 2 AND 5", wide: "a BETWEEN 1 AND 5", want: RowsOnlyRemoved},
		{narrow: "a BETWEEN 2 AND 6", wide: "a BETWEEN 1 AND 5"},
		{narrow: "NOT a BETWEEN 1 AND 6", wide: "NOT a BETWEEN 2 AND 5", want: RowsOnlyRemoved},

		{narrow: "a IN ('x', 'y')", wide: "a IN ('y', 'z', 'x')", want: RowsOnlyRemoved},
		{narrow: "a = 'x'", wide: "a IN ('y', 'x')", want: RowsOnlyRemoved},
		{narrow: "a IN ('x', 'y')", wide: "a IN ('y', 'z')"},
		{narrow: "a NOT IN ('x', 'y')", wide: "a NOT IN ('x')", want: RowsOnlyRemoved},
		{narrow: "a NOT IN ('x', 'y')", wide: "a <> 'y'", want: RowsOnlyRemoved},
		{narrow: "a NOT IN ('x', 'y')", wide: "a = 'z'"},
		{narrow: "a IN (SELECT c FROM u)", wide: "a IN (SELECT c FROM v)"},

		{narrow: "a = 1", wide: "a = 1 OR b = 1", want: RowsOnlyRemoved},
		{narrow: "a = 1 AND b = 1", wide: "a = 1 OR c = 1", want: RowsOnlyRemoved},
		{narrow: "a = 1 OR b = 1", wide: "c = 1 OR b > 0 OR a = 1", want: RowsOnlyRemoved},
		{narrow: "a = 1 OR b = 1", wide: "a = 1 OR c = 1"},
		{narrow: "NOT (a = 1 OR b = 1)", wide: "NOT (a = 1)", want: RowsOnlyRemoved},
		{narrow: "NOT (a = 1)", wide: "NOT (a = 1 AND b = 1)", want: RowsOnlyRemoved},
		{narrow: "NOT (a = 1 AND b = 1)", wide: "NOT (a = 1 AND b = 2)"},
		{narrow: "NOT (a > 1 AND b = 1)", wide: "NOT (a > 2 AND b = 1)", want: RowsOnlyRemoved},

		{narrow: "a > 1", wide: "a IS NOT NULL", want: RowsOnlyRemoved},
		{narrow: "NOT a > 1", wide: "a IS NOT NULL", want: RowsOnlyRemoved},
		{narrow: "a > 1", wide: "b IS NOT NULL"},
		{narrow: "a IS NOT NULL", wide: "NOT a > 1", want: RowsOnlyAdded},
		{narrow: "a IS NOT NULL", wide: "a IN (1, NULL)", want: RowsOnlyAdded},
		{narrow: "a IS NULL", wide: "a > 1"},

		{narrow: "a >= DATE_SUB(@d, INTERVAL 7 DAY)", wide: "a >= DATE_SUB(@d, INTERVAL 28 DAY)", want: RowsOnlyRemoved},
		{narrow: "a < DATE_ADD(@d, INTERVAL 7 DAY)", wide: "a <= DATE_ADD(@d, INTERVAL 28 DAY)", want: RowsOnlyRemoved},
		{narrow: "a > DATE_TRUNC(DATE_SUB(@d, INTERVAL 7 DAY), MONTH)", wide: "a > DATE_TRUNC(DATE_SUB(@d, INTERVAL 28 DAY), MONTH)", want: RowsOnlyRemoved},
		{narrow: "a >= DATE_TRUNC(DATE_SUB(@d, INTERVAL 7 DAY), MONTH)", wide: "a > DATE_TRUNC(DATE_SUB(@d, INTERVAL 28 DAY), MONTH)"},
		{narrow: "a >= DATE_SUB(@d, INTERVAL 7 DAY)", wide: "a >= DATE_SUB(@d, INTERVAL 8 MONTH)"},
		{narrow: "a >= DATE_SUB(@d, INTERVAL 7 DAY)", wide: "a >= DATE_SUB(@e, INTERVAL 28 DAY)"},
		{narrow: "a > @d - INTERVAL 7 DAY", wide: "a > @d - INTERVAL 28 DAY", want: RowsOnlyRemoved},
		{narrow: "a > @d - INTERVAL 7 DAY", wide: "a > @d - INTERVAL 28 HOUR"},
		{narrow: "a > @d - 1", wide: "a > @d - 2", want: RowsOnlyRemoved},
		{narrow: "a > @d + 2", wide: "a > @d + 1", want: RowsOnlyRemoved},
		{narrow: "a BETWEEN 1 AND 5", wide: "a <= 5 AND a >= 1", want: same},
		{narrow: "NOT (a = 1 OR b = 1)", wide: "a <> 1 AND b <> 1", want: same},
		{narrow: "a IN (1, 2)", wide: "a = 2 OR a = 1", want: same},
		{narrow: "a NOT IN (1, 2)", wide: "NOT (a = 2 OR a = 1)", want: same},
		{narrow: "a IN (1, 2)", wide: "a = 2 OR b = 1"},
	}
	for _, tt := range tests {
		t.Run(tt.narrow+" within "+tt.wide, func(t *testing.T) {
			t.Parallel()
			query := func(filter string) string { return "SELECT t.k FROM t WHERE " + filter }
			got := CompareQueries(query(tt.wide), query(tt.narrow), "bigquery", KnownTables{}, nil)
			if tt.want == same {
				require.Equal(t, QueryEquivalent, got.Verdict)
				return
			}
			require.Equal(t, tt.want, got.RowsOnly)
			if tt.want == RowsOnlyRemoved {
				require.Equal(t, RowsOnlyAdded, CompareQueries(query(tt.narrow), query(tt.wide), "bigquery", KnownTables{}, nil).RowsOnly)
			}
			join := func(filter string) string {
				return "SELECT t.k FROM t JOIN u ON t.k = u.k AND " + strings.ReplaceAll(filter, "a", "t.a")
			}
			if !strings.ContainsAny(tt.narrow+tt.wide, "bc@AND") {
				require.Equal(t, tt.want, CompareQueries(join(tt.wide), join(tt.narrow), "bigquery", KnownTables{}, nil).RowsOnly)
			}
		})
	}
}

func TestCompareQueriesExplainsRows(t *testing.T) {
	t.Parallel()

	taxChanged := map[string]*QueryComparison{
		"stg.orders": CompareQueries("SELECT id, amount * 0.2 AS tax FROM raw", "SELECT id, amount * 0.25 AS tax FROM raw", "duckdb", KnownTables{}, nil),
	}
	tests := []struct {
		name      string
		old, new  string
		upstreams map[string]*QueryComparison
		want      []RowChange
	}{
		{
			name: "leaves out differences that do not matter to the rows",
			old:  "SELECT x.a, x.b FROM t x WHERE x.a > 1 AND x.b > 1", new: "SELECT t.a, t.b + 1 AS b FROM t WHERE t.b > 1 AND t.a > 2",
			want: []RowChange{{Kind: "filter", Detail: "WHERE x.a > 2 was x.a > 1"}},
		},
		{
			name: "difference inside a CTE",
			old:  "WITH c AS (SELECT a FROM t) SELECT a FROM c", new: "WITH c AS (SELECT t.a FROM t LEFT JOIN u ON u.a = t.a) SELECT a FROM c LIMIT 5",
			want: []RowChange{{Kind: "join", In: "c", Detail: "new LEFT JOIN on u"}, {Kind: "limit", Detail: "LIMIT changed"}},
		},
		{
			name: "column that decides the rows",
			old:  "SELECT DISTINCT a + 1 AS a FROM t WHERE b > 1", new: "SELECT DISTINCT a + 2 AS a FROM t WHERE b > 1",
			want: []RowChange{{Kind: "value", Detail: "the rows depend on a, which is computed differently"}},
		},
		{
			name: "columns that INTERSECT compares",
			old:  "SELECT a FROM t INTERSECT SELECT a FROM u WHERE b > 1", new: "SELECT a FROM t INTERSECT SELECT a + 1 AS a FROM u WHERE b > 2",
			want: []RowChange{{Kind: "value", Detail: "the rows depend on a, which is computed differently"}, {Kind: "filter", Detail: "WHERE b > 2 was b > 1"}},
		},
		{
			name: "first UNION branch replaced",
			old:  "SELECT a FROM t UNION ALL SELECT b FROM u UNION ALL SELECT c FROM v", new: "SELECT b FROM u UNION ALL SELECT c FROM v",
			want: []RowChange{{Kind: "union", Detail: "removed UNION branch that read t"}},
		},
		{
			name: "new CTE in place of a table",
			old:  "SELECT a FROM t WHERE a > 1", new: "WITH n AS (SELECT a + 1 AS a, b * 2 AS b FROM t WHERE b > 1) SELECT a FROM n WHERE a > 1",
			want: []RowChange{{Kind: "filter", In: "n", Detail: "new WHERE b > 1"}, {Kind: "value", In: "n", Detail: "the rows depend on a, which is computed differently"}},
		},
		{
			name: "join on a new CTE",
			old:  "SELECT t.a FROM t", new: "WITH m AS (SELECT a FROM u JOIN v USING (a)), n AS (SELECT a FROM m) SELECT t.a FROM t JOIN n ON n.a = t.a",
			want: []RowChange{{Kind: "join", Detail: "new JOIN on the new CTE n, which reads u and v"}},
		},
		{
			name: "only the table it reads changed",
			old:  "SELECT id FROM stg.orders WHERE tax > 1", new: "SELECT id FROM stg.orders WHERE tax > 1", upstreams: taxChanged,
			want: []RowChange{{Kind: "source", Detail: "reads stg.orders, where these columns change: tax"}},
		},
		{
			name: "changed table that does not matter to the rows",
			old:  "SELECT id, tax FROM stg.orders", new: "SELECT id, tax FROM stg.orders WHERE id > 1", upstreams: taxChanged,
			want: []RowChange{{Kind: "filter", Detail: "new WHERE id > 1"}},
		},
		{
			name: "the query and the table it reads changed",
			old:  "SELECT id FROM stg.orders WHERE tax > 1", new: "SELECT id FROM stg.orders WHERE tax > 2", upstreams: taxChanged,
			want: []RowChange{{Kind: "filter", Detail: "WHERE tax > 2 was tax > 1"}, {Kind: "source", Detail: "reads stg.orders, where these columns change: tax"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := CompareQueries(tt.old, tt.new, "duckdb", KnownTables{}, tt.upstreams)
			require.True(t, got.RowsChanged)
			require.Equal(t, tt.want, got.RowChanges)
			require.True(t, got.RowsExplained)
		})
	}
}
