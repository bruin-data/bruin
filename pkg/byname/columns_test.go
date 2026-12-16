package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueryColumns(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		query    string
		dialect  string
		want     []string
		wantErr  string
		wantStar bool
	}{
		{name: "columns and aliases", query: "SELECT order_id, amount * 2 AS amount2, o.country FROM raw.orders o", dialect: "duckdb", want: []string{"order_id", "amount2", "country"}},
		{name: "bigquery backticks", query: "SELECT `id`, x AS `y` FROM `proj.ds.t`", dialect: "bigquery", want: []string{"id", "y"}},
		{name: "trailing semicolon", query: "SELECT 1 AS one;", dialect: "duckdb", want: []string{"one"}},
		{name: "CTE", query: "WITH a AS (SELECT * FROM t) SELECT id, city FROM a", dialect: "duckdb", want: []string{"id", "city"}},
		{name: "union takes the first branch's names", query: "SELECT a AS id FROM t UNION ALL SELECT b FROM u", dialect: "duckdb", want: []string{"id"}},
		{name: "except without BY NAME takes the first branch's names", query: "SELECT a FROM t EXCEPT SELECT b FROM u", dialect: "duckdb", want: []string{"a"}},
		{name: "struct field", query: "SELECT s.f, t.a.b FROM t", dialect: "bigquery", want: []string{"f", "b"}},
		{name: "union by name", query: "SELECT a FROM t UNION ALL BY NAME SELECT b, a FROM u", dialect: "duckdb", wantErr: "BY NAME"},
		{name: "union by name on the left of a union", query: "(SELECT a FROM t UNION BY NAME SELECT b FROM u) UNION ALL SELECT a, b FROM v", dialect: "duckdb", wantErr: "BY NAME"},
		{name: "bigquery corresponding", query: "SELECT a FROM t UNION ALL CORRESPONDING SELECT a, b FROM u", dialect: "bigquery", wantErr: "CORRESPONDING"},
		{name: "snowflake union by name", query: "SELECT a FROM t UNION ALL BY NAME SELECT b, a FROM u", dialect: "snowflake", wantErr: "BY NAME"},
		{name: "bigquery select as struct", query: "SELECT AS STRUCT a, b FROM t", dialect: "bigquery", wantErr: "SELECT AS STRUCT"},
		{name: "same name twice", query: "SELECT t.a, u.a FROM t JOIN u USING (id)", dialect: "duckdb", wantErr: `"a" appears twice`},
		{name: "same alias twice in another case", query: "SELECT a AS x, b AS X FROM t", dialect: "duckdb", wantErr: "appears twice"},
		{name: "union by name in parentheses", query: "(SELECT a FROM t UNION BY NAME SELECT b FROM u)", dialect: "duckdb", wantErr: "BY NAME"},
		{name: "union by name in double parentheses", query: "((SELECT a FROM t UNION ALL BY NAME SELECT b FROM u))", dialect: "duckdb", wantErr: "BY NAME"},
		{name: "by name only on the right of a union", query: "SELECT a FROM t UNION ALL (SELECT a FROM t UNION ALL BY NAME SELECT a FROM u)", dialect: "duckdb", want: []string{"a"}},
		{name: "by name inside a CTE", query: "WITH c AS (SELECT a FROM t UNION ALL BY NAME SELECT b FROM t) SELECT a, b FROM c", dialect: "duckdb", want: []string{"a", "b"}},
		{name: "select as struct in parentheses", query: "(SELECT AS STRUCT a, b FROM t)", dialect: "bigquery", wantErr: "SELECT AS STRUCT"},
		{name: "aliased COLUMNS expands", query: `SELECT COLUMNS(*) AS "p_\0" FROM t`, dialect: "duckdb", wantErr: "COLUMNS(...)"},
		{name: "aliased COLUMNS with a pattern", query: "SELECT COLUMNS('a|b') AS x FROM t", dialect: "duckdb", wantErr: "COLUMNS(...)"},
		{name: "COLUMNS without an alias", query: "SELECT COLUMNS('a') FROM t", dialect: "duckdb", wantErr: "COLUMNS(...)"},
		{name: "aliased UNPACK", query: "SELECT UNPACK(s) AS x FROM t", dialect: "duckdb", wantErr: "UNPACK(...)"},
		{name: "aliased struct star", query: "SELECT s.* AS x FROM t", dialect: "duckdb", wantErr: "a * with an alias"},
		{name: "aliased star", query: "SELECT * AS x FROM t", dialect: "duckdb", wantErr: "a * with an alias"},
		{name: "aliased table star", query: "SELECT t.* AS x FROM t", dialect: "duckdb", wantErr: "a * with an alias"},
		{name: "scalar subquery with a star inside, aliased", query: "SELECT (SELECT * FROM (SELECT 1 AS a) q) AS x", dialect: "duckdb", want: []string{"x"}},
		{name: "scalar subquery with a star inside, no alias", query: "SELECT (SELECT * FROM (SELECT 1 AS a) q)", dialect: "duckdb", wantErr: "without a name"},
		{name: "unnamed column next to a star", query: "SELECT *, count(*) FROM t", dialect: "duckdb", wantErr: "without a name"},
		{name: "star", query: "SELECT * FROM t", dialect: "duckdb", wantErr: "a * in the final SELECT", wantStar: true},
		{name: "table star next to columns", query: "SELECT t.*, u.x FROM t JOIN u USING (id)", dialect: "bigquery", wantErr: "a * in the final SELECT", wantStar: true},
		{name: "count(*) without a name", query: "SELECT id, count(*) FROM t GROUP BY 1", dialect: "duckdb", wantErr: "without a name"},
		{name: "literal without a name", query: "SELECT 1 FROM t", dialect: "bigquery", wantErr: "without a name"},
		{name: "cast without a name", query: "SELECT CAST(y AS INT) FROM t", dialect: "duckdb", wantErr: "without a name"},
		{name: "two statements", query: "SELECT 1 AS a; SELECT 2 AS b", dialect: "duckdb", wantErr: "more than one statement"},
		{name: "not a select", query: "INSERT INTO a SELECT 1", dialect: "duckdb", wantErr: "not a SELECT"},
		{name: "parse error", query: "SELECT FROM WHERE (", dialect: "duckdb", wantErr: "parse error"},
		{name: "unknown dialect", query: "SELECT 1 AS a", dialect: "nope", wantErr: "unknown dialect"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := QueryColumns(tt.query, tt.dialect)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
				return
			}
			var nn *NoNamesError
			require.ErrorAs(t, err, &nn)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Equal(t, tt.wantStar, nn.Star)
			assert.Nil(t, got)
		})
	}
}

func TestQueryColumnsStarSources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		query   string
		dialect string
		wantErr string
	}{
		{name: "named subquery", query: "SELECT * FROM (SELECT id, city FROM t) q"},
		{name: "column list names an unnamed column", query: "SELECT * FROM (SELECT count(*) FROM t) q(n)"},
		{name: "cte column list", query: "WITH c(n) AS (SELECT count(*) FROM t) SELECT * FROM c"},
		{name: "unnamed subquery the star doesn't read", query: "SELECT o.* FROM t o JOIN (SELECT max(id) FROM t) q ON true"},
		{name: "unnamed column in an IN subquery", query: "SELECT * FROM t WHERE id IN (SELECT max(id) FROM t)"},
		{name: "cte chain, named", query: "WITH a AS (SELECT count(*) AS n FROM t), b AS (SELECT * FROM a) SELECT * FROM b"},
		{name: "inner union, first branch named", query: "SELECT * FROM (SELECT id FROM t UNION ALL SELECT 1 + 1) q"},
		{name: "inner union of stars", query: "SELECT * FROM (SELECT * FROM t UNION ALL SELECT * FROM u) q"},
		{name: "values with column names", query: "SELECT * FROM (VALUES (1, 2)) v(a, b)"},
		{name: "unnest of named structs", query: "SELECT * FROM UNNEST([STRUCT('a' AS x, 1 AS y), STRUCT('b', 2)])", dialect: "bigquery"},
		{name: "unnest of a typed struct array", query: "SELECT * FROM UNNEST(ARRAY<STRUCT<x STRING, y INT64>>[('a', 1)])", dialect: "bigquery"},
		{name: "qualified star over unnest with offset", query: "SELECT r.* FROM t, UNNEST(t.arr) AS r WITH OFFSET idx", dialect: "bigquery"},
		{name: "unnamed column in a subquery", query: "SELECT * FROM (SELECT 1 + 1) q", wantErr: `a * reads "q": an expression without a name`},
		{name: "count(*) in a cte", query: "WITH c AS (SELECT count(*) FROM t) SELECT * FROM c", wantErr: `a * reads "c": an expression without a name`},
		{name: "cast in a subquery", query: "SELECT * FROM (SELECT CAST(id AS INT) FROM t) q", wantErr: "without a name"},
		{name: "scalar subquery in a subquery", query: "SELECT * FROM (SELECT (SELECT 1) FROM t) q", wantErr: "without a name"},
		{name: "window function in a subquery", query: "SELECT * FROM (SELECT row_number() OVER () FROM t) q", wantErr: "without a name"},
		{name: "two levels down", query: "SELECT * FROM (SELECT * FROM (SELECT id + 1 FROM t) i) q", wantErr: `a * reads "i"`},
		{name: "cte chain, unnamed", query: "WITH a AS (SELECT count(*) FROM t), b AS (SELECT * FROM a) SELECT * FROM b", wantErr: `a * reads "a"`},
		{name: "nested cte inside a subquery", query: "SELECT * FROM (WITH w AS (SELECT count(*) FROM t) SELECT * FROM w) q", wantErr: `a * reads "w"`},
		{name: "qualified star reads the unnamed subquery", query: "SELECT q.* FROM t JOIN (SELECT max(id) FROM t) q ON true", wantErr: `a * reads "q"`},
		{name: "inner union, first branch unnamed", query: "SELECT * FROM (SELECT 1 + 1 UNION ALL SELECT id FROM t) q", wantErr: "without a name"},
		{name: "outer union over unnamed subqueries", query: "SELECT * FROM (SELECT id + 1 FROM t) q UNION ALL SELECT * FROM (SELECT id + 1 FROM t) r", wantErr: `a * reads "q"`},
		{name: "parenthesized outer union", query: "(SELECT * FROM (SELECT id + 1 FROM t) q) UNION ALL SELECT 1", wantErr: `a * reads "q"`},
		{name: "same name twice in a subquery", query: "SELECT * FROM (SELECT id, id FROM t) q", wantErr: `a * reads "q": the column name "id" appears twice`},
		{name: "by name in a cte", query: "WITH c AS (SELECT * FROM t UNION BY NAME SELECT x FROM u) SELECT * FROM c", wantErr: "BY NAME"},
		{name: "a column list doesn't name a by name union", query: "SELECT * FROM (SELECT * FROM t UNION BY NAME SELECT x FROM u) q(k1, k2)", wantErr: "BY NAME"},
		{name: "column list shorter than the unnamed columns", query: "SELECT * FROM (SELECT id + 1, count(*) FROM t) q(n)", wantErr: "without a name"},
		{name: "values without column names", query: "SELECT * FROM (VALUES (1, 2)) v", wantErr: `VALUES "v" without column names`},
		{name: "lateral without a name", query: "SELECT * FROM t, LATERAL (SELECT t.id + 1) l", wantErr: `a * reads "l"`},
		{name: "star inside a lateral", query: "SELECT l.* FROM t CROSS JOIN LATERAL (SELECT t.*) l"},
		{name: "star inside a lateral over a named subquery", query: "SELECT l.* FROM t, LATERAL (SELECT * FROM (SELECT t.id + 1 AS n) z) l"},
		{name: "star inside a lateral over an unnamed subquery", query: "SELECT l.* FROM t, LATERAL (SELECT * FROM (SELECT t.id + 1) z) l", wantErr: `a * reads "z"`},
		{name: "outer source's star inside a lateral, unnamed", query: "SELECT l.* FROM (SELECT 1 + 1) t CROSS JOIN LATERAL (SELECT t.*) l", wantErr: `a * reads "t": an expression without a name`},
		{name: "outer source's star inside a lateral, named", query: "SELECT l.* FROM (SELECT 1 + 1 AS two) t CROSS JOIN LATERAL (SELECT t.*) l"},
		{name: "outer source's star with a column list", query: "SELECT l.* FROM (SELECT count(*) FROM t) q(n) CROSS JOIN LATERAL (SELECT q.*) l"},
		{name: "outer source's star two scopes up, unnamed", query: "SELECT l.* FROM (SELECT id, id + 1 FROM t) o, LATERAL (SELECT * FROM (SELECT o.*) z) l", wantErr: `a * reads "o"`},
		{name: "struct column star is not a source", query: "SELECT s.* FROM (SELECT {'a': 1} AS s)"},
		{name: "struct star named like an outer source", query: "SELECT l.* FROM (SELECT l.* FROM (SELECT {'a': 1} AS l) q) l"},
		{name: "lateral reading its own alias does not loop", query: "SELECT l.* FROM t CROSS JOIN LATERAL (SELECT l.*) l"},
		{name: "lateral reading its own alias two scopes down does not loop", query: "SELECT l.* FROM t, LATERAL (SELECT * FROM (SELECT l.*) z) l"},
		{name: "the same cte read twice", query: "WITH c AS (SELECT 1 AS a) SELECT x.*, y.* FROM c x, c y"},
		{name: "the same unnamed cte read twice fails", query: "WITH c AS (SELECT 1 + 1) SELECT x.*, y.* FROM c x, c y", wantErr: `a * reads "x"`},
		{name: "unnest struct with an unnamed field", query: "SELECT * FROM UNNEST([STRUCT(1 + 1, 'b' AS y)])", dialect: "bigquery", wantErr: "unnamed field"},
		{name: "star over unnest with offset", query: "SELECT * FROM UNNEST([STRUCT('a' AS x)]) WITH OFFSET AS o", dialect: "bigquery", wantErr: "WITH OFFSET"},
		{name: "bigquery subquery without a name", query: "SELECT * FROM (SELECT 1) q", dialect: "bigquery", wantErr: `a * reads "q"`},
		{name: "snowflake derived table without a name", query: "SELECT * FROM (SELECT COUNT(*) FROM t) q", dialect: "snowflake", wantErr: `a * reads "q"`},
		{name: "snowflake nested quoted names differing in case are two columns", query: `SELECT * FROM (SELECT 1 AS "id", 2 AS "ID") q`, dialect: "snowflake"},
		{name: "snowflake nested unquoted names differing in case are one", query: `SELECT * FROM (SELECT 1 AS id, 2 AS ID) q`, dialect: "snowflake", wantErr: "appears twice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dialect := tt.dialect
			if dialect == "" {
				dialect = "duckdb"
			}
			got, err := QueryColumns(tt.query, dialect)
			var nn *NoNamesError
			require.ErrorAs(t, err, &nn)
			assert.Nil(t, got)
			if tt.wantErr == "" {
				assert.True(t, nn.Star, err.Error())
				return
			}
			assert.False(t, nn.Star)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestNameProblem(t *testing.T) {
	t.Parallel()
	tests := []struct {
		query string
		want  string
	}{
		{"SELECT id, city FROM t", ""},
		{"SELECT id, count(*) FROM t GROUP BY id", "an expression without a name (add AS <name>)"},
		{"SELECT a.id, b.id FROM a JOIN b USING (x)", `the column name "id" appears twice`},
		{"SELECT * FROM t", ""},
		{"SELECT *, count(*) AS n FROM t", ""},
		{"SELECT 1 AS a; SELECT 2 AS b", ""},
		{"INSERT INTO x SELECT 1", ""},
		{"SELEC id", ""},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			err := NameProblem(tt.query, "duckdb")
			if tt.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.want)
		})
	}
}
