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
