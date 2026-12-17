package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExpandColumnNames(t *testing.T) {
	t.Parallel()

	tables := []TableColumns{
		{Name: "raw.orders", Columns: []string{"order_id", "country", "amount"}},
		{Name: "raw.customers", Columns: []string{"customer_id", "city"}},
	}

	tests := []struct {
		name    string
		query   string
		dialect string
		tables  []TableColumns
		want    []string
		wantErr string
	}{
		{
			name:    "keeps the table's column order, not alphabetical",
			query:   "SELECT * FROM raw.orders",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"order_id", "country", "amount"},
		},
		{
			name:    "qualified stars and named columns",
			query:   "SELECT c.*, o.amount AS total FROM raw.orders o JOIN raw.customers c ON o.order_id = c.customer_id",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"customer_id", "city", "total"},
		},
		{
			name:    "star except",
			query:   "SELECT * EXCLUDE (country) FROM raw.orders",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"order_id", "amount"},
		},
		{
			name:    "table name casing differs from the schema",
			query:   "SELECT * FROM RAW.ORDERS",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"order_id", "country", "amount"},
		},
		{
			name:    "union takes the parenthesized first branch",
			query:   "(SELECT * FROM raw.orders) UNION ALL SELECT customer_id, city, 1 FROM raw.customers",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"order_id", "country", "amount"},
		},
		{
			name:    "union of stars takes the first branch",
			query:   "(SELECT * FROM raw.customers) UNION ALL SELECT * FROM raw.orders",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"customer_id", "city"},
		},
		{
			name:    "star over a union in a subquery",
			query:   "SELECT * FROM ((SELECT * FROM raw.customers) UNION ALL SELECT order_id, country FROM raw.orders) q",
			dialect: "duckdb",
			tables:  tables,
			want:    []string{"customer_id", "city"},
		},
		{
			name:    "star over an unknown table",
			query:   "SELECT * FROM raw.unknown",
			dialect: "duckdb",
			tables:  tables,
			wantErr: "could not be expanded",
		},
		{
			name:    "bigquery: a column without a table prefix from a table with unknown columns",
			query:   "SELECT o.*, city FROM raw.orders o JOIN raw.unknown u ON o.order_id = u.id",
			dialect: "bigquery",
			tables:  tables,
			want:    []string{"order_id", "country", "amount", "city"},
		},
		{
			name:    "bigquery: star over an unknown table",
			query:   "SELECT * FROM raw.orders o JOIN raw.unknown u ON o.order_id = u.id",
			dialect: "bigquery",
			tables:  tables,
			wantErr: "could not be expanded",
		},
		{
			name:    "bigquery: star over a struct built from table columns",
			query:   "WITH x AS (SELECT order_id, ARRAY_AGG(STRUCT(country AS c, amount AS a) ORDER BY amount DESC)[OFFSET(0)] AS s FROM raw.orders GROUP BY order_id) SELECT order_id, s.* FROM x",
			dialect: "bigquery",
			tables:  tables,
			want:    []string{"order_id", "c", "a"},
		},
		{
			name:    "not a query",
			query:   "DELETE FROM raw.orders",
			dialect: "duckdb",
			wantErr: "not a SELECT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ExpandColumnNames(tt.query, tt.dialect, tt.tables)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestExpandColumnNamesMixedDepth(t *testing.T) {
	t.Parallel()
	q := "SELECT a.*, b.* FROM `proj-x.ds1.t1` a JOIN ds2.t2 b ON a.id = b.id"
	got, err := ExpandColumnNames(q, "bigquery", []TableColumns{
		{Name: "proj-x.ds1.t1", Columns: []string{"id", "x"}},
		{Name: "ds2.t2", Columns: []string{"id", "y"}},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "x", "id", "y"}, got)
}

func TestExpandColumnNamesSameTableInTwoProjects(t *testing.T) {
	t.Parallel()
	tables := []TableColumns{
		{Name: "other_project.ds.t", Columns: []string{"a", "b"}},
		{Name: "ds.t", Columns: []string{"x", "y"}},
	}
	tests := []struct {
		query string
		want  []string
	}{
		{query: "SELECT a.* FROM other_project.ds.t a JOIN ds.t b ON a.a = b.x", want: []string{"a", "b"}},
		{query: "SELECT b.* FROM other_project.ds.t a JOIN ds.t b ON a.a = b.x", want: []string{"x", "y"}},
		{query: "SELECT * FROM ds.t", want: []string{"x", "y"}},
		{query: "WITH c AS (SELECT * FROM ds.t) SELECT * FROM c", want: []string{"x", "y"}},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			got, err := ExpandColumnNames(tt.query, "bigquery", tables)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// Where the platform folds case, a part quoted in another case keeps its quotes: it is a different table.
func TestQueryTablesKeepsMeaningfulQuotes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		dialect, query string
		want           []string
	}{
		{"snowflake", `SELECT * FROM raw."events"`, []string{`raw."events"`}},
		{"snowflake", `SELECT * FROM "RAW"."EVENTS"`, []string{"RAW.EVENTS"}},
		{"snowflake", `SELECT * FROM raw.events`, []string{"raw.events"}},
		{"snowflake", `SELECT * FROM raw."events" a, raw.events b`, []string{`raw."events"`, "raw.events"}},
		{"snowflake", `SELECT * FROM raw."ev""ents"`, []string{`raw."ev""ents"`}},
		{"bigquery", "SELECT * FROM `proj.ds.T`", []string{"proj.ds.T"}},
		{"duckdb", `SELECT * FROM "Main"."Users"`, []string{"Main.Users"}},
	}
	for _, tt := range tests {
		t.Run(tt.dialect+" "+tt.query, func(t *testing.T) {
			t.Parallel()
			got, err := QueryTables(tt.query, tt.dialect)
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}
