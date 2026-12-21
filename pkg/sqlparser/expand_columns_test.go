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
		{
			name:    "athena: a table's star leaves out the JOIN USING column",
			query:   "SELECT phone, b.*, f.* FROM raw.bus b FULL OUTER JOIN raw.flight f USING (phone)",
			dialect: "athena",
			tables:  []TableColumns{{Name: "raw.bus", Columns: []string{"phone", "x"}}, {Name: "raw.flight", Columns: []string{"phone", "y"}}},
			want:    []string{"phone", "x", "y"},
		},
		{
			name:    "trino: a table's star leaves out the JOIN USING column",
			query:   "SELECT b.* FROM raw.bus b JOIN raw.flight f USING (phone)",
			dialect: "trino",
			tables:  []TableColumns{{Name: "raw.bus", Columns: []string{"phone", "x"}}, {Name: "raw.flight", Columns: []string{"phone", "y"}}},
			want:    []string{"x"},
		},
		{
			name:    "trino: a table's star keeps the column with JOIN ON",
			query:   "SELECT b.* FROM raw.bus b JOIN raw.flight f ON b.phone = f.phone",
			dialect: "trino",
			tables:  []TableColumns{{Name: "raw.bus", Columns: []string{"phone", "x"}}, {Name: "raw.flight", Columns: []string{"phone", "y"}}},
			want:    []string{"phone", "x"},
		},
		{
			name:    "trino: an unqualified star lists the JOIN USING column once",
			query:   "SELECT * FROM raw.bus b JOIN raw.flight f USING (phone)",
			dialect: "trino",
			tables:  []TableColumns{{Name: "raw.bus", Columns: []string{"phone", "x"}}, {Name: "raw.flight", Columns: []string{"phone", "y"}}},
			want:    []string{"phone", "x", "y"},
		},
		{
			name:    "trino: a comma-joined table's star keeps a column the later USING join doesn't use",
			query:   "SELECT a.*, b.* FROM raw.a a, raw.b b JOIN raw.c c USING (k)",
			dialect: "trino",
			tables:  []TableColumns{{Name: "raw.a", Columns: []string{"k", "x"}}, {Name: "raw.b", Columns: []string{"k", "y"}}, {Name: "raw.c", Columns: []string{"k", "z"}}},
			want:    []string{"k", "x", "y"},
		},
		{
			name:    "trino: every table in a USING chain leaves the column out of its star",
			query:   "SELECT a.*, b.*, c.* FROM raw.a a JOIN raw.b b USING (k) JOIN raw.c c USING (k)",
			dialect: "trino",
			tables:  []TableColumns{{Name: "raw.a", Columns: []string{"k", "x"}}, {Name: "raw.b", Columns: []string{"k", "y"}}, {Name: "raw.c", Columns: []string{"k", "z"}}},
			want:    []string{"x", "y", "z"},
		},
		{
			name:    "postgres: a table's star keeps the JOIN USING column",
			query:   "SELECT b.* FROM raw.bus b JOIN raw.flight f USING (phone)",
			dialect: "postgres",
			tables:  []TableColumns{{Name: "raw.bus", Columns: []string{"phone", "x"}}, {Name: "raw.flight", Columns: []string{"phone", "y"}}},
			want:    []string{"phone", "x"},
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

func TestExpandColumnsTypes(t *testing.T) {
	t.Parallel()

	bq := []TableColumns{{Name: "raw.t", Columns: []string{"id", "x", "created_at"}, Types: []string{"INT64", "", "TIMESTAMP"}}}
	duck := []TableColumns{{Name: "raw.t", Columns: []string{"id", "x", "created_at"}, Types: []string{"BIGINT", "", "TIMESTAMP"}}}
	col := func(pairs ...string) []Column {
		out := make([]Column, 0, len(pairs)/2)
		for i := 0; i < len(pairs); i += 2 {
			out = append(out, Column{Name: pairs[i], Type: pairs[i+1]})
		}
		return out
	}

	tests := []struct {
		name    string
		query   string
		dialect string
		tables  []TableColumns
		want    []Column
	}{
		{
			name:    "bigquery: known types pass through, functions fix the type, unknown stays unknown",
			query:   "SELECT id, x, DATE(created_at) AS d, DATE(x) AS dx, CAST(x AS INT64) AS c, CONCAT(x, 'a') AS cc, x + 1 AS plus FROM raw.t",
			dialect: "bigquery",
			tables:  bq,
			want:    col("id", "INT64", "x", "", "d", "DATE", "dx", "DATE", "c", "INT64", "cc", "", "plus", ""),
		},
		{
			name:    "duckdb: an integer literal gets the smallest type that holds it, as DuckDB types it",
			query:   "SELECT 1 AS a, 2147483647 AS b, 3000000000 AS c, -3000000000 AS d",
			dialect: "duckdb",
			want:    col("a", "INT", "b", "INT", "c", "BIGINT", "d", "BIGINT"),
		},
		{
			name:    "bigquery: a star keeps the table's order and types",
			query:   "SELECT * FROM raw.t",
			dialect: "bigquery",
			tables:  bq,
			want:    col("id", "INT64", "x", "", "created_at", "TIMESTAMP"),
		},
		{
			name:    "bigquery: a struct built from known columns expands with its types",
			query:   "SELECT s.* FROM (SELECT STRUCT(id, created_at) AS s FROM raw.t)",
			dialect: "bigquery",
			tables:  bq,
			want:    col("id", "INT64", "created_at", "TIMESTAMP"),
		},
		{
			name:    "bigquery: a struct with an unknown field still expands (VARCHAR retry), every type unknown",
			query:   "SELECT s.* FROM (SELECT STRUCT(id, x) AS s FROM raw.t)",
			dialect: "bigquery",
			tables:  bq,
			want:    col("id", "", "x", ""),
		},
		{
			name:    "bigquery: a struct column with an unknown field is unknown",
			query:   "SELECT STRUCT(id, x) AS s FROM raw.t",
			dialect: "bigquery",
			tables:  bq,
			want:    col("s", ""),
		},
		{
			name:    "duckdb: casts and literals",
			query:   "SELECT id, x, CAST(created_at AS DATE) AS d, CAST(x AS INTEGER) AS c, 'a' AS lit FROM raw.t",
			dialect: "duckdb",
			tables:  duck,
			want:    col("id", "BIGINT", "x", "", "d", "DATE", "c", "INT", "lit", "TEXT"),
		},
		{
			name:    "bigquery: union branches that agree keep the type",
			query:   "SELECT id AS v FROM raw.t UNION ALL SELECT CAST(2 AS INT64) AS v",
			dialect: "bigquery",
			tables:  bq,
			want:    col("v", "INT64"),
		},
		{
			name:    "bigquery: union types are coerced by the annotator, as a query reading it sees them",
			query:   "SELECT CAST(1 AS INT64) AS v, 'a' AS s UNION ALL SELECT CAST(1.5 AS FLOAT64) AS v, NULL AS s",
			dialect: "bigquery",
			tables:  bq,
			want:    col("v", "FLOAT64", "s", "STRING"),
		},
		{
			name:    "bigquery: union with an unknown branch column stays unknown",
			query:   "SELECT x AS v FROM raw.t UNION ALL SELECT CAST(1 AS INT64) AS v",
			dialect: "bigquery",
			tables:  bq,
			want:    col("v", ""),
		},
		{
			name:    "bigquery: a field named like unknown is not an unknown type",
			query:   "SELECT STRUCT(id AS unknown_count) AS s FROM raw.t",
			dialect: "bigquery",
			tables:  bq,
			want:    col("s", "STRUCT<unknown_count INT64>"),
		},
		{
			name:    "bigquery: the VARCHAR retry keeps known struct types, so both stars expand",
			query:   "SELECT q.s.*, q.u.* FROM (SELECT s, STRUCT(id, x) AS u FROM raw.t) AS q",
			dialect: "bigquery",
			tables: []TableColumns{{
				Name: "raw.t", Columns: []string{"s", "id", "x"},
				Types: []string{"STRUCT<a INT64, b STRING>", "INT64", ""},
			}},
			want: col("a", "", "b", "", "id", "", "x", ""),
		},
		{
			name:    "no types given: names only",
			query:   "SELECT * FROM raw.t",
			dialect: "duckdb",
			tables:  []TableColumns{{Name: "raw.t", Columns: []string{"id", "x"}}},
			want:    col("id", "", "x", ""),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ExpandColumns(tt.query, tt.dialect, tt.tables)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
