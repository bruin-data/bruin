//nolint:paralleltest // all cases intentionally share TestMain's parser.
package sqlparser

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func uc(column, table string) []UpstreamColumn {
	return []UpstreamColumn{{Column: column, Table: table}}
}

func TestSQLParserColumnLineageContractCTEAndUnionAcrossDialects(t *testing.T) {
	query := "WITH x AS (SELECT a + b AS subtotal FROM left_rows) SELECT subtotal AS result FROM x UNION ALL SELECT c AS other FROM right_rows"
	schema := Schema{"left_rows": {"a": "bigint", "b": "bigint"}, "right_rows": {"c": "bigint"}}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			want := []ColumnLineage{{"result", []UpstreamColumn{{"a", "left_rows"}, {"b", "left_rows"}, {"c", "right_rows"}}, "BIGINT"}}
			if uppercasesIdentifiers(dialect) {
				want = []ColumnLineage{{"RESULT", []UpstreamColumn{{"A", "LEFT_ROWS"}, {"B", "LEFT_ROWS"}, {"C", "RIGHT_ROWS"}}, "BIGINT"}}
			}
			got, err := sharedSQLParser.ColumnLineage(query, dialect, schema)
			require.NoError(t, err)
			require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, got)
		})
	}
}

func TestSQLParserColumnLineageContractAllDialects(t *testing.T) {
	query := `SELECT CAST(o.amount AS DECIMAL(12,2)) AS gross, CAST(c.name AS VARCHAR(40)) AS customer FROM sales.orders o JOIN crm.customers c ON o.customer_id=c.id WHERE o.active`
	schema := Schema{
		"sales.orders":  {"amount": "double", "customer_id": "int", "active": "bool"},
		"crm.customers": {"id": "int", "name": "string"},
	}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(query, dialect, schema)
			require.NoError(t, err)
			upper := uppercasesIdentifiers(dialect)
			customerType := "VARCHAR(40)"
			if dialect == "databricks" || dialect == "duckdb" || dialect == "spark" {
				customerType = "TEXT"
			}
			want := []ColumnLineage{
				{Name: "customer", Upstream: uc("name", "crm.customers"), Type: customerType},
				{Name: "gross", Upstream: uc("amount", "sales.orders"), Type: "DECIMAL(12, 2)"},
			}
			if upper {
				want = []ColumnLineage{
					{Name: "CUSTOMER", Upstream: uc("NAME", "CRM.CUSTOMERS"), Type: "VARCHAR(40)"},
					{Name: "GROSS", Upstream: uc("AMOUNT", "SALES.ORDERS"), Type: "DECIMAL(12, 2)"},
				}
			}
			wantNonSelected := []ColumnLineage{{"active", uc("active", "sales.orders"), ""}, {"customer_id", uc("customer_id", "sales.orders"), ""}, {"id", uc("id", "crm.customers"), ""}}
			if upper {
				wantNonSelected = []ColumnLineage{{"ACTIVE", uc("ACTIVE", "SALES.ORDERS"), ""}, {"CUSTOMER_ID", uc("CUSTOMER_ID", "SALES.ORDERS"), ""}, {"ID", uc("ID", "CRM.CUSTOMERS"), ""}}
			}
			require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: wantNonSelected, Errors: []string{}}, got)
		})
	}
}

func TestSQLParserColumnLineageContractPlatformFeatures(t *testing.T) {
	tests := []struct {
		name, dialect, query string
		schema               Schema
		want                 []ColumnLineage
		wantErrors           []string
	}{
		{"bigquery arrays structs unnest qualify", "bigquery", `SELECT u.id, item.sku, ARRAY_LENGTH(u.tags) n FROM app.users u, UNNEST(u.items) item QUALIFY ROW_NUMBER() OVER(PARTITION BY u.id)=1`, Schema{"app.users": {"id": "INT64", "tags": "ARRAY<STRING>", "items": "ARRAY<STRUCT<sku STRING, qty INT64>>"}}, []ColumnLineage{{"id", uc("id", "app.users"), "BIGINT"}, {"n", uc("tags", "app.users"), "BIGINT"}, {"sku", uc("items", "app.users"), "TEXT"}}, nil},
		{"snowflake variant flatten qualify", "snowflake", `SELECT e.id, f.value:name::STRING AS name FROM events e, LATERAL FLATTEN(input => e.payload:items) f QUALIFY ROW_NUMBER() OVER(PARTITION BY e.id ORDER BY f.index)=1`, Schema{"events": {"id": "NUMBER", "payload": "VARIANT"}}, []ColumnLineage{{"ID", uc("ID", "EVENTS"), "DECIMAL(38, 0)"}, {"NAME", uc("PAYLOAD", "EVENTS"), "TEXT"}}, nil},
		{"postgres json lateral distinct on", "postgres", `SELECT DISTINCT ON (u.id) u.id, j.value->>'name' AS name FROM app.users u CROSS JOIN LATERAL jsonb_array_elements(u.payload->'items') j(value) ORDER BY u.id`, Schema{"app.users": {"id": "integer", "payload": "jsonb"}}, []ColumnLineage{{"id", uc("id", "app.users"), "INT"}, {"name", uc("payload", "app.users"), "UNKNOWN"}}, nil},
		{"duckdb struct list star exclude", "duckdb", `SELECT * EXCLUDE(secret), profile.name AS profile_name, list_transform(scores, x -> x + 1) AS bumped FROM users`, Schema{"users": {"id": "INTEGER", "secret": "VARCHAR", "profile": "STRUCT(name VARCHAR, age INTEGER)", "scores": "INTEGER[]"}}, []ColumnLineage{{"bumped", uc("scores", "users"), "UNKNOWN"}, {"id", uc("id", "users"), "INT"}, {"profile", uc("profile", "users"), "STRUCT<name TEXT, age INT>"}, {"profile_name", uc("profile", "users"), "TEXT"}, {"scores", uc("scores", "users"), "ARRAY<INT>"}}, nil},
		{"spark explode lambda", "spark", `SELECT id, x, transform(nums, n -> n + 1) AS bumped FROM src LATERAL VIEW explode(items) e AS x`, Schema{"src": {"id": "bigint", "items": "array<string>", "nums": "array<int>"}}, []ColumnLineage{{"bumped", uc("nums", "src"), "UNKNOWN"}, {"id", uc("id", "src"), "BIGINT"}, {"x", uc("items", "src"), "ARRAY<TEXT>"}}, nil},
		{"databricks explode lambda", "databricks", `SELECT id, x, transform(nums, n -> n + 1) AS bumped FROM src LATERAL VIEW explode(items) e AS x`, Schema{"src": {"id": "bigint", "items": "array<string>", "nums": "array<int>"}}, []ColumnLineage{{"bumped", uc("nums", "src"), "UNKNOWN"}, {"id", uc("id", "src"), "BIGINT"}, {"x", uc("items", "src"), "ARRAY<TEXT>"}}, nil},
		// The engine currently cannot resolve the ARRAY JOIN alias; freeze the omission rather than
		// claiming support.
		// Known bug: the ARRAY JOIN alias x is attributed to a src.x column rather than to src.items.
		{"clickhouse array join sumIf", "clickhouse", `SELECT id, x, sumIf(amount, active) AS total FROM src ARRAY JOIN items AS x GROUP BY id, x`, Schema{"src": {"id": "UInt64", "items": "Array(String)", "amount": "Float64", "active": "Bool"}}, []ColumnLineage{{"id", uc("id", "src"), "UBIGINT"}, {"total", []UpstreamColumn{{"active", "src"}, {"amount", "src"}}, "UNKNOWN"}, {"x", uc("x", "src"), "UNKNOWN"}}, []string{"Unknown column (inferred lineage is unverified): Column 'x' could not be resolved. Line: 1, Col: 12"}},
		{"oracle hierarchy level", "oracle", `SELECT id, parent_id, LEVEL AS depth FROM nodes START WITH parent_id IS NULL CONNECT BY PRIOR id = parent_id`, Schema{"nodes": {"id": "NUMBER", "parent_id": "NUMBER"}}, []ColumnLineage{{"DEPTH", []UpstreamColumn{}, "UNKNOWN"}, {"ID", uc("ID", "NODES"), "DECIMAL"}, {"PARENT_ID", uc("PARENT_ID", "NODES"), "DECIMAL"}}, nil},
		{"mysql json", "mysql", `SELECT id, JSON_UNQUOTE(JSON_EXTRACT(payload, '$.name')) AS name FROM users`, Schema{"users": {"id": "int", "payload": "json"}}, []ColumnLineage{{"id", uc("id", "users"), "INT"}, {"name", uc("payload", "users"), "UNKNOWN"}}, nil},
		{"doris arrays bitmap", "doris", `SELECT id, ARRAY_SIZE(tags) AS n, BITMAP_COUNT(users) AS users FROM metrics`, Schema{"metrics": {"id": "BIGINT", "tags": "ARRAY<STRING>", "users": "BITMAP"}}, []ColumnLineage{{"id", uc("id", "metrics"), "BIGINT"}, {"n", uc("tags", "metrics"), "BIGINT"}, {"users", uc("users", "metrics"), "UNKNOWN"}}, nil},
		{"starrocks arrays bitmap", "starrocks", `SELECT id, ARRAY_LENGTH(tags) AS n, BITMAP_COUNT(users) AS users FROM metrics`, Schema{"metrics": {"id": "BIGINT", "tags": "ARRAY<STRING>", "users": "BITMAP"}}, []ColumnLineage{{"id", uc("id", "metrics"), "BIGINT"}, {"n", uc("tags", "metrics"), "BIGINT"}, {"users", uc("users", "metrics"), "UNKNOWN"}}, nil},
		{"trino unnest ordinality", "trino", `SELECT e.id, u.item, u.n FROM events e CROSS JOIN UNNEST(e.items) WITH ORDINALITY AS u(item,n)`, Schema{"events": {"id": "bigint", "items": "array(varchar)"}}, []ColumnLineage{{"id", uc("id", "events"), "BIGINT"}, {"item", uc("items", "events"), "VARCHAR"}, {"n", uc("items", "events"), "BIGINT"}}, nil},
		{"athena row cast", "athena", `SELECT id, CAST(ROW(id, name) AS ROW(k BIGINT, label VARCHAR)) AS record FROM users`, Schema{"users": {"id": "bigint", "name": "varchar"}}, []ColumnLineage{{"id", uc("id", "users"), "BIGINT"}, {"record", []UpstreamColumn{{"id", "users"}, {"name", "users"}}, "STRUCT<k BIGINT, label VARCHAR>"}}, nil},
		// The correlated aggregate loses the payment amount dependency today.
		{"tsql cross apply", "tsql", `SELECT o.id, x.total FROM orders o CROSS APPLY (SELECT SUM(amount) AS total FROM payments p WHERE p.order_id=o.id) x`, Schema{"orders": {"id": "int"}, "payments": {"order_id": "int", "amount": "decimal(10,2)"}}, []ColumnLineage{{"id", uc("id", "orders"), "INT"}, {"total", uc("amount", "payments"), "UNKNOWN"}}, nil},
		{"fabric pivot", "fabric", `SELECT customer, [Q1] FROM sales PIVOT(SUM(amount) FOR quarter IN ([Q1], [Q2])) p`, Schema{"sales": {"customer": "int", "quarter": "varchar", "amount": "int"}}, []ColumnLineage{{"Q1", uc("amount", "sales"), "BIGINT"}, {"customer", uc("customer", "sales"), "INT"}}, []string{"Ambiguous column (inferred lineage is unverified): Ambiguous column 'Q1' (Line: 1, Col: 71)"}},
		{"redshift json path", "redshift", `SELECT id, JSON_EXTRACT_PATH_TEXT(payload, 'name') AS name FROM events`, Schema{"events": {"id": "bigint", "payload": "varchar"}}, []ColumnLineage{{"id", uc("id", "events"), "BIGINT"}, {"name", uc("payload", "events"), "UNKNOWN"}}, nil},
		{"clickhouse aggregate combinators", "clickhouse", `SELECT sumIf(amount, active) AS total, uniqExact(user_id) AS users FROM events`, Schema{"events": {"amount": "Float64", "active": "Bool", "user_id": "UInt64"}}, []ColumnLineage{{"total", []UpstreamColumn{{"active", "events"}, {"amount", "events"}}, "UNKNOWN"}, {"users", uc("user_id", "events"), "UNKNOWN"}}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tt.query, tt.dialect, tt.schema)
			require.NoError(t, err)
			wantNonSelected := []ColumnLineage{}
			switch tt.name {
			case "bigquery arrays structs unnest qualify":
				wantNonSelected = []ColumnLineage{{"items", uc("items", "app.users"), ""}}
			case "snowflake variant flatten qualify":
				wantNonSelected = []ColumnLineage{{"PAYLOAD", uc("PAYLOAD", "EVENTS"), ""}}
			case "postgres json lateral distinct on":
				wantNonSelected = []ColumnLineage{{"payload", uc("payload", "app.users"), ""}}
			case "trino unnest ordinality":
				wantNonSelected = []ColumnLineage{{"items", uc("items", "events"), ""}}
			case "clickhouse array join sumIf":
				wantNonSelected = []ColumnLineage{{"id", uc("id", "src"), ""}, {"items", uc("items", "src"), ""}}
			case "tsql cross apply":
				wantNonSelected = []ColumnLineage{{"id", uc("id", "orders"), ""}, {"order_id", uc("order_id", "payments"), ""}}
			}
			if tt.wantErrors == nil {
				tt.wantErrors = []string{}
			}
			require.Equal(t, &Lineage{Columns: tt.want, NonSelectedColumns: wantNonSelected, Errors: tt.wantErrors}, got)
		})
	}
}

// A function's output referenced by its alias, or a projection alias over a table function whose
// columns are unknown, does not make the whole query unresolvable.
func TestSQLParserColumnLineageContractTableFunctions(t *testing.T) {
	tests := []struct {
		name, dialect, query string
		schema               Schema
		want                 *Lineage
	}{
		{
			"unnest alias as a column", "postgres", `SELECT x.id, elem FROM x CROSS JOIN LATERAL UNNEST(x.a) AS elem`,
			Schema{"x": {"id": "int", "a": "int[]"}},
			&Lineage{
				Columns:            []ColumnLineage{{"elem", []UpstreamColumn{}, "UNKNOWN"}, {"id", uc("id", "x"), "INT"}},
				NonSelectedColumns: []ColumnLineage{{"a", uc("a", "x"), ""}},
			},
		},
		{
			"lateral function alias in where", "postgres", `SELECT m.name FROM manufacturers AS m LEFT JOIN LATERAL GET_PRODUCT_NAMES(m.id) pname ON TRUE WHERE pname IS NULL`,
			Schema{"manufacturers": {"id": "int", "name": "text"}},
			&Lineage{
				Columns:            []ColumnLineage{{"name", uc("name", "manufacturers"), "TEXT"}},
				NonSelectedColumns: []ColumnLineage{{"id", uc("id", "manufacturers"), ""}},
			},
		},
		{
			"group by alias over read_parquet", "duckdb", `SELECT date_trunc('day', ts) AS day, count(*) AS n FROM read_parquet('s3://b/x.parquet') GROUP BY day`,
			Schema{"t": {"a": "int"}},
			&Lineage{
				Columns:            []ColumnLineage{{"day", uc("ts", ""), "UNKNOWN"}, {"n", []UpstreamColumn{}, "BIGINT"}},
				NonSelectedColumns: []ColumnLineage{{"ts", uc("ts", ""), ""}},
			},
		},
		{
			"group by alias over external query", "bigquery", `SELECT t.id, DATE(e.ts) AS day FROM t JOIN EXTERNAL_QUERY('conn', 'select 1') e ON e.id = t.id GROUP BY t.id, day`,
			Schema{"t": {"id": "INT64"}},
			&Lineage{
				Columns: []ColumnLineage{{"day", []UpstreamColumn{}, "DATE"}, {"id", uc("id", "t"), "BIGINT"}},
				NonSelectedColumns: []ColumnLineage{
					{"id", []UpstreamColumn{{"id", "EXTERNAL_QUERY"}, {"id", "t"}}, ""},
					{"ts", uc("ts", "EXTERNAL_QUERY"), ""},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.dialect+"/"+tt.name, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tt.query, tt.dialect, tt.schema)
			require.NoError(t, err)
			tt.want.Errors = []string{}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestSQLParserNonSelectedLineageContractAllDialects(t *testing.T) {
	query := `SELECT o.amount FROM sales.orders o JOIN crm.customers c ON o.customer_id=c.id WHERE o.active GROUP BY o.amount`
	schema := Schema{"sales.orders": {"amount": "double", "customer_id": "int", "active": "bool"}, "crm.customers": {"id": "int"}}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(query, dialect, schema)
			require.NoError(t, err)
			want := []ColumnLineage{{"active", uc("active", "sales.orders"), ""}, {"amount", uc("amount", "sales.orders"), ""}, {"customer_id", uc("customer_id", "sales.orders"), ""}, {"id", uc("id", "crm.customers"), ""}}
			if uppercasesIdentifiers(dialect) {
				want = []ColumnLineage{{"ACTIVE", uc("ACTIVE", "SALES.ORDERS"), ""}, {"AMOUNT", uc("AMOUNT", "SALES.ORDERS"), ""}, {"CUSTOMER_ID", uc("CUSTOMER_ID", "SALES.ORDERS"), ""}, {"ID", uc("ID", "CRM.CUSTOMERS"), ""}}
			}
			columns := []ColumnLineage{{"amount", uc("amount", "sales.orders"), "DOUBLE"}}
			if uppercasesIdentifiers(dialect) {
				columns = []ColumnLineage{{"AMOUNT", uc("AMOUNT", "SALES.ORDERS"), "DOUBLE"}}
			}
			require.Equal(t, &Lineage{Columns: columns, NonSelectedColumns: want, Errors: []string{}}, got)
		})
	}
}

func BenchmarkColumnLineageAliases(b *testing.B) {
	p := newBenchParser(b)
	schema := Schema{"t": {"x": "int"}}
	projections := make([]string, 1000)
	for i := range projections {
		projections[i] = fmt.Sprintf("x+%d AS c%d", i, i)
	}
	query := "SELECT " + strings.Join(projections, ",") + " FROM t"
	for _, name := range []string{"unique", "duplicate", "missing"} {
		b.Run(name, func(b *testing.B) {
			sql := query
			input := schema
			switch name {
			case "duplicate":
				sql = strings.Replace(query, "AS c1,", "AS c0,", 1)
			case "missing":
				input = Schema{"t": {"y": "int"}}
			}
			for b.Loop() {
				got, err := p.ColumnLineage(sql, "postgres", input)
				if err != nil || len(got.Columns) != len(projections) {
					b.Fatalf("lineage: %v, %v", got, err)
				}
			}
		})
	}
}

func TestSQLParserColumnLineageProjectionContracts(t *testing.T) {
	cases := []struct {
		name, dialect, query string
		schema               Schema
		want                 []ColumnLineage
		wantErrors           []string
	}{
		// Duplicate output names use the FIRST expression's upstream for both
		// outputs, but retain each expression's independently inferred type.
		{"duplicate aliases", "postgres", "SELECT a AS x, b AS x FROM t", Schema{"t": {"a": "int", "b": "varchar"}}, []ColumnLineage{{"x", uc("a", "t"), "INT"}, {"x", uc("a", "t"), "VARCHAR"}}, nil},
		{"nonadjacent duplicate aliases", "postgres", "SELECT a AS x, b AS y, b AS x FROM t", Schema{"t": {"a": "int", "b": "varchar"}}, []ColumnLineage{{"x", uc("a", "t"), "INT"}, {"x", uc("a", "t"), "VARCHAR"}, {"y", uc("b", "t"), "VARCHAR"}}, nil},
		{"missing schema infers unknown type", "postgres", "SELECT missing AS x FROM t", Schema{}, []ColumnLineage{{"x", uc("missing", "t"), "UNKNOWN"}}, nil},
		{"star without schema stays star", "postgres", "SELECT * FROM t", Schema{}, []ColumnLineage{{"*", uc("*", "t"), "UNKNOWN"}}, nil},
		{"star expands and sorts names", "postgres", "SELECT t.* FROM t", Schema{"t": {"z": "bigint", "a": "boolean"}}, []ColumnLineage{{"a", uc("a", "t"), "BOOLEAN"}, {"z", uc("z", "t"), "BIGINT"}}, nil},
		// A single possible source is still an inference when the declared schema lacks the column.
		{"known schema missing column", "postgres", "SELECT id FROM known", Schema{"known": {"other": "int"}}, []ColumnLineage{{"id", uc("id", "known"), "UNKNOWN"}}, []string{"Unknown column (inferred lineage is unverified): Column 'id' could not be resolved. Line: 1, Col: 9"}},
		{"missing column after binding", "postgres", "SELECT x, y FROM t", Schema{"t": {"y": "int"}}, []ColumnLineage{{"x", uc("x", "t"), "UNKNOWN"}, {"y", uc("y", "t"), "INT"}}, []string{"Unknown column (inferred lineage is unverified): Column 'x' could not be resolved. Line: 1, Col: 8"}},
		{"missing column during binding", "postgres", "SELECT t.x, y FROM t", Schema{"t": {"y": "int"}}, []ColumnLineage{{"x", uc("x", "t"), "UNKNOWN"}, {"y", uc("y", "t"), "INT"}}, []string{"Unknown column (inferred lineage is unverified): Unknown column: x"}},
		{"window dependencies include partition and ordering", "postgres", "SELECT SUM(amount) OVER(PARTITION BY region ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling FROM t", Schema{"t": {"amount": "int", "region": "varchar", "ts": "timestamp"}}, []ColumnLineage{{"rolling", []UpstreamColumn{{"amount", "t"}, {"region", "t"}, {"ts", "t"}}, "BIGINT"}}, nil},
		{"count star has no upstream", "postgres", "SELECT COUNT(*) AS n FROM t", Schema{"t": {"id": "int"}}, []ColumnLineage{{"n", []UpstreamColumn{}, "BIGINT"}}, nil},
		{"union takes first branch type", "postgres", "SELECT a AS out FROM left_rows UNION ALL SELECT b AS other FROM right_rows", Schema{"left_rows": {"a": "int"}, "right_rows": {"b": "bigint"}}, []ColumnLineage{{"out", []UpstreamColumn{{"a", "left_rows"}, {"b", "right_rows"}}, "INT"}}, nil},
		{"star except replace", "bigquery", "SELECT * EXCEPT(secret) REPLACE(amount * 2 AS amount) FROM t", Schema{"t": {"id": "int64", "secret": "string", "amount": "numeric"}}, []ColumnLineage{{"amount", uc("amount", "t"), "DECIMAL"}, {"id", uc("id", "t"), "BIGINT"}}, nil},
		{"quoted mixed case schema", "postgres", `SELECT "Mixed" AS "Output" FROM "raw"."Orders"`, Schema{"raw.Orders": {"Mixed": "int"}}, []ColumnLineage{{"Output", uc("Mixed", "raw.Orders"), "UNKNOWN"}}, []string{"Unknown column (inferred lineage is unverified): Column 'Mixed' could not be resolved. Line: 1, Col: 14"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tc.query, tc.dialect, tc.schema)
			require.NoError(t, err)
			wantErrors := tc.wantErrors
			if wantErrors == nil {
				wantErrors = []string{}
			}
			require.Equal(t, &Lineage{Columns: tc.want, NonSelectedColumns: []ColumnLineage{}, Errors: wantErrors}, got)
		})
	}
}

func TestSQLParserNonSelectedLineageClauseContracts(t *testing.T) {
	cases := []struct {
		name, dialect, query string
		schema               Schema
		want                 []ColumnLineage
	}{
		{"where deduplicates", "postgres", "SELECT amount FROM t WHERE active AND (id>2 OR id<0)", Schema{"t": {"amount": "int", "active": "bool", "id": "int"}}, []ColumnLineage{{"active", uc("active", "t"), ""}, {"id", uc("id", "t"), ""}}},
		// This API only tracks WHERE, JOIN and GROUP BY, not every column used
		// outside the projection. Keep the omissions visible to a replacement.
		{"having and order omitted", "postgres", "SELECT SUM(amount) AS total FROM t HAVING MAX(flag)>0 ORDER BY MIN(sortkey)", Schema{"t": {"amount": "int", "flag": "int", "sortkey": "int"}}, []ColumnLineage{}},
		{"qualify omitted", "bigquery", "SELECT amount FROM t QUALIFY ROW_NUMBER() OVER(PARTITION BY grp ORDER BY ts)=1", Schema{"t": {"amount": "int", "grp": "int", "ts": "timestamp"}}, []ColumnLineage{}},
		{"window clauses omitted", "postgres", "SELECT SUM(amount) OVER(PARTITION BY region ORDER BY ts) AS total FROM t", Schema{"t": {"amount": "int", "region": "varchar", "ts": "timestamp"}}, []ColumnLineage{}},
		{"cte filters reach physical table", "postgres", "WITH x AS (SELECT id, amount FROM t WHERE active) SELECT amount FROM x WHERE id>2", Schema{"t": {"id": "int", "amount": "int", "active": "bool"}}, []ColumnLineage{{"active", uc("active", "t"), ""}, {"id", uc("id", "t"), ""}}},
		{"same column from different tables", "postgres", "SELECT a.value FROM a JOIN b ON a.id=b.id WHERE a.id>2 OR b.id<9", Schema{"a": {"id": "int", "value": "int"}, "b": {"id": "int"}}, []ColumnLineage{{"id", []UpstreamColumn{{"id", "a"}, {"id", "b"}}, ""}}},
		{"using join becomes predicate", "postgres", "SELECT id FROM a FULL JOIN b USING(id)", Schema{"a": {"id": "int"}, "b": {"id": "int"}}, []ColumnLineage{{"id", []UpstreamColumn{{"id", "a"}, {"id", "b"}}, ""}}},
		{"unnest input is join dependency", "trino", "SELECT u.item FROM events e CROSS JOIN UNNEST(e.items) AS u(item)", Schema{"events": {"items": "array(varchar)"}}, []ColumnLineage{{"items", uc("items", "events"), ""}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tc.query, tc.dialect, tc.schema)
			require.NoError(t, err)
			var columns []ColumnLineage
			switch tc.name {
			case "where deduplicates":
				columns = []ColumnLineage{{"amount", uc("amount", "t"), "INT"}}
			case "having and order omitted":
				columns = []ColumnLineage{{"total", uc("amount", "t"), "BIGINT"}}
			case "qualify omitted":
				columns = []ColumnLineage{{"amount", uc("amount", "t"), "INT"}}
			case "window clauses omitted":
				columns = []ColumnLineage{{"total", []UpstreamColumn{{"amount", "t"}, {"region", "t"}, {"ts", "t"}}, "BIGINT"}}
			case "cte filters reach physical table":
				columns = []ColumnLineage{{"amount", uc("amount", "t"), "INT"}}
			case "same column from different tables":
				columns = []ColumnLineage{{"value", uc("value", "a"), "INT"}}
			case "using join becomes predicate":
				columns = []ColumnLineage{{"id", []UpstreamColumn{{"id", "a"}, {"id", "b"}}, "INT"}}
			case "unnest input is join dependency":
				columns = []ColumnLineage{{"item", uc("items", "events"), "VARCHAR"}}
			}
			require.Equal(t, &Lineage{Columns: columns, NonSelectedColumns: tc.want, Errors: []string{}}, got)
		})
	}
}

// The dbt-style staging pattern selects * from a source into a CTE. Without a schema for the
// source, its columns still trace to it.
func TestSQLParserColumnLineageContractStarCTEWithoutSchema(t *testing.T) {
	idName := []ColumnLineage{{"id", uc("id", "raw.t"), ""}, {"name", uc("name", "raw.t"), ""}}
	cases := []struct {
		name, query      string
		want, wantNonSel []ColumnLineage
	}{
		{"staging cte", "WITH source AS (SELECT * FROM raw.t) SELECT id, name FROM source", idName, []ColumnLineage{}},
		{"qualified references", "WITH source AS (SELECT * FROM raw.t) SELECT source.id, source.name FROM source WHERE source.active", idName, []ColumnLineage{{"active", uc("active", "raw.t"), ""}}},
		{"derived table", "SELECT id, name FROM (SELECT * FROM raw.t) AS s", idName, []ColumnLineage{}},
		{"star with extra column", "WITH source AS (SELECT *, amount * 2 AS dbl FROM raw.t) SELECT id, dbl FROM source", []ColumnLineage{{"dbl", uc("amount", "raw.t"), ""}, {"id", uc("id", "raw.t"), ""}}, []ColumnLineage{}},
		{
			"staging then renamed",
			"WITH source AS (SELECT * FROM raw.customers), renamed AS (SELECT id AS customer_id, first_name || ' ' || last_name AS full_name FROM source) SELECT * FROM renamed",
			[]ColumnLineage{{"customer_id", uc("id", "raw.customers"), ""}, {"full_name", []UpstreamColumn{{"first_name", "raw.customers"}, {"last_name", "raw.customers"}}, ""}},
			[]ColumnLineage{},
		},
		{"table star over a join", "WITH source AS (SELECT o.* FROM raw.o o JOIN raw.c c ON o.cid = c.id) SELECT amount FROM source", []ColumnLineage{{"amount", uc("amount", "raw.o"), ""}}, []ColumnLineage{{"cid", uc("cid", "raw.o"), ""}, {"id", uc("id", "raw.c"), ""}}},
	}
	upper := func(cols []ColumnLineage) []ColumnLineage {
		out := make([]ColumnLineage, len(cols))
		for i, c := range cols {
			ups := make([]UpstreamColumn, len(c.Upstream))
			for j, u := range c.Upstream {
				ups[j] = UpstreamColumn{strings.ToUpper(u.Column), strings.ToUpper(u.Table)}
			}
			out[i] = ColumnLineage{strings.ToUpper(c.Name), ups, c.Type}
		}
		return out
	}
	for _, tc := range cases {
		for _, dialect := range contractDialects {
			t.Run(tc.name+"/"+dialect, func(t *testing.T) {
				got, err := sharedSQLParser.ColumnLineage(tc.query, dialect, Schema{})
				require.NoError(t, err)
				// Types are covered elsewhere and are spelled differently per dialect.
				for i := range got.Columns {
					got.Columns[i].Type = ""
				}
				want, wantNonSel := tc.want, tc.wantNonSel
				if uppercasesIdentifiers(dialect) {
					want, wantNonSel = upper(want), upper(wantNonSel)
				}
				require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: wantNonSel, Errors: []string{}}, got)
			})
		}
	}

	// Dialect-specific stars: a star that replaces or renames columns gets no false upstream, one
	// that excludes columns keeps it, and a renamed or quoted inner alias still resolves.
	dialectCases := []struct {
		name, dialect, query string
		want                 []ColumnLineage
	}{
		{"star replace", "bigquery", "WITH s AS (SELECT * REPLACE (other AS id) FROM raw.t) SELECT s.id FROM s", []ColumnLineage{{"id", []UpstreamColumn{}, ""}}},
		{"star rename", "snowflake", "WITH s AS (SELECT * RENAME (other AS id) FROM raw.t) SELECT s.id FROM s", []ColumnLineage{{"ID", []UpstreamColumn{}, ""}}},
		{"star exclude", "duckdb", "WITH s AS (SELECT * EXCLUDE (other) FROM raw.t) SELECT s.id FROM s", []ColumnLineage{{"id", uc("id", "raw.t"), ""}}},
		{"inner alias renamed", "postgres", "SELECT s.id FROM (SELECT t.* FROM raw.t AS t) AS s CROSS JOIN raw.u AS t", []ColumnLineage{{"id", uc("id", "raw.t"), ""}}},
		{"quoted inner alias", "postgres", `SELECT s.id FROM (SELECT * FROM raw.t AS "Mixed") AS s`, []ColumnLineage{{"id", uc("id", "raw.t"), ""}}},
	}
	for _, tc := range dialectCases {
		t.Run(tc.name+"/"+tc.dialect, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tc.query, tc.dialect, Schema{})
			require.NoError(t, err)
			for i := range got.Columns {
				got.Columns[i].Type = ""
			}
			require.Equal(t, &Lineage{Columns: tc.want, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, got)
		})
	}
}

// Upstream assets often declare no columns (sources, seeds, external tables). A column that
// can't be placed gets no upstream, and the other columns keep their lineage.
func TestSQLParserColumnLineageContractUnresolvedColumnsKeepOthers(t *testing.T) {
	cases := []struct {
		name, query      string
		schema           Schema
		want, wantNonSel []ColumnLineage
	}{
		{
			"partial schema join",
			"SELECT o.id, amount, segment FROM raw.orders o JOIN raw.customers c ON o.cid = c.id",
			Schema{"raw.orders": {"id": "int", "amount": "int", "cid": "int"}},
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}, {"segment", []UpstreamColumn{}, ""}},
			[]ColumnLineage{{"cid", uc("cid", "raw.orders"), ""}, {"id", uc("id", "raw.customers"), ""}},
		},
		{
			"no schema join",
			"SELECT name, total FROM s.customers c JOIN s.orders o ON c.id = o.customer_id",
			Schema{},
			[]ColumnLineage{{"name", []UpstreamColumn{}, ""}, {"total", []UpstreamColumn{}, ""}},
			[]ColumnLineage{{"customer_id", uc("customer_id", "s.orders"), ""}, {"id", uc("id", "s.customers"), ""}},
		},
		{
			"ambiguous column",
			"SELECT id, a.k FROM s.a JOIN s.b ON a.k = b.k",
			Schema{"s.a": {"id": "int", "k": "int"}, "s.b": {"id": "int", "k": "int"}},
			[]ColumnLineage{{"id", []UpstreamColumn{}, ""}, {"k", uc("k", "s.a"), ""}},
			[]ColumnLineage{{"k", []UpstreamColumn{{"k", "s.a"}, {"k", "s.b"}}, ""}},
		},
		{
			"qualified column missing from schema",
			"SELECT o.id, o.amount FROM s.orders o",
			Schema{"s.orders": {"id": "int"}},
			[]ColumnLineage{{"amount", uc("amount", "s.orders"), ""}, {"id", uc("id", "s.orders"), ""}},
			[]ColumnLineage{},
		},
		{
			"table missing from schema",
			"SELECT id FROM s.does_not_exist",
			Schema{"s.o": {"id": "int"}},
			[]ColumnLineage{{"id", uc("id", "s.does_not_exist"), ""}},
			[]ColumnLineage{},
		},
	}
	upper := func(cols []ColumnLineage) []ColumnLineage {
		out := make([]ColumnLineage, len(cols))
		for i, c := range cols {
			ups := make([]UpstreamColumn, len(c.Upstream))
			for j, u := range c.Upstream {
				ups[j] = UpstreamColumn{strings.ToUpper(u.Column), strings.ToUpper(u.Table)}
			}
			out[i] = ColumnLineage{strings.ToUpper(c.Name), ups, c.Type}
		}
		return out
	}
	for _, tc := range cases {
		for _, dialect := range contractDialects {
			t.Run(tc.name+"/"+dialect, func(t *testing.T) {
				got, err := sharedSQLParser.ColumnLineage(tc.query, dialect, tc.schema)
				require.NoError(t, err)
				// Types are covered elsewhere and are spelled differently per dialect.
				for i := range got.Columns {
					got.Columns[i].Type = ""
				}
				want, wantNonSel := tc.want, tc.wantNonSel
				if uppercasesIdentifiers(dialect) {
					want, wantNonSel = upper(want), upper(wantNonSel)
				}
				require.Equal(t, want, got.Columns)
				require.Equal(t, wantNonSel, got.NonSelectedColumns)
				require.Len(t, got.Errors, 1)
				require.Contains(t, got.Errors[0], "unverified")
			})
		}
	}
}

// Assets that manage their own DDL or DML write a query with CREATE ... AS or INSERT ... SELECT.
// Lineage covers that query; a column list renames its projections by position.
func TestSQLParserColumnLineageContractCreateAndInsert(t *testing.T) {
	schema := Schema{"raw.orders": {"id": "int", "amount": "int", "status": "varchar"}}
	idAmount := []ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}}
	renamed := []ColumnLineage{{"order_id", uc("id", "raw.orders"), ""}, {"total", uc("amount", "raw.orders"), ""}}
	status := []ColumnLineage{{"status", uc("status", "raw.orders"), ""}}
	cases := []struct {
		name, query      string
		want, wantNonSel []ColumnLineage
	}{
		{"ctas", "CREATE TABLE out.t AS SELECT id, amount FROM raw.orders WHERE status = 'paid'", idAmount, status},
		{"create view", "CREATE VIEW out.v AS SELECT id, amount FROM raw.orders", idAmount, []ColumnLineage{}},
		{"ctas with cte", "CREATE TABLE out.t AS WITH paid AS (SELECT id, amount FROM raw.orders WHERE status = 'paid') SELECT id, amount FROM paid", idAmount, status},
		{"insert select", "INSERT INTO out.t SELECT id, amount FROM raw.orders", idAmount, []ColumnLineage{}},
		{"insert column list", "INSERT INTO out.t (order_id, total) SELECT id, amount * 2 FROM raw.orders", renamed, []ColumnLineage{}},
		{"insert union", "INSERT INTO out.t (order_id) SELECT id FROM raw.orders UNION ALL SELECT amount FROM raw.orders", []ColumnLineage{{"order_id", []UpstreamColumn{{"amount", "raw.orders"}, {"id", "raw.orders"}}, ""}}, []ColumnLineage{}},
	}
	upper := func(cols []ColumnLineage) []ColumnLineage {
		out := make([]ColumnLineage, len(cols))
		for i, c := range cols {
			ups := make([]UpstreamColumn, len(c.Upstream))
			for j, u := range c.Upstream {
				ups[j] = UpstreamColumn{strings.ToUpper(u.Column), strings.ToUpper(u.Table)}
			}
			out[i] = ColumnLineage{strings.ToUpper(c.Name), ups, c.Type}
		}
		return out
	}
	for _, tc := range cases {
		for _, dialect := range contractDialects {
			t.Run(tc.name+"/"+dialect, func(t *testing.T) {
				got, err := sharedSQLParser.ColumnLineage(tc.query, dialect, schema)
				require.NoError(t, err)
				// Types are covered elsewhere and are spelled differently per dialect.
				for i := range got.Columns {
					got.Columns[i].Type = ""
				}
				want, wantNonSel := tc.want, tc.wantNonSel
				if uppercasesIdentifiers(dialect) {
					want, wantNonSel = upper(want), upper(wantNonSel)
				}
				require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: wantNonSel, Errors: []string{}}, got)
			})
		}
	}

	// Dialect-specific forms: a WITH before INSERT, a column list on CREATE, a parenthesized
	// CTAS query, INSERT OVERWRITE, and identifier normalization of the column list.
	dialectCases := []struct {
		name, dialect, query string
		want                 []ColumnLineage
	}{
		{"with before insert", "postgres", "WITH paid AS (SELECT id FROM raw.orders) INSERT INTO out.t (order_id) SELECT id FROM paid", []ColumnLineage{{"order_id", uc("id", "raw.orders"), ""}}},
		{"with before insert", "tsql", "WITH paid AS (SELECT id FROM raw.orders) INSERT INTO out.t (order_id) SELECT id FROM paid", []ColumnLineage{{"order_id", uc("id", "raw.orders"), ""}}},
		{"create view column list", "postgres", "CREATE VIEW out.v (order_id, total) AS SELECT id, amount FROM raw.orders", renamed},
		{"ctas column definitions", "postgres", "CREATE TABLE out.t (order_id INT, total INT) AS SELECT id, amount FROM raw.orders", renamed},
		{"parenthesized ctas", "snowflake", "CREATE OR REPLACE TRANSIENT TABLE out.t AS (SELECT id, amount FROM raw.orders)", upper(idAmount)},
		{"insert overwrite", "databricks", "INSERT OVERWRITE TABLE out.t SELECT id, amount FROM raw.orders", idAmount},
		{"column list normalized", "snowflake", `INSERT INTO out.t (Order_Id, "total") SELECT id, amount FROM raw.orders`, []ColumnLineage{{"ORDER_ID", uc("ID", "RAW.ORDERS"), ""}, {"total", uc("AMOUNT", "RAW.ORDERS"), ""}}},
		{"bigquery insert without into", "bigquery", "INSERT out.t (order_id, total) SELECT id, amount FROM raw.orders", renamed},
		{"repeated projection names", "postgres", "INSERT INTO out.t (order_id, total) SELECT id, amount AS id FROM raw.orders", renamed},
		// A repeated name the query orders by keeps its alias, so the reference still resolves.
		{"repeated name used in order by", "postgres", "INSERT INTO out.t (order_id, total) SELECT id AS x, id AS x FROM raw.orders ORDER BY X", []ColumnLineage{{"order_id", uc("id", "raw.orders"), ""}, {"total", uc("id", "raw.orders"), ""}}},
		{"with before insert and in the query", "postgres", "WITH src AS (SELECT id FROM raw.orders) INSERT INTO out.t (order_id) WITH filtered AS (SELECT id FROM src) SELECT id FROM filtered", []ColumnLineage{{"order_id", uc("id", "raw.orders"), ""}}},
		{"table constraint in column list", "snowflake", "CREATE TABLE out.t (order_id INT, PRIMARY KEY (order_id)) AS SELECT id FROM raw.orders", []ColumnLineage{{"ORDER_ID", uc("ID", "RAW.ORDERS"), ""}}},
	}
	for _, tc := range dialectCases {
		t.Run(tc.name+"/"+tc.dialect, func(t *testing.T) {
			got, err := sharedSQLParser.ColumnLineage(tc.query, tc.dialect, schema)
			require.NoError(t, err)
			for i := range got.Columns {
				got.Columns[i].Type = ""
			}
			require.Equal(t, &Lineage{Columns: tc.want, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, got)
		})
	}

	// Statements that write no query still have no lineage.
	for _, query := range []string{"CREATE TABLE out.t (id INT)", "INSERT INTO out.t (id) VALUES (1)"} {
		got, err := sharedSQLParser.ColumnLineage(query, "postgres", schema)
		require.NoError(t, err)
		require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"Failed to parse query"}}, got)
	}
}

// A MERGE writes the values of its UPDATE SET and INSERT ... VALUES clauses into the target's
// columns. A script's lineage is that of its last statement that is a query or writes one.
func TestSQLParserColumnLineageContractMergeAndScripts(t *testing.T) {
	schema := Schema{"raw.orders": {"id": "int", "amount": "int", "status": "varchar"}, "raw.adjustments": {"amount": "int"}, "out.t": {"id": "int", "amount": "int", "updates": "int"}}
	merged := []ColumnLineage{
		{"amount", []UpstreamColumn{{"amount", "out.t"}, {"amount", "raw.orders"}}, ""},
		{"id", uc("id", "raw.orders"), ""},
		{"updates", uc("updates", "out.t"), ""},
	}
	joinKeys := []ColumnLineage{{"id", []UpstreamColumn{{"id", "out.t"}, {"id", "raw.orders"}}, ""}}
	cases := []struct {
		name, query      string
		want, wantNonSel []ColumnLineage
	}{
		{
			"merge update and insert",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = t.amount + s.amount, updates = t.updates + 1 WHEN NOT MATCHED THEN INSERT (id, amount, updates) VALUES (s.id, s.amount, 0)",
			merged, joinKeys,
		},
		{
			// An inserted row only exists in the source, so its bare columns are the source's.
			"merge insert with bare columns",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (id, amount)",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}},
			joinKeys,
		},
		{
			"merge from subquery",
			"MERGE INTO out.t AS t USING (SELECT id, SUM(amount) AS total FROM raw.orders GROUP BY id) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.total WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.total)",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}},
			joinKeys,
		},
	}
	upper := func(cols []ColumnLineage) []ColumnLineage {
		out := make([]ColumnLineage, len(cols))
		for i, c := range cols {
			ups := make([]UpstreamColumn, len(c.Upstream))
			for j, u := range c.Upstream {
				ups[j] = UpstreamColumn{strings.ToUpper(u.Column), strings.ToUpper(u.Table)}
			}
			out[i] = ColumnLineage{strings.ToUpper(c.Name), ups, c.Type}
		}
		return out
	}
	check := func(t *testing.T, query, dialect string, want, wantNonSel []ColumnLineage) {
		t.Helper()
		got, err := sharedSQLParser.ColumnLineage(query, dialect, schema)
		require.NoError(t, err)
		// Types are covered elsewhere and are spelled differently per dialect.
		for i := range got.Columns {
			got.Columns[i].Type = ""
		}
		if uppercasesIdentifiers(dialect) {
			want, wantNonSel = upper(want), upper(wantNonSel)
		}
		require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: wantNonSel, Errors: []string{}}, got)
	}
	for _, tc := range cases {
		for _, dialect := range contractDialects {
			t.Run(tc.name+"/"+dialect, func(t *testing.T) { check(t, tc.query, dialect, tc.want, tc.wantNonSel) })
		}
	}

	dialectCases := []struct {
		name, dialect, query string
		want, wantNonSel     []ColumnLineage
	}{
		{
			"merge with delete by source", "bigquery",
			"MERGE out.t AS t USING raw.orders AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.amount = s.amount WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount) WHEN NOT MATCHED BY SOURCE THEN DELETE",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}},
			joinKeys,
		},
		{
			"merge not matched by source", "bigquery",
			"MERGE out.t AS t USING raw.orders AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED BY SOURCE THEN UPDATE SET amount = updates",
			[]ColumnLineage{{"amount", []UpstreamColumn{{"amount", "raw.orders"}, {"updates", "out.t"}}, ""}},
			joinKeys,
		},
		{
			// Clause conditions, including a DELETE's, decide which rows are written.
			"merge clause conditions", "snowflake",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN MATCHED AND s.status = 'paid' THEN UPDATE SET amount = s.amount WHEN MATCHED AND s.status = 'void' THEN DELETE WHEN NOT MATCHED AND amount > 0 THEN INSERT (id, amount) VALUES (id, amount)",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}},
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", []UpstreamColumn{{"id", "out.t"}, {"id", "raw.orders"}}, ""}, {"status", uc("status", "raw.orders"), ""}},
		},
		{"declared variables are not columns", "bigquery", "DECLARE since DATE DEFAULT CURRENT_DATE(); DECLARE a, B INT64 DEFAULT 1; SELECT id + b AS id, since AS as_of FROM raw.orders WHERE since < CURRENT_DATE() AND amount > A", []ColumnLineage{{"as_of", []UpstreamColumn{}, ""}, {"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}}},
		// BigQuery resolves a name that is both a variable and a column to the column, and the
		// column a statement writes is never a variable.
		{"declared name that is a column", "bigquery", "DECLARE id INT64 DEFAULT 1; SELECT id FROM raw.orders", []ColumnLineage{{"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{}},
		{
			"declared name written by merge", "bigquery",
			"DECLARE bonus INT64 DEFAULT 1; MERGE out.t AS t USING raw.orders AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET bonus = s.amount + bonus",
			[]ColumnLineage{{"bonus", uc("amount", "raw.orders"), ""}},
			joinKeys,
		},
		{
			// A query nested in a clause resolves its columns against its own sources.
			"merge value from nested query", "postgres",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (id, (SELECT MAX(amount) FROM raw.adjustments))",
			[]ColumnLineage{{"amount", uc("amount", "raw.adjustments"), ""}, {"id", uc("id", "raw.orders"), ""}},
			joinKeys,
		},
		{
			// Star actions write each source column to the target column of the same name.
			"merge insert all by name", "snowflake",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT ALL BY NAME",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}, {"status", uc("status", "raw.orders"), ""}},
			joinKeys,
		},
		{
			"merge update and insert star", "databricks",
			"MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
			[]ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}, {"status", uc("status", "raw.orders"), ""}},
			joinKeys,
		},
		{
			// A source alias's column list renames the source's columns.
			"merge insert all by name alias columns", "snowflake",
			"MERGE INTO out.t USING (SELECT id, amount FROM raw.orders) AS s(k, v) ON t.id = s.k WHEN NOT MATCHED THEN INSERT ALL BY NAME",
			[]ColumnLineage{{"k", uc("id", "raw.orders"), ""}, {"v", uc("amount", "raw.orders"), ""}},
			joinKeys,
		},
		{"declare then select", "bigquery", "DECLARE since DATE DEFAULT CURRENT_DATE(); SELECT id, amount FROM raw.orders", []ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{}},
		{"transaction", "snowflake", "BEGIN; DELETE FROM out.t WHERE id > 1; INSERT INTO out.t (id, amount) SELECT id, amount FROM raw.orders; COMMIT;", []ColumnLineage{{"amount", uc("amount", "raw.orders"), ""}, {"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{}},
		{"merge in script", "postgres", "DELETE FROM out.t WHERE id < 0; MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)", []ColumnLineage{{"id", uc("id", "raw.orders"), ""}}, joinKeys},
		{"insert with two with clauses in script", "postgres", "DELETE FROM out.t; WITH src AS (SELECT id FROM raw.orders) INSERT INTO out.t (id) WITH filtered AS (SELECT id FROM src) SELECT id FROM filtered", []ColumnLineage{{"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{}},
		{"ctas after setup", "bigquery", "SET @@query_label = 'x'; CREATE OR REPLACE TABLE out.t AS SELECT id FROM raw.orders", []ColumnLineage{{"id", uc("id", "raw.orders"), ""}}, []ColumnLineage{}},
	}
	for _, tc := range dialectCases {
		t.Run(tc.name+"/"+tc.dialect, func(t *testing.T) { check(t, tc.query, tc.dialect, tc.want, tc.wantNonSel) })
	}

	// Quoted source names keep their spelling, which Snowflake doesn't uppercase.
	quoted, err := sharedSQLParser.ColumnLineage(`MERGE INTO out.t USING (SELECT id AS "Key", amount AS "Total" FROM raw.orders) s ON t.id = s."Key" WHEN NOT MATCHED THEN INSERT ALL BY NAME`, "snowflake", schema)
	require.NoError(t, err)
	require.Equal(t, []ColumnLineage{{"Key", uc("ID", "RAW.ORDERS"), "INT"}, {"Total", uc("AMOUNT", "RAW.ORDERS"), "INT"}}, quoted.Columns)

	// A MERGE that assigns no values, one whose star action can't be expanded, and a script with
	// no query have no lineage.
	for _, tc := range []struct{ dialect, query string }{
		{"postgres", "MERGE INTO out.t USING raw.orders s ON t.id = s.id WHEN MATCHED THEN DELETE"},
		// A star action over a source whose columns are unknown would give partial lineage.
		{"databricks", "MERGE INTO out.t USING raw.unknown s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT *"},
		// INSERT ROW writes by the target's column order, which the schema doesn't keep.
		{"bigquery", "MERGE out.t AS t USING (SELECT id, amount FROM raw.orders) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT ROW"},
		{"postgres", "CREATE TABLE out.t (id INT); INSERT INTO out.t VALUES (1)"},
	} {
		got, err := sharedSQLParser.ColumnLineage(tc.query, tc.dialect, schema)
		require.NoError(t, err)
		require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"Failed to parse query"}}, got)
	}
}

func TestSQLParserColumnLineageContractBoundaryAndInvalidInputs(t *testing.T) {
	parser, err := NewSQLParserCached()
	require.NoError(t, err)
	parser.MaxQueryLength = 8
	t.Cleanup(func() { require.NoError(t, parser.Close()) })
	require.NoError(t, parser.Start())

	atBoundary, err := parser.ColumnLineage("SELECT 1", "postgres", Schema{})
	require.NoError(t, err)
	// A query exactly at the boundary is analyzed rather than rejected.
	require.Equal(t, &Lineage{Columns: []ColumnLineage{{"1", []UpstreamColumn{}, "INT"}}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, atBoundary)

	overBoundary, err := parser.ColumnLineage(strings.Repeat("x", 9), "postgres", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"query is too long skipping column lineage analysis"}}, overBoundary)

	// A nil schema fails before analysis on both the direct and JSON paths.
	for _, sql := range []string{"SELECT 1 AS one", "SELECT '\xff' AS one"} {
		nilSchema, err := sharedSQLParser.ColumnLineage(sql, "postgres", nil)
		require.ErrorContains(t, err, "not iterable")
		require.Nil(t, nilSchema)
	}
	emptySchema, err := sharedSQLParser.ColumnLineage("SELECT 1 AS one", "postgres", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{{"one", []UpstreamColumn{}, "INT"}}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, emptySchema)

	malformed, err := sharedSQLParser.ColumnLineage("SELECT FROM", "postgres", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"Parse error: " + contractSelectFromError}}, malformed)

	// Multiple statements become a Block; lineage covers the last query.
	multi, err := sharedSQLParser.ColumnLineage("SELECT 1 AS first; SELECT 2 AS second", "postgres", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{{"second", []UpstreamColumn{}, "INT"}}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, multi)

	unknown, err := sharedSQLParser.ColumnLineage("SELECT 1", "not-a-dialect", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"Parse error: Unknown dialect 'not-a-dialect'."}}, unknown)
}

// uppercasesIdentifiers reports whether the dialect normalizes unquoted identifiers to upper case.
func uppercasesIdentifiers(dialect string) bool {
	return dialect == "oracle" || dialect == "snowflake"
}

// Wide marts and long CASE mappings routinely exceed 10 KB, the limit the parser used to ship
// with. Built from the gap-analysis repro: 2,600 aggregated columns, about 100 KB.
func TestSQLParserColumnLineageContractWideQueryWithinDefaultLimit(t *testing.T) {
	const width = 2600
	parts := make([]string, width)
	for i := range parts {
		parts[i] = fmt.Sprintf("SUM(o.amount_%d) AS total_amount_%d", i, i)
	}
	query := "SELECT " + strings.Join(parts, ", ") + " FROM raw.orders o"
	require.Greater(t, len(query), 100_000)

	parser, err := NewSQLParser(false)
	require.NoError(t, err)
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			got, err := parser.ColumnLineage(query, dialect, Schema{})
			require.NoError(t, err)
			want := make([]ColumnLineage, width)
			for i := range want {
				name, column, table := fmt.Sprintf("total_amount_%d", i), fmt.Sprintf("amount_%d", i), "raw.orders"
				if uppercasesIdentifiers(dialect) {
					name, column, table = strings.ToUpper(name), strings.ToUpper(column), strings.ToUpper(table)
				}
				want[i] = ColumnLineage{name, uc(column, table), "UNKNOWN"}
			}
			sort.Slice(want, func(i, j int) bool { return want[i].Name < want[j].Name })
			require.Equal(t, &Lineage{Columns: want, NonSelectedColumns: []ColumnLineage{}, Errors: []string{}}, got)
		})
	}

	// The default still bounds pathological inputs, without parsing them.
	tooLong, err := parser.ColumnLineage(strings.Repeat("x", DefaultMaxQueryLength+1), "bigquery", Schema{})
	require.NoError(t, err)
	require.Equal(t, &Lineage{Columns: []ColumnLineage{}, NonSelectedColumns: []ColumnLineage{}, Errors: []string{"query is too long skipping column lineage analysis"}}, tooLong)
}
