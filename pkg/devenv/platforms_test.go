package devenv

import (
	"context"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file run the real SQL parser, so they check the SQL each
// platform receives. The expected SQL is written by hand.

var (
	schemaPrefix = pipeline.NamePrefix{Schema: "dev_"}
	tablePrefix  = pipeline.NamePrefix{Table: "jane_"}
	bothPrefixes = pipeline.NamePrefix{Schema: "dev_", Table: "jane_"}
)

// summaryConnection is a connection to a database that holds the given tables.
type summaryConnection struct {
	summary *ansisql.DBDatabase
}

func (c summaryConnection) GetDatabaseSummary(context.Context) (*ansisql.DBDatabase, error) {
	return c.summary, nil
}

// databaseWith lists schema.table names, spelled as the database stores them.
func databaseWith(name string, tables ...string) *ansisql.DBDatabase {
	database := &ansisql.DBDatabase{Name: name}
	for _, table := range tables {
		dot := strings.LastIndex(table, ".")
		database.Schemas = append(database.Schemas, &ansisql.DBSchema{
			Name:   table[:dot],
			Tables: []*ansisql.DBTable{{Name: table[dot+1:]}},
		})
	}
	return database
}

func startParser(t *testing.T) *sqlparser.SQLParser {
	t.Helper()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = parser.Close() })
	require.NoError(t, parser.Start())
	return parser
}

func TestRewriteAcrossPlatforms(t *testing.T) {
	t.Parallel()

	const (
		lowercase    = "lowercase"    // stores names as Bruin writes them, and tells raw from RAW
		ignoringCase = "ignoringCase" // stores names as Bruin writes them, RAW and raw are the same
		uppercase    = "uppercase"    // stores unquoted names in uppercase
	)
	platforms := []struct {
		dialect, casing string
		quotes          string
	}{
		{"athena", ignoringCase, `""`},
		{"bigquery", lowercase, "``"},
		{"clickhouse", lowercase, `""`},
		{"databricks", ignoringCase, "``"},
		{"doris", lowercase, "``"},
		{"dremio", ignoringCase, `""`},
		{"duckdb", ignoringCase, `""`},
		{"fabric", ignoringCase, "[]"},
		{"mysql", lowercase, "``"},
		{"oracle", uppercase, `""`},
		{"postgres", lowercase, `""`},
		{"redshift", lowercase, `""`},
		{"snowflake", uppercase, `""`},
		{"spark", ignoringCase, "``"}, // also Sail
		{"starrocks", lowercase, "``"},
		{"synapse", ignoringCase, "[]"},
		{"trino", ignoringCase, `""`},
		{"tsql", ignoringCase, "[]"},
		{"vertica", ignoringCase, `""`},
	}
	prefixes := []struct {
		name          string
		prefix        pipeline.NamePrefix
		schema, table string // the prefixed copy of src.orders
	}{
		{"schema_prefix", schemaPrefix, "dev_src", "orders"},
		{"table_prefix", tablePrefix, "src", "jane_orders"},
		{"both prefixes", bothPrefixes, "dev_src", "jane_orders"},
	}

	// <schema>.<table> is the prefixed copy as the database stores it, and
	// [name] is a quoted name. The queries alias their tables, since the alias
	// that a rename adds is covered per platform below.
	cases := []struct {
		name, query, want   string
		wantWhenCaseMatters string
	}{
		{
			name:  "only the table with a prefixed copy is renamed",
			query: "SELECT o.id FROM src.orders o JOIN src.users u ON o.id = u.id",
			want:  "SELECT o.id FROM <schema>.<table> AS o JOIN src.users AS u ON o.id = u.id",
		},
		{
			name:  "three-part name",
			query: "SELECT o.id FROM db.src.orders o",
			want:  "SELECT o.id FROM db.<schema>.<table> AS o",
		},
		{
			name:  "CTE named like the table",
			query: "WITH orders AS (SELECT o.id AS id FROM src.orders o) SELECT c.id FROM orders c",
			want:  "WITH orders AS (SELECT o.id AS id FROM <schema>.<table> AS o) SELECT c.id FROM orders AS c",
		},
		{
			name:  "quoted name",
			query: "SELECT o.id FROM [{src}].[{orders}] o",
			want:  "SELECT o.id FROM [<schema>].[<table>] AS o",
		},
		{
			name:                "name in another case",
			query:               "SELECT o.id FROM Src.Orders o",
			want:                "SELECT o.id FROM <schema>.<table> AS o",
			wantWhenCaseMatters: "SELECT o.id FROM Src.Orders AS o",
		},
		{
			name:  "subquery and union",
			query: "SELECT o.id FROM src.orders o WHERE o.id IN (SELECT p.id FROM src.orders p) UNION ALL SELECT u.id FROM src.users u",
			want:  "SELECT o.id FROM <schema>.<table> AS o WHERE o.id IN (SELECT p.id FROM <schema>.<table> AS p) UNION ALL SELECT u.id FROM src.users AS u",
		},
	}

	for _, platform := range platforms {
		t.Run(platform.dialect, func(t *testing.T) {
			t.Parallel()
			parser := startParser(t)

			stored := func(name string) string {
				if platform.casing == uppercase {
					return strings.ToUpper(name)
				}
				return name
			}
			for _, p := range prefixes {
				fill := strings.NewReplacer(
					"<schema>", stored(p.schema), "<table>", stored(p.table), "{src}", stored("src"), "{orders}", stored("orders"),
					"[", platform.quotes[:1], "]", platform.quotes[1:],
				).Replace
				for _, tc := range cases {
					t.Run(p.name+"/"+tc.name, func(t *testing.T) {
						t.Parallel()

						want := tc.want
						if platform.casing == lowercase && tc.wantWhenCaseMatters != "" {
							want = tc.wantWhenCaseMatters
						}
						if platform.dialect == "oracle" {
							// Oracle has no AS in table aliases.
							want = strings.NewReplacer("> AS ", "> ", "] AS ", "] ", "users AS ", "users ", "Orders AS ", "Orders ", "orders AS c", "orders c").Replace(want)
						}

						conn := summaryConnection{databaseWith("db", stored("src.orders"), stored("src.users"), stored(p.schema+"."+p.table))}
						d := &DevEnvQueryModifier{Dialect: platform.dialect, Parser: parser}
						got, err := d.ModifyForConnection(t.Context(), p.prefix, "conn", conn, "", &query.Query{Query: fill(tc.query)})
						require.NoError(t, err)
						assert.Equal(t, fill(want), got.Query)
					})
				}

				t.Run(p.name+"/self reference before the first run", func(t *testing.T) {
					t.Parallel()

					// The asset's table is not in the database yet.
					const sql = "SELECT s.id FROM src.orders s"
					want := "SELECT s.id FROM " + p.schema + "." + p.table + " AS s"
					if platform.dialect == "oracle" {
						want = strings.Replace(want, " AS ", " ", 1)
					}
					assetName := p.prefix.Apply("src.orders")

					d := &DevEnvQueryModifier{Dialect: platform.dialect, Parser: parser}
					run, err := d.ModifyForConnection(t.Context(), p.prefix, "conn", summaryConnection{databaseWith("db")}, assetName, &query.Query{Query: sql})
					require.NoError(t, err)
					assert.Equal(t, want, run.Query)

					render, err := RenameSelfReference(parser, platform.dialect, assetName, p.prefix, sql)
					require.NoError(t, err)
					assert.Equal(t, want, render)
				})
			}
		})
	}
}

func TestRewritePlatformSyntax(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, dialect string
		prefix        pipeline.NamePrefix
		database      string
		tables        []string
		query, want   string
	}{
		// BigQuery: the whole path is usually quoted once.
		{"quoted path, schema prefix", "bigquery", schemaPrefix, "my-proj", []string{"dev_raw.orders"}, "SELECT id FROM `my-proj.raw.orders`", "SELECT id FROM `my-proj.dev_raw.orders`"},
		{"quoted path, table prefix", "bigquery", tablePrefix, "my-proj", []string{"raw.jane_orders"}, "SELECT id FROM `my-proj.raw.orders`", "SELECT id FROM `my-proj.raw.jane_orders` AS `orders`"},
		{"quoted path, both prefixes", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT id FROM `my-proj.raw.orders`", "SELECT id FROM `my-proj.dev_raw.jane_orders` AS `orders`"},
		{"quoted path without project", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT id FROM `raw.orders`", "SELECT id FROM `dev_raw.jane_orders` AS `orders`"},
		{"quoted parts", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT id FROM `my-proj`.`raw`.`orders`", "SELECT id FROM `my-proj`.`dev_raw`.`jane_orders` AS `orders`"},
		{"quoted project", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT id FROM `my-proj`.raw.orders", "SELECT id FROM `my-proj`.dev_raw.jane_orders AS orders"},
		{"unquoted dashed project", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT id FROM my-proj.raw.orders", "SELECT id FROM my-proj.dev_raw.jane_orders AS orders"},
		{"column qualified by a quoted path", "bigquery", bothPrefixes, "my-proj", []string{"dev_raw.jane_orders"}, "SELECT `raw.orders`.id FROM `raw.orders`", "SELECT `orders`.`id` FROM `dev_raw.jane_orders` AS `orders`"},
		{"dashed table", "bigquery", tablePrefix, "my-proj", []string{"raw.jane_my-orders"}, "SELECT id FROM raw.`my-orders`", "SELECT id FROM raw.`jane_my-orders` AS `my-orders`"},
		{"unnest", "bigquery", tablePrefix, "my-proj", []string{"raw.jane_orders"}, "SELECT o.id, i.sku FROM `raw.orders` o, UNNEST(o.items) i", "SELECT o.id, i.sku FROM `raw.jane_orders` AS o CROSS JOIN UNNEST(o.items) AS i"},

		// Snowflake and Oracle: "RAW"."ORDERS" is raw.orders, "RAW"."jane_ORDERS" does not exist.
		{"uppercase", "snowflake", tablePrefix, "DB", []string{"RAW.JANE_ORDERS"}, "SELECT id FROM RAW.ORDERS", "SELECT id FROM RAW.JANE_ORDERS AS ORDERS"},
		{"quoted", "snowflake", tablePrefix, "DB", []string{"RAW.JANE_ORDERS"}, `SELECT id FROM "RAW"."ORDERS"`, `SELECT id FROM "RAW"."JANE_ORDERS" AS "ORDERS"`},
		{"quoted schema", "snowflake", schemaPrefix, "DB", []string{"DEV_RAW.ORDERS"}, `SELECT id FROM "DB"."RAW"."ORDERS"`, `SELECT id FROM "DB"."DEV_RAW"."ORDERS"`},
		{"quoted lowercase", "snowflake", tablePrefix, "DB", []string{"raw.jane_orders"}, `SELECT id FROM "raw"."orders"`, `SELECT id FROM "raw"."jane_orders" AS "orders"`},
		{"exact case wins", "snowflake", tablePrefix, "DB", []string{"RAW.JANE_ORDERS", "raw.jane_orders"}, `SELECT id FROM "raw"."orders"`, `SELECT id FROM "raw"."jane_orders" AS "orders"`},
		{"flatten", "snowflake", tablePrefix, "DB", []string{"RAW.JANE_ORDERS"}, "SELECT f.value FROM raw.orders o, LATERAL FLATTEN(input => o.items) f", "SELECT f.value FROM RAW.JANE_ORDERS AS o, LATERAL FLATTEN(input => o.items) AS f(SEQ, KEY, PATH, INDEX, VALUE, THIS)"},
		{"unquoted", "oracle", tablePrefix, "DB", []string{"RAW.JANE_ORDERS"}, "SELECT orders.id FROM raw.orders", "SELECT orders.id FROM RAW.JANE_ORDERS orders"},
		{"quoted", "oracle", schemaPrefix, "DB", []string{"DEV_RAW.ORDERS"}, `SELECT id FROM "RAW"."ORDERS"`, `SELECT id FROM "DEV_RAW"."ORDERS"`},

		// The alias keeps the old name, so columns qualified by it still resolve.
		{"quoted column qualifier", "postgres", tablePrefix, "db", []string{"raw.jane_Orders"}, `SELECT "Orders".id FROM raw."Orders"`, `SELECT "Orders".id FROM raw."jane_Orders" AS "Orders"`},
		{"quoted schema keeps its case", "postgres", schemaPrefix, "db", []string{"dev_Raw.orders"}, `SELECT id FROM "Raw".orders`, `SELECT id FROM "dev_Raw".orders`},
		{"name with a space", "tsql", tablePrefix, "db", []string{"raw.jane_Order Details"}, "SELECT TOP 5 id FROM [raw].[Order Details] WITH (NOLOCK)", "SELECT TOP 5 id FROM [raw].[jane_Order Details] AS [Order Details] WITH (NOLOCK)"},
		{"stored in mixed case", "tsql", tablePrefix, "db", []string{"Sales.jane_Orders"}, "SELECT id FROM sales.orders", "SELECT id FROM Sales.jane_Orders AS orders"},
		{"quoted reserved word", "mysql", tablePrefix, "db", []string{"raw.jane_order"}, "SELECT `order`.id FROM raw.`order`", "SELECT `order`.id FROM raw.`jane_order` AS `order`"},
		{"final", "clickhouse", tablePrefix, "db", []string{"raw.jane_orders"}, "SELECT id FROM raw.orders FINAL", "SELECT id FROM raw.jane_orders AS orders FINAL"},
		{"schemas listed with their catalog", "spark", bothPrefixes, "spark_catalog", []string{"spark_catalog.dev_raw.jane_orders"}, "SELECT id FROM RAW.orders", "SELECT id FROM dev_raw.jane_orders AS orders"},
	}

	for _, tt := range tests {
		t.Run(tt.dialect+"/"+tt.name, func(t *testing.T) {
			t.Parallel()

			d := &DevEnvQueryModifier{Dialect: tt.dialect, Parser: startParser(t)}
			conn := summaryConnection{databaseWith(tt.database, tt.tables...)}
			got, err := d.ModifyForConnection(t.Context(), tt.prefix, "conn", conn, "", &query.Query{Query: tt.query})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Query)
		})
	}
}

// otherDatabaseConnection also answers whether tables of other databases exist.
type otherDatabaseConnection struct {
	summaryConnection
	exists bool
}

func (c otherDatabaseConnection) TableExists(context.Context, string) (bool, error) {
	return c.exists, nil
}

func TestRewriteQuotedSnowflakeTableInAnotherDatabase(t *testing.T) {
	t.Parallel()

	const sql = `SELECT id FROM "OTHER"."RAW"."ORDERS"`
	parser := startParser(t)
	for exists, want := range map[bool]string{
		true:  `SELECT id FROM "OTHER"."DEV_RAW"."JANE_ORDERS" AS "ORDERS"`,
		false: sql,
	} {
		d := &DevEnvQueryModifier{Dialect: "snowflake", Parser: parser}
		conn := otherDatabaseConnection{summaryConnection{databaseWith("DB")}, exists}
		got, err := d.ModifyForConnection(t.Context(), bothPrefixes, "conn", conn, "", &query.Query{Query: sql})
		require.NoError(t, err)
		assert.Equal(t, want, got.Query)
	}
}

// An asset that ran earlier in the same run is found by later assets, although
// the database summary was fetched before it existed.
func TestRewriteFindsTablesBuiltInTheSameRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		dialect, connectionType string
		assetType               pipeline.AssetType
		query, want             string
	}{
		{"snowflake", "snowflake", pipeline.AssetTypeSnowflakeQuery, `SELECT id FROM "RAW"."ORDERS"`, `SELECT id FROM "DEV_RAW"."JANE_ORDERS" AS "ORDERS"`},
		{"oracle", "oracle", pipeline.AssetTypeOracleQuery, `SELECT id FROM "RAW"."ORDERS"`, `SELECT id FROM "DEV_RAW"."JANE_ORDERS" "ORDERS"`},
		{"bigquery", "google_cloud_platform", pipeline.AssetTypeBigqueryQuery, "SELECT id FROM `db.raw.orders`", "SELECT id FROM `db.dev_raw.jane_orders` AS `orders`"},
		{"postgres", "postgres", pipeline.AssetTypePostgresQuery, `SELECT id FROM "raw"."orders"`, `SELECT id FROM "dev_raw"."jane_orders" AS "orders"`},
	}
	for _, tt := range tests {
		t.Run(tt.dialect, func(t *testing.T) {
			t.Parallel()

			connections := new(mockConnectionFetcher)
			connections.On("GetConnection", "conn").Return(summaryConnection{databaseWith("db")})
			d := &DevEnvQueryModifier{Dialect: tt.dialect, Conn: connections, Parser: startParser(t)}
			p := &pipeline.Pipeline{DefaultConnections: map[string]string{tt.connectionType: "conn"}}
			ctx := context.WithValue(t.Context(), config.EnvironmentContextKey, &config.Environment{SchemaPrefix: "dev_", TablePrefix: "jane_"})

			orders := &pipeline.Asset{Name: "dev_raw.jane_orders", Type: tt.assetType}
			built, err := d.Modify(ctx, p, orders, &query.Query{Query: "SELECT 1 AS id"})
			require.NoError(t, err)
			require.NoError(t, d.RegisterAssetForSchemaCache(ctx, p, orders, built))

			report := &pipeline.Asset{Name: "dev_mart.jane_report", Type: tt.assetType}
			got, err := d.Modify(ctx, p, report, &query.Query{Query: tt.query})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Query)
		})
	}
}
