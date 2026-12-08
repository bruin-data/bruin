package sqlparser

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRenameTablesContractAcrossDialects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, query string
		mapping     map[string]string
		want        string
	}{
		{"one part destination clears qualifiers", "SELECT * FROM prod.raw.orders", map[string]string{"prod.raw.orders": "fixture"}, "SELECT * FROM fixture AS orders"},
		{"two part destination retains catalog", "SELECT * FROM prod.raw.orders", map[string]string{"prod.raw.orders": "dev.replacements"}, "SELECT * FROM prod.dev.replacements AS orders"},
		{"same leaf has no generated alias", "SELECT * FROM raw.orders", map[string]string{"raw.orders": "dev.orders"}, "SELECT * FROM dev.orders"},
		{"explicit alias retained", "SELECT o.id FROM raw.orders o", map[string]string{"raw.orders": "fixture"}, "SELECT o.id FROM fixture o"},
		{"schema match is exact", "SELECT * FROM other.orders", map[string]string{"raw.orders": "fixture"}, "SELECT * FROM other.orders"},
		{"catalog match is exact", "SELECT * FROM prod.raw.orders", map[string]string{"other.raw.orders": "fixture"}, "SELECT * FROM prod.raw.orders"},
		{"leaf mapping matches any schema", "SELECT * FROM raw.orders JOIN archive.orders a ON orders.id=a.id", map[string]string{"orders": "fixture"}, "SELECT * FROM fixture AS orders JOIN fixture a ON orders.id=a.id"},
		{"empty mapping keeps the query as written", "select  * from orders", map[string]string{}, "select  * from orders"},
		{"only names change", "select  o.id\n  -- note\n  from /*+ SeqScan(o) */ raw.orders o where o.id=1;", map[string]string{"raw.orders": "dev.orders"}, "select  o.id\n  -- note\n  from /*+ SeqScan(o) */ dev.orders o where o.id=1;"},
		{"multiple statements", "SELECT * FROM raw.orders; SELECT * FROM raw.orders", map[string]string{"raw.orders": "fixture"}, "SELECT * FROM fixture AS orders; SELECT * FROM fixture AS orders"},
		{"case sensitive matching", "SELECT * FROM Orders JOIN orders ON Orders.id=orders.id", map[string]string{"orders": "new_orders"}, "SELECT * FROM Orders JOIN new_orders AS orders ON Orders.id=orders.id"},
	}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					want := tc.want
					if dialect == "oracle" {
						// Oracle omits AS for table aliases, unlike column aliases.
						want = strings.ReplaceAll(want, " AS ", " ")
					}
					got, err := sharedSQLParser.RenameTables(tc.query, dialect, tc.mapping)
					require.NoError(t, err)
					require.Equal(t, want, got)
				})
			}
		})
	}
}

func TestRenameTablesContractPlatformFeatures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, dialect, query string
		mapping              map[string]string
		want                 string
	}{
		{"qualified columns collapse to leaf", "postgres", "SELECT prod.raw.orders.amount, raw.orders.id FROM prod.raw.orders", map[string]string{"prod.raw.orders": "fixture"}, "SELECT orders.amount, orders.id FROM fixture AS orders"},
		{"cte references are not exempt", "postgres", "WITH orders AS (SELECT * FROM raw.orders) SELECT * FROM orders", map[string]string{"orders": "fixture"}, "WITH orders AS (SELECT * FROM fixture AS orders) SELECT * FROM fixture AS orders"},
		// BigQuery quoted paths currently lose the destination schema. This is
		// deliberately not repaired by normalizing the expected SQL through the engine.
		{"quoted three part path quirk", "bigquery", "SELECT * FROM `proj.raw.orders`", map[string]string{"proj.raw.orders": "dev.backup"}, "SELECT * FROM `proj.backup` AS orders"},
		{"quoted spaces", "postgres", `SELECT * FROM "raw"."Order Details" o`, map[string]string{"raw.Order Details": "dev.Order Copy"}, `SELECT * FROM dev."Order Copy" o`},
		{"generated alias is not quoted", "tsql", "SELECT * FROM [db].[dbo].[Order Details] WITH (NOLOCK)", map[string]string{"db.dbo.Order Details": "fixture"}, "SELECT * FROM [fixture] AS Order Details WITH (NOLOCK)"},
		{"write targets", "postgres", "INSERT INTO output SELECT * FROM input; DELETE FROM output WHERE id=1", map[string]string{"output": "new_output", "input": "fixture"}, "INSERT INTO new_output SELECT * FROM fixture AS input; DELETE FROM new_output WHERE id=1"},
		{"literals and comments untouched", "postgres", "SELECT 'orders' AS s /* orders */ FROM orders", map[string]string{"orders": "fixture"}, "SELECT 'orders' AS s /* orders */ FROM fixture AS orders"},
		// Mapping keys are sorted; mappings are then applied sequentially,
		// so a -> b -> c is a cascade, not a simultaneous replacement.
		{"cascading mappings", "postgres", "SELECT * FROM a JOIN b ON a.id=b.id", map[string]string{"a": "b", "b": "c"}, "SELECT * FROM c AS a JOIN c AS b ON a.id=b.id"},
		{"lexical order masks longest match", "postgres", "SELECT * FROM z.s.t", map[string]string{"t": "leaf", "z.s.t": "catalog"}, "SELECT * FROM leaf AS t"},
		// Mapping keys are applied in sorted order, so later replacements can
		// rewrite the output of earlier ones rather than matching the input once.
		{"overlapping leaf schema catalog priority", "postgres", "SELECT * FROM cat.s.t", map[string]string{"t": "leaf", "s.t": "schema", "cat.s.t": "catalog"}, "SELECT * FROM catalog AS t"},
		{"reverse cycle cascades", "postgres", "SELECT * FROM a", map[string]string{"a": "b", "b": "a"}, "SELECT * FROM a AS a"},
		// Although c maps to b and b maps to a, sorted key application visits b
		// before c, so the newly produced b is not revisited.
		{"reverse mapping chain follows lexical order", "postgres", "SELECT * FROM c", map[string]string{"b": "a", "c": "b"}, "SELECT * FROM b AS c"},
		{"same leaf distinct scopes collapse qualifiers", "postgres", "SELECT * FROM s1.t JOIN s2.t ON s1.t.id=s2.t.id", map[string]string{"s1.t": "x", "s2.t": "y"}, "SELECT * FROM x AS t JOIN y AS t ON t.id=t.id"},
		{"unmatched qualifier is rewritten", "postgres", "SELECT raw.orders.id FROM elsewhere", map[string]string{"raw.orders": "fixture"}, "SELECT orders.id FROM elsewhere"},
		// Destination parsing currently double-quotes the final quoted component.
		{"quoted destination identifiers quirk", "postgres", "SELECT * FROM src", map[string]string{"src": `"Odd Schema"."Odd Table"`}, `SELECT * FROM "Odd Schema".""Odd Table"" AS src`},
		{"stage source is treated as table", "snowflake", "SELECT * FROM @mystage/path", map[string]string{"@mystage/path": "fixture"}, "SELECT * FROM fixture AS @mystage/path"},
		{"table function source is not renamed", "snowflake", "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 3))", map[string]string{"GENERATOR": "fixture"}, "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 3))"},
		{"unnest", "bigquery", "SELECT e.id, x FROM `p.raw.events` e, UNNEST(e.items) x", map[string]string{"p.raw.events": "fixture"}, "SELECT e.id, x FROM `fixture` e, UNNEST(e.items) x"},
		{"flatten", "snowflake", "SELECT f.value FROM raw.events e, LATERAL FLATTEN(input => e.payload) f", map[string]string{"raw.events": "fixture"}, "SELECT f.value FROM fixture e, LATERAL FLATTEN(input => e.payload) f"},
		{"final prewhere", "clickhouse", "SELECT * FROM db.events FINAL PREWHERE active=1", map[string]string{"db.events": "fixture"}, "SELECT * FROM fixture AS events FINAL PREWHERE active=1"},
		{"lateral view", "spark", "SELECT x FROM events LATERAL VIEW explode(items) AS x", map[string]string{"events": "fixture"}, "SELECT x FROM fixture AS events LATERAL VIEW explode(items) AS x"},
		{"delta version", "databricks", "SELECT * FROM catalog.raw.events VERSION AS OF 7", map[string]string{"catalog.raw.events": "fixture"}, "SELECT * FROM fixture VERSION AS OF 7 AS events"},
		{"unnest", "trino", "SELECT item FROM events CROSS JOIN UNNEST(items) AS u(item)", map[string]string{"events": "fixture"}, "SELECT item FROM fixture AS events CROSS JOIN UNNEST(items) AS u(item)"},
		{"index hints", "mysql", "SELECT * FROM orders USE INDEX (ix_id)", map[string]string{"orders": "fixture"}, "SELECT * FROM fixture AS orders USE INDEX (ix_id)"},
		{"bitmap", "doris", "SELECT BITMAP_COUNT(users) AS n FROM metrics", map[string]string{"metrics": "fixture"}, "SELECT BITMAP_COUNT(users) AS n FROM fixture AS metrics"},
		{"array", "starrocks", "SELECT ARRAY_LENGTH(tags) AS n FROM metrics", map[string]string{"metrics": "fixture"}, "SELECT ARRAY_LENGTH(tags) AS n FROM fixture AS metrics"},
		// The query is kept as written, so T-SQL derived tables get no generated column aliases.
		{"derived table columns keep their case", "fabric", "WITH a AS (SELECT MixedCase FROM dbo.orders) SELECT * FROM a", map[string]string{"dbo.orders": "fixture"}, "WITH a AS (SELECT MixedCase FROM fixture AS orders) SELECT * FROM a"},
		{"derived table columns keep their case", "tsql", "WITH a AS (SELECT MixedCase FROM dbo.orders) SELECT * FROM a", map[string]string{"dbo.orders": "fixture"}, "WITH a AS (SELECT MixedCase FROM fixture AS orders) SELECT * FROM a"},
		{"explicit alias case is kept", "tsql", "SELECT MixedCase AS mixedcase FROM dbo.t", map[string]string{}, "SELECT MixedCase AS mixedcase FROM dbo.t"},
		{"explicit alias case is kept with prefixed schema", "tsql", "SELECT LEASE_CYCLE as lease_cycle, CAST(ID AS BIGINT) AS cast_id FROM lh_bronze.schema.table", map[string]string{"lh_bronze.schema.table": "prefix_schema.table"}, "SELECT LEASE_CYCLE as lease_cycle, CAST(ID AS BIGINT) AS cast_id FROM lh_bronze.prefix_schema.table"},
		{"subquery columns keep their case", "tsql", "WITH src AS (SELECT CAST(1 AS INT) AS BIN), base AS (SELECT id FROM dbo.numbers), result AS (SELECT base.id FROM base LEFT JOIN (SELECT DISTINCT BIN FROM src) AS lmt ON base.id = lmt.BIN WHERE lmt.BIN IS NULL) SELECT id FROM result", map[string]string{"dbo.numbers": "repro_dbo.numbers"}, "WITH src AS (SELECT CAST(1 AS INT) AS BIN), base AS (SELECT id FROM repro_dbo.numbers), result AS (SELECT base.id FROM base LEFT JOIN (SELECT DISTINCT BIN FROM src) AS lmt ON base.id = lmt.BIN WHERE lmt.BIN IS NULL) SELECT id FROM result"},
	}
	for _, tc := range cases {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, tc.dialect, tc.mapping)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// The dev environment runs the renamed query, so everything but the renamed names must reach
// the platform as written, including syntax the generator can't write back.
func TestRenameTablesKeepsPlatformSyntax(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, dialect, query string
		mapping              map[string]string
		want                 string
	}{
		{"schema options", "bigquery", "CREATE SCHEMA IF NOT EXISTS ds OPTIONS(location='EU');\nCREATE TABLE ds.out AS SELECT * FROM ds.src", map[string]string{"ds.src": "dev_ds.src"}, "CREATE SCHEMA IF NOT EXISTS ds OPTIONS(location='EU');\nCREATE TABLE ds.out AS SELECT * FROM dev_ds.src"},
		{"table function", "bigquery", "CREATE OR REPLACE TABLE FUNCTION ds.tf(x INT64) AS SELECT * FROM ds.src WHERE a = x", map[string]string{"ds.src": "dev_ds.src"}, "CREATE OR REPLACE TABLE FUNCTION ds.tf(x INT64) AS SELECT * FROM dev_ds.src WHERE a = x"},
		{"assert message", "bigquery", "ASSERT (SELECT COUNT(*) FROM ds.src) > 0 AS 'table is empty'", map[string]string{"ds.src": "dev_ds.src"}, "ASSERT (SELECT COUNT(*) FROM dev_ds.src) > 0 AS 'table is empty'"},
		{"external table", "redshift", "CREATE EXTERNAL TABLE spectrum.sales (id INT, amount DECIMAL(10, 2)) PARTITIONED BY (d DATE) STORED AS PARQUET LOCATION 's3://bucket/sales/'", map[string]string{"spectrum.sales": "dev_spectrum.sales"}, "CREATE EXTERNAL TABLE dev_spectrum.sales (id INT, amount DECIMAL(10, 2)) PARTITIONED BY (d DATE) STORED AS PARQUET LOCATION 's3://bucket/sales/'"},
		{"versioned comment", "mysql", "CREATE TABLE db.t2 /*!50100 PARTITION BY HASH (a) PARTITIONS 4 */ AS SELECT * FROM db.src", map[string]string{"db.src": "dev_db.src"}, "CREATE TABLE db.t2 /*!50100 PARTITION BY HASH (a) PARTITIONS 4 */ AS SELECT * FROM dev_db.src"},
		{"row constructors", "mysql", "INSERT INTO db.t VALUES ROW(1, 2), ROW(3, 4)", map[string]string{"db.t": "dev_db.t"}, "INSERT INTO dev_db.t VALUES ROW(1, 2), ROW(3, 4)"},
		{"auto buckets", "doris", `CREATE TABLE db.t2 DISTRIBUTED BY HASH(a) BUCKETS AUTO PROPERTIES ("replication_num" = "1") AS SELECT * FROM db.src`, map[string]string{"db.src": "dev_db.src"}, `CREATE TABLE db.t2 DISTRIBUTED BY HASH(a) BUCKETS AUTO PROPERTIES ("replication_num" = "1") AS SELECT * FROM dev_db.src`},
		{"synapse ctas", "tsql", "CREATE TABLE dbo.t WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS SELECT * FROM dbo.s", map[string]string{"dbo.s": "dev_dbo.s"}, "CREATE TABLE dbo.t WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS SELECT * FROM dev_dbo.s"},
		{"if without block", "tsql", "IF OBJECT_ID('dbo.t') IS NOT NULL DROP TABLE dbo.t; SELECT * INTO dbo.t FROM dbo.s", map[string]string{"dbo.s": "dev_dbo.s"}, "IF OBJECT_ID('dbo.t') IS NOT NULL DROP TABLE dbo.t; SELECT * INTO dbo.t FROM dev_dbo.s"},
		{"unicode identifier", "postgres", `SELECT U&"d\0061t" FROM s.t`, map[string]string{"s.t": "dev_s.t"}, `SELECT U&"d\0061t" FROM dev_s.t`},
		{"hint and line comment", "postgres", "SELECT /*+ SeqScan(t) */ a -- keep\nFROM s.t", map[string]string{"s.t": "dev_s.t"}, "SELECT /*+ SeqScan(t) */ a -- keep\nFROM dev_s.t"},
		{"comment inside a cte", "snowflake", "WITH x AS ( -- note\n  SELECT * FROM raw.t\n)\nSELECT * FROM x", map[string]string{"raw.t": "dev_raw.t"}, "WITH x AS ( -- note\n  SELECT * FROM dev_raw.t\n)\nSELECT * FROM x"},
		// An added alias goes after the clauses the dialect reads before an alias.
		{"alias after version", "databricks", "SELECT * FROM catalog.raw.events VERSION AS OF 7", map[string]string{"catalog.raw.events": "fixture"}, "SELECT * FROM fixture VERSION AS OF 7 AS events"},
		{"alias after time travel", "snowflake", "SELECT * FROM raw.events AT(OFFSET => -60) WHERE x = 1", map[string]string{"raw.events": "fixture"}, "SELECT * FROM fixture AT(OFFSET => -60) AS events WHERE x = 1"},
		{"alias in delete", "doris", "DELETE FROM db.t USING db.s WHERE t.id = s.id", map[string]string{"db.s": "fixture"}, "DELETE FROM db.t USING fixture s WHERE t.id = s.id"},
	}
	for _, tc := range cases {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, tc.dialect, tc.mapping)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// A renamed write target gets no alias, which several dialects reject there; columns that
// name the target are renamed with it. MERGE and DELETE used to fail in some dialects.
func TestRenameTablesWriteTargets(t *testing.T) {
	t.Parallel()
	mapping := map[string]string{"s.tgt": "tgt_fixture", "s.src": "src_fixture"}
	cases := []struct{ name, query, want string }{
		{"merge", "MERGE INTO s.tgt USING s.src x ON tgt.id = x.id WHEN MATCHED THEN UPDATE SET v = x.v", "MERGE INTO tgt_fixture USING src_fixture x ON tgt_fixture.id = x.id WHEN MATCHED THEN UPDATE SET v = x.v"},
		{"delete", "DELETE FROM s.tgt WHERE s.tgt.id IN (SELECT id FROM s.src x)", "DELETE FROM tgt_fixture WHERE tgt_fixture.id IN (SELECT id FROM src_fixture x)"},
		{"update", "UPDATE s.tgt SET v = 1 WHERE tgt.id = 2", "UPDATE tgt_fixture SET v = 1 WHERE tgt_fixture.id = 2"},
		{"insert", "INSERT INTO s.tgt SELECT * FROM s.src x", "INSERT INTO tgt_fixture SELECT * FROM src_fixture x"},
		{"create", "CREATE TABLE s.tgt AS SELECT * FROM s.src x", "CREATE TABLE tgt_fixture AS SELECT * FROM src_fixture x"},
	}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got, err := sharedSQLParser.RenameTables(tc.query, dialect, mapping)
					require.NoError(t, err)
					require.Equal(t, tc.want, got)
				})
			}
		})
	}
	t.Run("qualifier naming another table is kept", func(t *testing.T) {
		t.Parallel()
		got, err := sharedSQLParser.RenameTables("DELETE FROM s.tgt WHERE id IN (SELECT tgt.id FROM s.other tgt)", "postgres", mapping)
		require.NoError(t, err)
		require.Equal(t, "DELETE FROM tgt_fixture WHERE id IN (SELECT tgt.id FROM s.other tgt)", got)
	})
}

func TestRenameTablesContractInvalidInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, query, dialect, errorText string }{
		{"empty", "", "postgres", "'NoneType' object has no attribute 'find_all'"},
		{"comment only", "-- comment", "postgres", "'NoneType' object has no attribute 'find_all'"},
		{"extra separator", "SELECT 1;;", "postgres", "'NoneType' object has no attribute 'find_all'"},
		{"malformed", "SELECT * FROM", "postgres", contractSelectStarFromError},
		{"unknown dialect", "SELECT 1", "not-a-dialect", "Unknown dialect 'not-a-dialect'."},
		// Unlike other operations, RenameTables does not normalize vertica.
		{"vertica alias unsupported", "SELECT 1", "vertica", "Unknown dialect 'vertica'."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, tc.dialect, map[string]string{})
			require.EqualError(t, err, tc.errorText)
			require.Empty(t, got)
		})
	}
	t.Run("nil mapping with table differs from empty mapping", func(t *testing.T) {
		t.Parallel()
		got, err := sharedSQLParser.RenameTables("SELECT * FROM orders", "postgres", nil)
		require.EqualError(t, err, "'NoneType' object has no attribute 'items'")
		require.Empty(t, got)
	})
	t.Run("nil mapping without table succeeds", func(t *testing.T) {
		t.Parallel()
		got, err := sharedSQLParser.RenameTables("SELECT 1", "postgres", nil)
		require.NoError(t, err)
		require.Equal(t, "SELECT 1", got)
	})
}
