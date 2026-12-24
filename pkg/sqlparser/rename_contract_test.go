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
		{"explicit alias retained", "SELECT o.id FROM raw.orders o", map[string]string{"raw.orders": "fixture"}, "SELECT o.id FROM fixture AS o"},
		{"schema match is exact", "SELECT * FROM other.orders", map[string]string{"raw.orders": "fixture"}, "SELECT * FROM other.orders"},
		{"catalog match is exact", "SELECT * FROM prod.raw.orders", map[string]string{"other.raw.orders": "fixture"}, "SELECT * FROM prod.raw.orders"},
		{"leaf mapping matches any schema", "SELECT * FROM raw.orders JOIN archive.orders a ON orders.id=a.id", map[string]string{"orders": "fixture"}, "SELECT * FROM fixture AS orders JOIN fixture AS a ON orders.id = a.id"},
		{"empty mapping still formats", "select  * from orders", map[string]string{}, "SELECT * FROM orders"},
		{"multiple statements", "SELECT * FROM raw.orders; SELECT * FROM raw.orders", map[string]string{"raw.orders": "fixture"}, "SELECT * FROM fixture AS orders; SELECT * FROM fixture AS orders"},
		{"case sensitive matching", "SELECT * FROM Orders JOIN orders ON Orders.id=orders.id", map[string]string{"orders": "new_orders"}, "SELECT * FROM Orders JOIN new_orders AS orders ON Orders.id = orders.id"},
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
					if dialect == "redshift" && tc.name == "catalog match is exact" {
						want = `SELECT * FROM prod."raw".orders`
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
		{"in lookup", "clickhouse", "SELECT * FROM src WHERE id IN raw.allowed", map[string]string{"raw.allowed": "test_allowed"}, "SELECT * FROM src WHERE id IN test_allowed"},
		{"qualified columns collapse to leaf", "postgres", "SELECT prod.raw.orders.amount, raw.orders.id FROM prod.raw.orders", map[string]string{"prod.raw.orders": "fixture"}, "SELECT orders.amount, orders.id FROM fixture AS orders"},
		{"cte references are exempt", "postgres", "WITH orders AS (SELECT * FROM raw.orders) SELECT * FROM orders", map[string]string{"orders": "fixture"}, "WITH orders AS (SELECT * FROM fixture AS orders) SELECT * FROM orders"},
		{"cte named like the table it reads", "postgres", "WITH users AS (SELECT * FROM users) SELECT * FROM users", map[string]string{"users": "fixture"}, "WITH users AS (SELECT * FROM fixture AS users) SELECT * FROM users"},
		{"cte reference in another case", "snowflake", "WITH Users AS (SELECT * FROM raw.users) SELECT * FROM users", map[string]string{"users": "fixture"}, "WITH Users AS (SELECT * FROM fixture AS users) SELECT * FROM users"},
		{"recursive cte", "postgres", "WITH RECURSIVE t AS (SELECT id FROM s UNION ALL SELECT id FROM t) SELECT * FROM t", map[string]string{"t": "fixture"}, "WITH RECURSIVE t AS (SELECT id FROM s UNION ALL SELECT id FROM t) SELECT * FROM t"},
		{"quoted three part path", "bigquery", "SELECT * FROM `proj.raw.orders`", map[string]string{"proj.raw.orders": "dev.backup"}, "SELECT * FROM `proj.dev.backup` AS `orders`"},
		{"table before a cte of its name", "postgres", "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM raw.c) SELECT * FROM a JOIN b ON a.id = b.id", map[string]string{"b": "dev.b"}, "WITH a AS (SELECT * FROM dev.b), b AS (SELECT * FROM raw.c) SELECT * FROM a JOIN b ON a.id = b.id"},
		{"forward reference with recursive", "postgres", "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT 1 AS id) SELECT * FROM a", map[string]string{"b": "dev.b"}, "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT 1 AS id) SELECT * FROM a"},
		{"forward reference", "clickhouse", "WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS id) SELECT * FROM a", map[string]string{"b": "dev.b"}, "WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS id) SELECT * FROM a"},
		{"table arguments take no alias", "bigquery", "SELECT * FROM d.f(TABLE d.t, x => TABLE d.t)", map[string]string{"d.t": "fixture"}, "SELECT * FROM d.f(TABLE fixture, x => TABLE fixture)"},
		{"model arguments take no alias", "bigquery", "SELECT * FROM ML.PREDICT(MODEL d.m, TABLE d.t)", map[string]string{"d.t": "fixture", "d.m": "model"}, "SELECT * FROM ML.PREDICT(MODEL model, TABLE fixture)"},
		{"quoted two part path", "bigquery", "SELECT * FROM `raw.orders` o", map[string]string{"raw.orders": "dev.backup"}, "SELECT * FROM `dev.backup` AS o"},
		{"separately quoted path", "bigquery", "SELECT * FROM `my-proj`.`raw`.orders", map[string]string{"my-proj.raw.orders": "my-proj.dev.orders"}, "SELECT * FROM `my-proj`.`dev`.orders"},
		{"unquoted dashed project stays unquoted", "bigquery", "SELECT * FROM my-proj.raw.orders", map[string]string{"my-proj.raw.orders": "my-proj.dev.orders"}, "SELECT * FROM my-proj.dev.orders"},
		{"dashed alias is quoted", "bigquery", "SELECT * FROM raw.my-orders", map[string]string{"raw.my-orders": "raw.backup"}, "SELECT * FROM raw.backup AS `my-orders`"},
		{"quoted spaces", "postgres", `SELECT * FROM "raw"."Order Details" o`, map[string]string{"raw.Order Details": "dev.Order Copy"}, `SELECT * FROM "dev"."Order Copy" AS o`},
		{"generated alias keeps quotes", "tsql", "SELECT * FROM [db].[dbo].[Order Details] WITH (NOLOCK)", map[string]string{"db.dbo.Order Details": "fixture"}, "SELECT * FROM [fixture] AS [Order Details] WITH (NOLOCK)"},
		{"generated alias keeps case", "postgres", `SELECT "Orders".id FROM raw."Orders"`, map[string]string{"raw.Orders": "raw.Copy"}, `SELECT "Orders".id FROM raw."Copy" AS "Orders"`},
		{"quoted schema keeps case", "postgres", `SELECT * FROM "Raw".orders`, map[string]string{"Raw.orders": "Dev.orders"}, `SELECT * FROM "Dev".orders`},
		{"names that only now need quotes get them", "postgres", "SELECT * FROM raw.orders", map[string]string{"raw.orders": "my-dev.orders"}, `SELECT * FROM "my-dev".orders`},
		{"unquoted special characters stay unquoted", "oracle", "SELECT * FROM raw.orders$x o", map[string]string{"raw.orders$x": "raw.dev_orders$x"}, "SELECT * FROM raw.dev_orders$x o"},
		{"merge target", "postgres", "MERGE INTO raw.orders USING src ON orders.id = src.id WHEN MATCHED THEN DELETE", map[string]string{"raw.orders": "raw.dev_orders"}, "MERGE INTO raw.dev_orders AS orders USING src ON orders.id = src.id WHEN MATCHED THEN DELETE"},
		{"write targets", "postgres", "INSERT INTO output SELECT * FROM input; DELETE FROM output WHERE id=1", map[string]string{"output": "new_output", "input": "fixture"}, "INSERT INTO new_output AS output SELECT * FROM fixture AS input; DELETE FROM new_output AS output WHERE id = 1"},
		{"literals and comments untouched", "postgres", "SELECT 'orders' AS s /* orders */ FROM orders", map[string]string{"orders": "fixture"}, "SELECT 'orders' AS s /* orders */ FROM fixture AS orders"},
		// All entries match the original names, so a new name is not renamed again.
		{"chained mappings", "postgres", "SELECT * FROM a JOIN b ON a.id=b.id", map[string]string{"a": "b", "b": "c"}, "SELECT * FROM b AS a JOIN c AS b ON a.id = b.id"},
		{"most qualified entry wins", "postgres", "SELECT * FROM z.s.t", map[string]string{"t": "leaf", "z.s.t": "catalog"}, "SELECT * FROM catalog AS t"},
		{"overlapping leaf schema catalog priority", "postgres", "SELECT * FROM cat.s.t", map[string]string{"t": "leaf", "s.t": "schema", "cat.s.t": "catalog"}, "SELECT * FROM catalog AS t"},
		{"swap", "postgres", "SELECT * FROM a JOIN b", map[string]string{"a": "b", "b": "a"}, "SELECT * FROM b AS a CROSS JOIN a AS b"},
		{"reverse mapping chain", "postgres", "SELECT * FROM c", map[string]string{"b": "a", "c": "b"}, "SELECT * FROM b AS c"},
		{"same leaf distinct scopes collapse qualifiers", "postgres", "SELECT * FROM s1.t JOIN s2.t ON s1.t.id=s2.t.id", map[string]string{"s1.t": "x", "s2.t": "y"}, "SELECT * FROM x AS t JOIN y AS t ON t.id = t.id"},
		{"unmatched qualifier is rewritten", "postgres", "SELECT raw.orders.id FROM elsewhere", map[string]string{"raw.orders": "fixture"}, "SELECT orders.id FROM elsewhere"},
		// Mapped names are plain text: quotes in them are part of the name.
		{"destination names are quoted as needed", "postgres", "SELECT * FROM src", map[string]string{"src": "Odd Schema.Odd Table"}, `SELECT * FROM "Odd Schema"."Odd Table" AS src`},
		{"stage source is treated as table", "snowflake", "SELECT * FROM @mystage/path", map[string]string{"@mystage/path": "fixture"}, "SELECT * FROM fixture AS @mystage/path"},
		{"table function source is not renamed", "snowflake", "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 3))", map[string]string{"GENERATOR": "fixture"}, "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 3))"},
		{"unnest", "bigquery", "SELECT e.id, x FROM `p.raw.events` e, UNNEST(e.items) x", map[string]string{"p.raw.events": "fixture"}, "SELECT e.id, x FROM `fixture` AS e CROSS JOIN UNNEST(e.items) AS x"},
		{"flatten inferred columns", "snowflake", "SELECT f.value FROM raw.events e, LATERAL FLATTEN(input => e.payload) f", map[string]string{"raw.events": "fixture"}, "SELECT f.value FROM fixture AS e, LATERAL FLATTEN(input => e.payload) AS f(SEQ, KEY, PATH, INDEX, VALUE, THIS)"},
		{"final prewhere", "clickhouse", "SELECT * FROM db.events FINAL PREWHERE active=1", map[string]string{"db.events": "fixture"}, "SELECT * FROM fixture AS events FINAL PREWHERE active = 1"},
		{"lateral view", "spark", "SELECT x FROM events LATERAL VIEW explode(items) AS x", map[string]string{"events": "fixture"}, "SELECT x FROM fixture AS events LATERAL VIEW EXPLODE(items) AS x"},
		{"delta version", "databricks", "SELECT * FROM catalog.raw.events VERSION AS OF 7", map[string]string{"catalog.raw.events": "fixture"}, "SELECT * FROM fixture VERSION AS OF 7 AS events"},
		{"unnest", "trino", "SELECT item FROM events CROSS JOIN UNNEST(items) AS u(item)", map[string]string{"events": "fixture"}, "SELECT item FROM fixture AS events CROSS JOIN UNNEST(items) AS u(item)"},
		{"index hints", "mysql", "SELECT * FROM orders USE INDEX (ix_id)", map[string]string{"orders": "fixture"}, "SELECT * FROM fixture AS orders USE INDEX (ix_id)"},
		{"bitmap", "doris", "SELECT BITMAP_COUNT(users) AS n FROM metrics", map[string]string{"metrics": "fixture"}, "SELECT BITMAP_COUNT(users) AS n FROM fixture AS metrics"},
		{"array", "starrocks", "SELECT ARRAY_LENGTH(tags) AS n FROM metrics", map[string]string{"metrics": "fixture"}, "SELECT ARRAY_LENGTH(tags) AS n FROM fixture AS metrics"},
		// RenameTables preserves inferred case for T-SQL, but not Fabric (where
		// ExtractSelect, a different operation, has the case-preservation hook).
		{"inferred column case", "fabric", "WITH a AS (SELECT MixedCase FROM dbo.orders) SELECT * FROM a", map[string]string{"dbo.orders": "fixture"}, "WITH a AS (SELECT MixedCase AS MixedCase FROM fixture AS orders) SELECT * FROM a"},
		{"inferred column case", "tsql", "WITH a AS (SELECT MixedCase FROM dbo.orders) SELECT * FROM a", map[string]string{"dbo.orders": "fixture"}, "WITH a AS (SELECT MixedCase AS MixedCase FROM fixture AS orders) SELECT * FROM a"},
		{"explicit alias case is kept", "tsql", "SELECT MixedCase AS mixedcase FROM dbo.t", map[string]string{}, "SELECT MixedCase AS mixedcase FROM dbo.t"},
		{"explicit alias case is kept in derived table", "tsql", "WITH a AS (SELECT LEASE_CYCLE AS lease_cycle, MixedCase FROM t) SELECT * FROM a", map[string]string{}, "WITH a AS (SELECT LEASE_CYCLE AS lease_cycle, MixedCase AS MixedCase FROM t) SELECT * FROM a"},
		{"explicit alias case is kept with prefixed schema", "tsql", "SELECT LEASE_CYCLE as lease_cycle, CAST(ID AS BIGINT) AS cast_id FROM lh_bronze.schema.table", map[string]string{"lh_bronze.schema.table": "prefix_schema.table"}, "SELECT LEASE_CYCLE AS lease_cycle, CAST(ID AS BIGINT) AS cast_id FROM lh_bronze.prefix_schema.table"},
		{"inferred subquery column case", "tsql", "WITH src AS (SELECT CAST(1 AS INT) AS BIN), base AS (SELECT id FROM dbo.numbers), result AS (SELECT base.id FROM base LEFT JOIN (SELECT DISTINCT BIN FROM src) AS lmt ON base.id = lmt.BIN WHERE lmt.BIN IS NULL) SELECT id FROM result", map[string]string{"dbo.numbers": "repro_dbo.numbers"}, "WITH src AS (SELECT CAST(1 AS INTEGER) AS BIN), base AS (SELECT id AS id FROM repro_dbo.numbers), result AS (SELECT base.id AS id FROM base LEFT JOIN (SELECT DISTINCT BIN AS BIN FROM src) AS lmt ON base.id = lmt.BIN WHERE lmt.BIN IS NULL) SELECT id FROM result"},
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

// Only a table that is read keeps its old name as an alias: most platforms reject one on a table that
// a statement writes to, creates or drops. Columns that name such a table are renamed with it.
func TestRenameTablesWriteTargets(t *testing.T) {
	t.Parallel()
	mapping := map[string]string{"s.tgt": "s.p_tgt", "s.src": "s.p_src"}
	aliasedTargets := map[string]bool{"bigquery": true, "duckdb": true, "postgres": true}
	withoutAs := strings.NewReplacer(" AS x", " x", " AS tgt", " tgt") // some platforms leave AS out
	cases := []struct {
		name, query, want string
		wantAliased       string // on platforms where the target takes an alias
	}{
		{
			"merge", "MERGE INTO s.tgt USING s.src x ON tgt.id = x.id WHEN MATCHED THEN UPDATE SET v = x.v",
			"MERGE INTO s.p_tgt USING s.p_src AS x ON p_tgt.id = x.id WHEN MATCHED THEN UPDATE SET v = x.v",
			"MERGE INTO s.p_tgt AS tgt USING s.p_src AS x ON tgt.id = x.id WHEN MATCHED THEN UPDATE SET v = x.v",
		},
		{
			"delete", "DELETE FROM s.tgt WHERE s.tgt.id IN (SELECT id FROM s.src x)",
			"DELETE FROM s.p_tgt WHERE p_tgt.id IN (SELECT id FROM s.p_src AS x)",
			"DELETE FROM s.p_tgt AS tgt WHERE tgt.id IN (SELECT id FROM s.p_src AS x)",
		},
		{
			// Trino and Athena used to turn this condition into id = id, which is always true.
			"correlated delete", "DELETE FROM s.tgt WHERE id IN (SELECT 1 FROM s.src x WHERE x.id = tgt.id)",
			"DELETE FROM s.p_tgt WHERE id IN (SELECT 1 FROM s.p_src AS x WHERE x.id = p_tgt.id)",
			"DELETE FROM s.p_tgt AS tgt WHERE id IN (SELECT 1 FROM s.p_src AS x WHERE x.id = tgt.id)",
		},
		{
			"update", "UPDATE s.tgt SET v = 1 WHERE tgt.id = 2",
			"UPDATE s.p_tgt SET v = 1 WHERE p_tgt.id = 2",
			"UPDATE s.p_tgt AS tgt SET v = 1 WHERE tgt.id = 2",
		},
		{
			"inner alias with the target's name", "UPDATE s.tgt SET v = 1 WHERE tgt.id IN (SELECT tgt.id FROM s.other tgt)",
			"UPDATE s.p_tgt SET v = 1 WHERE p_tgt.id IN (SELECT tgt.id FROM s.other AS tgt)",
			"UPDATE s.p_tgt AS tgt SET v = 1 WHERE tgt.id IN (SELECT tgt.id FROM s.other AS tgt)",
		},
		{
			"derived table with the target's name", "DELETE FROM s.tgt WHERE id IN (SELECT tgt.id FROM (SELECT id AS id FROM s.src x) tgt)",
			"DELETE FROM s.p_tgt WHERE id IN (SELECT tgt.id FROM (SELECT id AS id FROM s.p_src AS x) AS tgt)",
			"DELETE FROM s.p_tgt AS tgt WHERE id IN (SELECT tgt.id FROM (SELECT id AS id FROM s.p_src AS x) AS tgt)",
		},
		{"insert", "INSERT INTO s.tgt SELECT * FROM s.src x", "INSERT INTO s.p_tgt SELECT * FROM s.p_src AS x", ""},
		{"insert columns", "INSERT INTO s.tgt (id) SELECT id FROM s.src x", "INSERT INTO s.p_tgt (id) SELECT id FROM s.p_src AS x", ""},
		{"insert reads a struct with the target's name", "INSERT INTO s.tgt SELECT tgt.id FROM s.src x", "INSERT INTO s.p_tgt SELECT tgt.id FROM s.p_src AS x", ""},
		{"insert reads its target", "INSERT INTO s.tgt SELECT tgt.id FROM s.tgt", "INSERT INTO s.p_tgt SELECT tgt.id FROM s.p_tgt AS tgt", ""},
		{"create", "CREATE TABLE s.tgt AS SELECT * FROM s.src x", "CREATE TABLE s.p_tgt AS SELECT * FROM s.p_src AS x", ""},
		{"drop", "DROP TABLE IF EXISTS s.tgt", "DROP TABLE IF EXISTS s.p_tgt", ""},
		{"truncate", "TRUNCATE TABLE s.tgt", "TRUNCATE TABLE s.p_tgt", ""},
	}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					want := tc.want
					if aliasedTargets[dialect] && tc.wantAliased != "" {
						want = tc.wantAliased
					}
					if (dialect == "duckdb" || dialect == "postgres") && strings.HasPrefix(tc.name, "insert") {
						want = strings.Replace(want, "INTO s.p_tgt", "INTO s.p_tgt AS tgt", 1)
					}
					if dialect == "tsql" && tc.name == "create" {
						want = "SELECT * INTO s.p_tgt FROM (SELECT * FROM s.p_src AS x) AS temp"
					}
					got, err := sharedSQLParser.RenameTables(tc.query, dialect, mapping)
					require.NoError(t, err)
					require.Equal(t, withoutAs.Replace(want), withoutAs.Replace(got))
				})
			}
		})
	}

	for _, tc := range []struct {
		name, dialect, query string
		mapping              map[string]string
		want                 string
	}{
		{"target in another case", "snowflake", "UPDATE s.tgt SET v = 1 WHERE TGT.id = 2", mapping, "UPDATE s.p_tgt SET v = 1 WHERE p_tgt.id = 2"},
		{"quoted name in another case", "snowflake", `UPDATE s.tgt SET v = 1 WHERE "tgt".id = 2`, mapping, `UPDATE s.p_tgt SET v = 1 WHERE "tgt".id = 2`},
		{"conflict clause", "postgres", "INSERT INTO s.tgt (id) SELECT id FROM s.src ON CONFLICT (id) DO UPDATE SET v = tgt.v + 1", mapping, "INSERT INTO s.p_tgt AS tgt (id) SELECT id FROM s.p_src AS src ON CONFLICT(id) DO UPDATE SET v = tgt.v + 1"},
		{"conflict clause", "mysql", "INSERT INTO s.tgt (id) SELECT id FROM s.src ON DUPLICATE KEY UPDATE v = tgt.v + 1", mapping, "INSERT INTO s.p_tgt (id) SELECT id FROM s.p_src AS src ON DUPLICATE KEY UPDATE v = p_tgt.v + 1"},
		{"insert returns the row", "duckdb", "INSERT INTO s.tgt (id) VALUES (1) RETURNING tgt", mapping, "INSERT INTO s.p_tgt AS tgt (id) VALUES (1) RETURNING tgt"},
		{"insert returns the row", "postgres", "INSERT INTO s.tgt (id) VALUES (1) RETURNING tgt", mapping, "INSERT INTO s.p_tgt AS tgt (id) VALUES (1) RETURNING tgt"},
		{"update returns the row", "duckdb", "UPDATE s.tgt SET v = 1 RETURNING tgt", mapping, "UPDATE s.p_tgt AS tgt SET v = 1 RETURNING tgt"},
		{"cte reads the target", "snowflake", "WITH c AS (SELECT tgt.id FROM s.tgt) DELETE FROM s.tgt WHERE tgt.id IN (SELECT id FROM c)", mapping, "WITH c AS (SELECT tgt.id FROM s.p_tgt AS tgt) DELETE FROM s.p_tgt WHERE p_tgt.id IN (SELECT id FROM c)"},
		{"array of the target", "bigquery", "UPDATE s.tgt SET v = 1 WHERE EXISTS (SELECT 1 FROM tgt.items i WHERE i.x = 1)", mapping, "UPDATE s.p_tgt AS tgt SET v = 1 WHERE EXISTS(SELECT 1 FROM tgt.items AS i WHERE i.x = 1)"},
		{"delete from joined tables", "mysql", "DELETE tgt FROM s.tgt JOIN s.src x ON tgt.id = x.id", mapping, "DELETE tgt FROM s.p_tgt AS tgt JOIN s.p_src AS x ON tgt.id = x.id"},
		{"qualified delete from joined tables", "mysql", "DELETE s.tgt FROM s.tgt JOIN s.src x ON tgt.id = x.id", mapping, "DELETE tgt FROM s.p_tgt AS tgt JOIN s.p_src AS x ON tgt.id = x.id"},
		{"qualified delete with a new schema", "mysql", "DELETE s.tgt FROM s.tgt JOIN s.src x ON tgt.id = x.id", map[string]string{"s.tgt": "dev_s.tgt"}, "DELETE dev_s.tgt FROM dev_s.tgt JOIN s.src AS x ON tgt.id = x.id"},
		{"unqualified delete from joined tables", "mysql", "DELETE tgt FROM tgt JOIN src x ON tgt.id = x.id", map[string]string{"tgt": "p_tgt"}, "DELETE tgt FROM p_tgt AS tgt JOIN src AS x ON tgt.id = x.id"},
		{"update joined tables", "mysql", "UPDATE s.tgt JOIN s.src ON tgt.id = src.id SET tgt.v = src.v", mapping, "UPDATE s.p_tgt JOIN s.p_src AS src ON p_tgt.id = src.id SET p_tgt.v = src.v"},
		{"update names a source", "tsql", "UPDATE tgt SET v = src.v FROM s.tgt JOIN s.src ON tgt.id = src.id", mapping, "UPDATE tgt SET v = src.v FROM s.p_tgt AS tgt JOIN s.p_src AS src ON tgt.id = src.id"},
		{"join hint", "spark", "SELECT /*+ BROADCAST(tgt) */ * FROM tgt JOIN src ON tgt.id = src.id", map[string]string{"tgt": "p_tgt"}, "SELECT /*+ BROADCAST(tgt) */ * FROM p_tgt AS tgt JOIN src ON tgt.id = src.id"},
		{"row lock", "postgres", "SELECT * FROM tgt FOR UPDATE OF tgt", map[string]string{"tgt": "p_tgt"}, "SELECT * FROM p_tgt AS tgt FOR UPDATE OF tgt"},
		{"alter", "snowflake", "ALTER TABLE s.tgt ADD COLUMN x INT", mapping, "ALTER TABLE s.p_tgt ADD x INT"},
		{"copy", "snowflake", "COPY INTO s.tgt FROM @stage", mapping, "COPY INTO s.p_tgt FROM @stage"},
		{"clone", "snowflake", "CREATE TABLE s.new CLONE s.tgt", mapping, "CREATE TABLE s.new CLONE s.p_tgt"},
	} {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, tc.dialect, tc.mapping)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRenameTablesContractInvalidInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, query, dialect, errorText string }{
		{"malformed", "SELECT * FROM", "postgres", contractSelectStarFromError},
		{"unknown dialect", "SELECT 1", "not-a-dialect", "Unknown dialect 'not-a-dialect'."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, tc.dialect, map[string]string{})
			require.EqualError(t, err, tc.errorText)
			require.Empty(t, got)
		})
	}
	for _, tc := range []struct{ name, query, want string }{
		{"empty", "", ""},
		{"comment only", "-- comment", "-- comment"},
		{"extra separator", "SELECT * FROM a;;", "SELECT * FROM b AS a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.RenameTables(tc.query, "postgres", map[string]string{"a": "b"})
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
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
