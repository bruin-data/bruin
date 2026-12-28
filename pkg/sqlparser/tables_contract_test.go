package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUsedTablesContractAcrossDialects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, query string
		want        []string
	}{
		{"no tables", "SELECT 'FROM fake; JOIN imaginary' AS text", []string{}},
		{"empty", "", []string{}},
		{"comments and separators", "; /* FROM fake */ ; -- JOIN imaginary\n", []string{}},
		{"deduplicated and sorted", "SELECT * FROM z.orders a JOIN a.customers b ON a.id=b.id JOIN z.orders c ON c.id=a.id", []string{"a.customers", "z.orders"}},
		{"all statements", "SELECT * FROM z.orders; SELECT * FROM a.customers;;", []string{"a.customers", "z.orders"}},
		{"cte and qualified namesake", "WITH orders AS (SELECT * FROM raw.orders) SELECT * FROM orders JOIN archive.orders a ON orders.id=a.id", []string{"archive.orders", "raw.orders"}},
		{"unused cte still counts", "WITH unused AS (SELECT * FROM hidden) SELECT * FROM visible", []string{"hidden", "visible"}},
		{"scalar and correlated subqueries", "SELECT (SELECT MAX(amount) FROM prices) FROM orders o WHERE EXISTS (SELECT 1 FROM payments p WHERE p.id=o.id)", []string{"orders", "payments", "prices"}},
		{"set operation", "SELECT id FROM left_rows EXCEPT DISTINCT SELECT id FROM right_rows", []string{"left_rows", "right_rows"}},
		// UsedTables includes write targets, not just tables supplying rows.
		{"ctas includes destination", "CREATE TABLE target_rows AS SELECT * FROM source_rows", []string{"source_rows", "target_rows"}},
		{"insert includes destination", "INSERT INTO target_rows SELECT * FROM source_rows", []string{"source_rows", "target_rows"}},
		{"delete includes destination", "DELETE FROM target_rows WHERE id IN (SELECT id FROM source_rows)", []string{"source_rows", "target_rows"}},
	}
	for _, dialect := range contractDialects {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					got, err := sharedSQLParser.UsedTables(tc.query, dialect)
					require.NoError(t, err)
					require.Equal(t, tc.want, got)
				})
			}
			t.Run("malformed is not an empty dependency set", func(t *testing.T) {
				t.Parallel()
				got, err := sharedSQLParser.UsedTables("SELECT * FROM", dialect)
				require.EqualError(t, err, contractSelectStarFromError)
				require.Nil(t, got)
			})
		})
	}
}

func TestUsedTablesContractPlatformFeatures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, dialect, query string
		want                 []string
	}{
		{"unnest", "bigquery", "SELECT e.id, x.sku FROM `proj.raw.events` e, UNNEST(e.items) x", []string{"proj.raw.events"}},
		{"wildcard", "bigquery", "SELECT * FROM `proj.raw.events_*` WHERE _TABLE_SUFFIX > '20240101'", []string{"proj.raw.events_*"}},
		{"snapshot", "bigquery", "SELECT * FROM `proj.raw.events` FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)", []string{"proj.raw.events"}},
		// BigQuery scripts: every branch and every statement after a block counts.
		{"script if else", "bigquery", "IF x > 1 THEN SELECT * FROM a.t1; ELSEIF x = 0 THEN SELECT * FROM a.t2; ELSE INSERT INTO a.t3 SELECT * FROM a.t4; END IF; SELECT * FROM a.t5", []string{"a.t1", "a.t2", "a.t3", "a.t4", "a.t5"}},
		{"script loop", "bigquery", "LOOP INSERT INTO a.t SELECT * FROM a.s; IF TRUE THEN BREAK; END IF; END LOOP; SELECT * FROM a.u", []string{"a.s", "a.t", "a.u"}},
		{"script exception handler", "bigquery", "BEGIN INSERT INTO a.t SELECT * FROM a.s; EXCEPTION WHEN ERROR THEN INSERT INTO a.log SELECT @@error.message; END", []string{"a.log", "a.s", "a.t"}},
		{"procedure body", "bigquery", "CREATE PROCEDURE a.p() BEGIN DECLARE y INT64; INSERT INTO a.t SELECT * FROM a.s; END; SELECT * FROM a.u", []string{"a.p", "a.s", "a.t", "a.u"}},
		// Function names (or empty names) are currently reported as tables; the
		// string containing the remote SQL is not parsed recursively.
		{"external query function", "bigquery", "SELECT * FROM EXTERNAL_QUERY('proj.us.connection', 'SELECT * FROM remote_table')", []string{"EXTERNAL_QUERY"}},
		{"flatten", "snowflake", "SELECT f.value FROM raw.events e, LATERAL FLATTEN(input => e.payload) f", []string{"raw.events"}},
		{"time travel", "snowflake", "SELECT * FROM raw.events AT (TIMESTAMP => '2024-01-01'::TIMESTAMP)", []string{"raw.events"}},
		{"stage", "snowflake", "SELECT $1 FROM @raw.stage/path (FILE_FORMAT => 'csv')", []string{"@raw.stage/path"}},
		// Snowflake Scripting blocks failed to parse, and SELECT INTO :var made the variable a table.
		{"scripting block", "snowflake", "DECLARE n INT; BEGIN SELECT COUNT(*) INTO :n FROM a.s; IF (n > 0) THEN INSERT INTO a.t SELECT * FROM a.s; END IF; END; SELECT * FROM a.u", []string{"a.s", "a.t", "a.u"}},
		{"scripting exception handler", "snowflake", "BEGIN INSERT INTO a.t SELECT * FROM a.s; EXCEPTION WHEN OTHER THEN INSERT INTO a.log VALUES (:sqlerrm); END", []string{"a.log", "a.s", "a.t"}},
		{"pivot", "snowflake", "SELECT * FROM sales PIVOT(SUM(amount) FOR quarter IN ('Q1','Q2'))", []string{"sales"}},
		// A model is not a table, as with a direct db.models.m!PREDICT call.
		{"model cte", "snowflake", "WITH m AS MODEL db.models.m VERSION v1, src AS (SELECT * FROM raw.orders) SELECT m!PREDICT(INPUT_DATA => {*}) AS p FROM src", []string{"raw.orders"}},
		{"json lateral", "postgres", "SELECT j.value FROM raw.events e CROSS JOIN LATERAL jsonb_array_elements(e.payload) j(value)", []string{"raw.events"}},
		{"generate series empty name", "postgres", "SELECT * FROM generate_series(1, 7) AS n", []string{""}},
		{"only parent", "postgres", "SELECT * FROM ONLY public.parent", []string{"public.parent"}},
		{"recursive self reference excluded", "postgres", "WITH RECURSIVE walk AS (SELECT id FROM nodes UNION ALL SELECT n.id FROM nodes n JOIN walk w ON n.parent=w.id) SELECT * FROM walk", []string{"nodes"}},
		// A CTE is local to the query that defines it, so the outer shadow is a real table.
		{"nested cte does not hide real outer table", "postgres", "SELECT * FROM shadow WHERE EXISTS (WITH shadow AS (SELECT * FROM real_source) SELECT * FROM shadow)", []string{"real_source", "shadow"}},
		{"json table empty name", "mysql", "SELECT jt.id FROM events e, JSON_TABLE(e.payload, '$[*]' COLUMNS(id INT PATH '$.id')) jt", []string{"", "events"}},
		{"partition and index hint", "mysql", "SELECT * FROM orders PARTITION (p2024) USE INDEX (ix_id)", []string{"orders"}},
		{"dual retained", "mysql", "SELECT 1 FROM DUAL", []string{"DUAL"}},
		{"subtract negative", "mysql", "SELECT 1--2 AS x FROM src", []string{"src"}},
		{"control after dashes", "mysql", "SELECT 1--\t2 AS x FROM src\nFROM actual", []string{"actual"}},
		{"postgres unspaced comment", "postgres", "SELECT 1--2 AS x FROM src\nFROM actual", []string{"actual"}},
		{"parquet empty name", "duckdb", "SELECT * FROM read_parquet('data/*.parquet')", []string{""}},
		{"from first", "duckdb", "FROM events SELECT * EXCLUDE(payload)", []string{"events"}},
		{"simplified pivot", "duckdb", "PIVOT sales ON quarter USING SUM(amount) GROUP BY region", []string{"sales"}},
		{"positional join", "duckdb", "SELECT * FROM left_rows POSITIONAL JOIN right_rows", []string{"left_rows", "right_rows"}},
		{"array join", "clickhouse", "SELECT id, x FROM events ARRAY JOIN items AS x", []string{"events"}},
		{"in table", "clickhouse", "SELECT * FROM src WHERE id IN raw.allowed", []string{"raw.allowed", "src"}},
		{"global in table", "clickhouse", "SELECT * FROM src WHERE id GLOBAL IN raw.allowed", []string{"raw.allowed", "src"}},
		{"global not in table", "clickhouse", "SELECT * FROM src WHERE id GLOBAL NOT IN `raw`.`allowed`", []string{"raw.allowed", "src"}},
		{"in tuple", "clickhouse", "SELECT * FROM src WHERE id IN (1, 2)", []string{"src"}},
		{"in array column", "clickhouse", "SELECT * FROM src AS s WHERE id IN s.allowed", []string{"src"}},
		{"final array column", "clickhouse", "SELECT * FROM events FINAL WHERE id IN events.allowed", []string{"events"}},
		{"in scalar alias", "clickhouse", "WITH [1,2] AS allowed SELECT * FROM src WHERE id IN allowed", []string{"src"}},
		{"in subquery", "clickhouse", "SELECT * FROM src WHERE id IN (SELECT id FROM raw.allowed)", []string{"raw.allowed", "src"}},
		{"remote function name", "clickhouse", "SELECT * FROM remote('host', 'db', 'events')", []string{"remote"}},
		{"final prewhere limit by", "clickhouse", "SELECT * FROM db.events FINAL PREWHERE active = 1 LIMIT 1 BY id", []string{"db.events"}},
		{"asof join", "clickhouse", "SELECT * FROM ticks ASOF LEFT JOIN quotes ON ticks.symbol = quotes.symbol AND ticks.ts >= quotes.ts", []string{"quotes", "ticks"}},
		{"lateral view", "spark", "SELECT x FROM events LATERAL VIEW explode(items) AS x", []string{"events"}},
		{"file path", "spark", "SELECT * FROM parquet.`/data/events.parquet`", []string{"parquet./data/events.parquet"}},
		{"delta version", "databricks", "SELECT * FROM catalog.raw.events VERSION AS OF 7", []string{"catalog.raw.events"}},
		{"qualify", "databricks", "SELECT * FROM events QUALIFY ROW_NUMBER() OVER(PARTITION BY id ORDER BY ts DESC)=1", []string{"events"}},
		{"unnest ordinality", "trino", "SELECT * FROM events CROSS JOIN UNNEST(items) WITH ORDINALITY AS u(item, n)", []string{"events"}},
		{"tablesample", "trino", "SELECT * FROM raw.events TABLESAMPLE BERNOULLI (13)", []string{"raw.events"}},
		// Dremio's AT references and CREATE TABLE layout clauses failed to parse as Trino.
		{"dremio branch reference", "dremio", "SELECT * FROM nessie.sch.t AT BRANCH main AS a JOIN nessie.sch.u AT TAG v1 b ON a.id = b.id", []string{"nessie.sch.t", "nessie.sch.u"}},
		{"dremio insert into branch", "dremio", "INSERT INTO nessie.sch.t AT BRANCH dev SELECT * FROM nessie.sch.s AT SNAPSHOT '1'", []string{"nessie.sch.s", "nessie.sch.t"}},
		{"dremio ctas with localsort", "dremio", "CREATE TABLE s.t PARTITION BY (d) LOCALSORT BY (a) AS SELECT * FROM s.src", []string{"s.src", "s.t"}},
		{"partition metadata", "athena", `SELECT * FROM "raw"."events$partitions"`, []string{"raw.events$partitions"}},
		{"unnest ordinality", "athena", "SELECT * FROM events CROSS JOIN UNNEST(items) WITH ORDINALITY AS u(item, n)", []string{"events"}},
		{"super iteration", "redshift", "SELECT e.id, item FROM raw.events e, e.payload.items item", []string{"raw.events"}},
		{"unload is opaque", "redshift", "UNLOAD ('SELECT * FROM orders') TO 's3://bucket/path' IAM_ROLE 'arn:aws:iam::123:role/x'", []string{}},
		{"hierarchy", "oracle", "SELECT id, LEVEL FROM nodes START WITH parent IS NULL CONNECT BY PRIOR id = parent", []string{"nodes"}},
		{"database link", "oracle", "SELECT * FROM orders@warehouse", []string{"orders@warehouse"}},
		{"flashback query", "oracle", "SELECT * FROM orders AS OF TIMESTAMP TO_TIMESTAMP('2024-01-01', 'YYYY-MM-DD')", []string{"orders"}},
		{"temp tables and variables lose sigils", "tsql", "SELECT * FROM #temp JOIN @rows r ON #temp.id=r.id", []string{"rows", "temp"}},
		{"openjson apply", "tsql", "SELECT j.value FROM dbo.events e CROSS APPLY OPENJSON(e.payload) j", []string{"dbo.events"}},
		{"temporal table", "tsql", "SELECT * FROM dbo.events FOR SYSTEM_TIME ALL", []string{"dbo.events"}},
		// TRY ... CATCH lost the tables of the statements that run in it.
		{"try catch", "tsql", "BEGIN TRY INSERT INTO dbo.t SELECT * FROM dbo.s; END TRY BEGIN CATCH INSERT INTO dbo.log SELECT ERROR_MESSAGE(); THROW; END CATCH; SELECT * FROM dbo.u", []string{"dbo.log", "dbo.s", "dbo.t", "dbo.u"}},
		// The last USE applies retroactively, even to references before any USE.
		{"last use wins globally", "tsql", "SELECT * FROM before_use; USE firstdb; SELECT * FROM orders; USE lastdb; SELECT * FROM other..items", []string{"lastdb.dbo.before_use", "lastdb.dbo.orders", "other.dbo.items"}},
		{"brackets and hints", "fabric", "SELECT * FROM [lake].[dbo].[Order Details] WITH (NOLOCK)", []string{"lake.dbo.Order Details"}},
		{"openjson apply", "fabric", "SELECT j.value FROM dbo.events e CROSS APPLY OPENJSON(e.payload) j", []string{"dbo.events"}},
		{"explode split", "doris", "SELECT x FROM events LATERAL VIEW EXPLODE_SPLIT(tags, ',') e AS x", []string{"events"}},
		{"unnest", "starrocks", "SELECT * FROM events, UNNEST(items) AS x", []string{"events"}},
		{"vertica alias", "vertica", "SELECT * FROM ONLY public.parent", []string{"public.parent"}},
		// Vertica's table layout clauses made CREATE TABLE unparsed text under Postgres.
		{"vertica ctas segmented", "vertica", "CREATE TABLE s.t AS SELECT * FROM s.src SEGMENTED BY HASH(a) ALL NODES KSAFE 1", []string{"s.src", "s.t"}},
		{"vertica ctas ordered", "vertica", "CREATE TABLE s.t AS SELECT a FROM s.src JOIN s.u ON src.a = u.a ORDER BY a UNSEGMENTED ALL NODES", []string{"s.src", "s.t", "s.u"}},
		// Vertica's projections, gap filling, event series joins and historical queries were
		// unparsed text or parse errors.
		{"vertica projection", "vertica", "CREATE PROJECTION s.t_p AS SELECT * FROM s.t ORDER BY a SEGMENTED BY HASH(a) ALL NODES", []string{"s.t", "s.t_p"}},
		{"vertica timeseries", "vertica", "SELECT slice_time, TS_FIRST_VALUE(bid) FROM s.ticks TIMESERIES slice_time AS '3 seconds' OVER (PARTITION BY symbol ORDER BY ts)", []string{"s.ticks"}},
		{"vertica event series join", "vertica", "SELECT * FROM s.a JOIN s.b ON a.ts INTERPOLATE PREVIOUS VALUE b.ts", []string{"s.a", "s.b"}},
		{"vertica historical query", "vertica", "AT EPOCH LATEST SELECT * FROM s.t LIMIT 1 OVER (PARTITION BY a ORDER BY b)", []string{"s.t"}},
		{"generic dialect", "", "SELECT * FROM raw.orders", []string{"raw.orders"}},
		// A statement starting with ELSE used to end the script, dropping every statement after it.
		{"statements after a script else", "bigquery", `IF TRUE THEN SELECT 1; ELSE SELECT 2; END IF; SELECT * FROM ds.out`, []string{"ds.out"}},
		{"four part currently loses schema", "bigquery", "SELECT * FROM `a.b.c.d`", []string{"a.b.d"}},
		{"quoted dots and escaped quote", "postgres", `SELECT * FROM "a.b"."c""d"`, []string{`a.b.c"d`}},
		{"escaped backtick", "mysql", "SELECT * FROM `a.b`.`c``d`", []string{"a.b.c`d"}},
		{"as struct union by name", "bigquery", "SELECT AS STRUCT * FROM `p.d.t` UNION ALL BY NAME SELECT AS STRUCT * FROM `p.d.u`", []string{"p.d.t", "p.d.u"}},
		{"as value", "bigquery", "SELECT AS VALUE t FROM `p.d.t` t", []string{"p.d.t"}},
		{"iceberg files metadata", "athena", `SELECT * FROM "db"."events$files"`, []string{"db.events$files"}},
		{"scalar with and columns", "clickhouse", "WITH (SELECT max(x) FROM db.a) AS m SELECT COLUMNS('a.*') FROM db.b", []string{"db.a", "db.b"}},
		{"map expression", "clickhouse", "SELECT map('a', 1)['a'] FROM events", []string{"events"}},
		{"table changes function", "databricks", "SELECT * FROM table_changes('cat.sch.t', 1)", []string{"table_changes"}},
		{"variant", "databricks", "SELECT parse_json(payload)::VARIANT FROM events", []string{"events"}},
		{"merge", "databricks", "MERGE INTO target t USING source s ON t.id=s.id WHEN MATCHED THEN UPDATE SET *", []string{"source", "target"}},
		{"partition map", "doris", "SELECT m['x'] FROM events PARTITION(p1)", []string{"events"}},
		{"insert by name", "duckdb", "INSERT INTO dst BY NAME SELECT * FROM src", []string{"dst", "src"}},
		{"unpivot", "duckdb", "UNPIVOT sales ON jan, feb INTO NAME month VALUE amount", []string{"sales"}},
		{"minus legacy join", "oracle", "SELECT * FROM a, b WHERE a.id = b.id(+) MINUS SELECT * FROM c", []string{"a", "b", "c"}},
		{"match recognize", "oracle", "SELECT * FROM events MATCH_RECOGNIZE (ORDER BY ts MEASURES A.id AS id PATTERN (A) DEFINE A AS A.id > 0)", []string{"events"}},
		{"spectrum super", "redshift", "SELECT e.payload.name FROM spectrum.events e", []string{"spectrum.events"}},
		{"identifier changes loses name", "snowflake", "SELECT * FROM IDENTIFIER('raw.events') CHANGES(INFORMATION => DEFAULT) AT (OFFSET => -1)", []string{""}},
		{"stream table", "snowflake", "SELECT * FROM raw.event_stream", []string{"raw.event_stream"}},
		{"spark generator", "spark", "SELECT * FROM events LATERAL VIEW posexplode(items) p AS pos, item", []string{"events"}},
		{"lambda json", "starrocks", "SELECT array_map(x -> x + 1, items), json_query(payload, '$.x') FROM events", []string{"events"}},
		{"multi array unnest", "trino", "SELECT * FROM events CROSS JOIN UNNEST(a, b) u(x, y)", []string{"events"}},
		// An inline function is local to its statement, so its name is not a table (its body's
		// references are); a created function is reported like any other created object.
		{"inline function", "trino", "WITH FUNCTION f(x bigint) RETURNS bigint RETURN x+1 SELECT * FROM t", []string{"t"}},
		{"inline function reading a table", "trino", "WITH FUNCTION f() RETURNS bigint RETURN (SELECT max(v) FROM lookup) SELECT f() FROM t", []string{"lookup", "t"}},
		{"created function", "trino", "CREATE FUNCTION f(x bigint) RETURNS bigint RETURN x+1", []string{"f"}},
		{"tsql use qualifies", "tsql", "USE db; SELECT * FROM t", []string{"db.dbo.t"}},
		// END closes the block; it used to be read as an alias, giving the table "AS END".
		{"if block without semicolons", "tsql", "IF @x = 1 BEGIN INSERT INTO dbo.t SELECT * FROM dbo.u END ELSE BEGIN DELETE FROM dbo.v END", []string{"dbo.t", "dbo.u", "dbo.v"}},
		{"exec of dynamic sql is not a table", "tsql", "IF NOT EXISTS (SELECT * FROM dbo.t) EXEC('CREATE TABLE dbo.x (a INT)')", []string{"dbo.t"}},
		// Synapse's default CTAS failed to parse as T-SQL, so its dependencies were lost.
		{"ctas with distribution", "synapse", "CREATE TABLE dbo.t WITH (DISTRIBUTION = HASH(a), CLUSTERED COLUMNSTORE INDEX) AS SELECT * FROM dbo.s", []string{"dbo.s", "dbo.t"}},
		{"openrowset files are not tables", "synapse", "SELECT r.a FROM OPENROWSET(BULK 'p/*.csv', FORMAT = 'CSV') WITH (a INT) AS r JOIN dbo.u ON r.a = u.a", []string{"dbo.u"}},
		{"rename object", "synapse", "RENAME OBJECT dbo.t_new TO t", []string{"dbo.t_new", "t"}},
		{"synapse use qualifies", "synapse", "USE db; SELECT * FROM t", []string{"db.dbo.t"}},
		{"fabric use is a table", "fabric", "USE db; SELECT * FROM t", []string{"db", "t"}},
		{"update from output", "tsql", "UPDATE t SET x=s.x FROM dbo.target t JOIN dbo.source s ON t.id=s.id OUTPUT inserted.x", []string{"dbo.source", "dbo.target", "t"}},
		// OUTPUT is a clause keyword, but where a table name is expected it names a table.
		{"output as table name", "tsql", "SELECT * FROM output", []string{"output"}},
		{"table variables and temp script", "tsql", "DECLARE @r TABLE(id INT); SELECT * FROM @r; CREATE TABLE #x(id INT); SELECT * FROM #x", []string{"r", "x"}},
		{"temporary object script", "postgres", "CREATE TEMP TABLE x AS SELECT * FROM src; SELECT * FROM x", []string{"src", "x"}},
		{"cte local to its subquery", "snowflake", "SELECT * FROM t WHERE id IN (WITH t AS (SELECT id FROM src) SELECT id FROM t)", []string{"src", "t"}},
		{"ctas target named like its cte", "postgres", "CREATE TABLE t AS WITH t AS (SELECT * FROM src) SELECT * FROM t", []string{"src", "t"}},
		{"leading cte named like the ctas target", "postgres", "WITH t AS (SELECT * FROM src) CREATE TABLE t AS SELECT * FROM t", []string{"src", "t"}},
	}
	for _, tc := range cases {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			got, err := sharedSQLParser.UsedTables(tc.query, tc.dialect)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, tc := range []struct{ name, query, dialect, errorText string }{
		{"unknown dialect", "SELECT 1", "not-a-dialect", "Unknown dialect 'not-a-dialect'."},
		{"unterminated identifier", "SELECT * FROM `oops", "bigquery", "[SQL005] Unterminated quoted identifier. Line 1, Col: 15.\n  SELECT * FROM `oops"},
		{"except needs qualifier", "SELECT id FROM a EXCEPT SELECT id FROM b", "bigquery", "Expected DISTINCT or ALL for Except. Line 1, Col: 30.\n  SELECT id FROM a EXCEPT SELECT id FROM b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.UsedTables(tc.query, tc.dialect)
			require.EqualError(t, err, tc.errorText)
			require.Nil(t, got)
		})
	}
}
