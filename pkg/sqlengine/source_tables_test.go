package sqlengine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceTables(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dialect, query string
		want                 []string
	}{
		{"nested CTE shadows only inside its query", "postgres", `
			SELECT * FROM shadow WHERE EXISTS (
				WITH Shadow AS (SELECT * FROM raw.events)
				SELECT 1 FROM SHADOW JOIN raw.shadow s ON true
			)`, []string{"raw.events", "raw.shadow", "shadow"}},
		{"nonrecursive CTE reads its physical namesake", "postgres", `
			WITH events AS (SELECT * FROM events), next_cte AS (SELECT * FROM events)
			SELECT * FROM next_cte`, []string{"events"}},
		{"recursive CTE, union, repeated and correlated reads", "postgres", `
			WITH RECURSIVE walk AS (
				SELECT id FROM nodes UNION ALL SELECT n.id FROM nodes n JOIN walk ON n.parent = walk.id
			) SELECT id FROM walk WHERE EXISTS (SELECT 1 FROM allowed a WHERE a.id = walk.id)
			UNION ALL SELECT id FROM archived`, []string{"allowed", "archived", "nodes"}},
		{"script-local table only shadows subsequent reads", "duckdb", `
			SELECT * FROM scratch;
			CREATE TEMP TABLE scratch AS SELECT * FROM raw.events;
			CREATE TEMP VIEW tmp AS SELECT * FROM scratch;
			INSERT INTO results(id) SELECT id FROM tmp;
			DROP VIEW tmp; SELECT * FROM tmp`, []string{"raw.events", "scratch", "tmp"}},
		{"renamed script-local table shadows later reads", "duckdb", `
			CREATE TEMP TABLE scratch AS SELECT * FROM raw;
			ALTER TABLE scratch RENAME TO stage;
			SELECT * FROM stage JOIN scratch ON true`, []string{"raw", "scratch"}},
		{"renamed qualified table keeps its schema", "postgres", `
			CREATE TABLE work.scratch AS SELECT * FROM raw;
			ALTER TABLE work.scratch RENAME TO stage;
			SELECT * FROM work.stage JOIN stage ON true`, []string{"raw", "stage"}},
		{"update and delete sources", "postgres", `
			UPDATE dst SET id = s.id FROM changes s;
			DELETE FROM dst USING removed r WHERE dst.id = r.id`, []string{"changes", "removed"}},
		{"mysql delete joined target", "mysql", "DELETE d FROM staging.removals r JOIN customers d ON d.id = r.id", []string{"staging.removals"}},
		{"mysql delete leading target", "mysql", "DELETE d FROM customers d JOIN staging.removals r ON d.id = r.id", []string{"staging.removals"}},
		{"mysql delete multiple targets", "mysql", "DELETE d, e FROM staging.removals r JOIN customers d ON d.id = r.id JOIN emails e ON e.id = d.id", []string{"staging.removals"}},
		{"mysql delete using", "mysql", "DELETE FROM d USING staging.removals r JOIN customers d ON d.id = r.id", []string{"staging.removals"}},
		{"mysql delete qualified target", "mysql", "DELETE live.customers FROM old.customers JOIN live.customers ON live.customers.id = old.customers.id", []string{"old.customers"}},
		{"mysql delete nested read", "mysql", "DELETE d FROM customers d JOIN (SELECT * FROM staging.removals d) r ON d.id = r.id", []string{"staging.removals"}},
		{"merge source", "snowflake", `MERGE INTO dst USING
			(SELECT id FROM staged QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 1) s
			ON dst.id = s.id WHEN MATCHED THEN DELETE`, []string{"staged"}},
		{"read intermediate results", "postgres", "CREATE TEMP TABLE tmp AS SELECT * FROM raw.events; SELECT * INTO stage FROM tmp; SELECT * FROM stage JOIN allowed ON true", []string{"allowed", "raw.events"}},
		{"BigQuery session temp name", "bigquery", "CREATE TEMP TABLE tmp AS SELECT * FROM src; SELECT * FROM _SESSION.tmp", []string{"src"}},
		{"BigQuery model table input", "bigquery", "SELECT * FROM ML.PREDICT(MODEL ds.model, TABLE ds.features)", []string{"ds.features"}},
		{"BigQuery vector table inputs", "bigquery", "SELECT * FROM VECTOR_SEARCH(TABLE ds.base, 'embedding', TABLE ds.queries)", []string{"ds.base", "ds.queries"}},
		{"BigQuery local table in block", "bigquery", "BEGIN CREATE TEMP TABLE stage AS SELECT * FROM raw; SELECT * FROM stage; END;", []string{"raw"}},
		{"nested blocks share local tables in order", "bigquery", `
			BEGIN
				CREATE TEMP TABLE stage AS SELECT * FROM raw;
				BEGIN
					CREATE TEMP TABLE subtotal AS SELECT * FROM stage;
					DROP TABLE stage;
				END;
				SELECT * FROM stage;
			END;
			SELECT * FROM subtotal`, []string{"raw", "stage"}},
		{"conditional branches have independent local tables", "bigquery", `
			IF EXISTS (SELECT 1 FROM flags) THEN
				CREATE TEMP TABLE stage AS SELECT * FROM raw;
				SELECT * FROM stage;
				CREATE TEMP TABLE optional_table AS SELECT * FROM stage;
			ELSE
				SELECT * FROM optional_table;
			END IF;`, []string{"flags", "optional_table", "raw"}},
		{"both branches create the local table", "bigquery", `
			IF EXISTS (SELECT 1 FROM flags) THEN
				CREATE TEMP TABLE stage AS SELECT * FROM raw;
			ELSE
				CREATE TEMP TABLE stage AS SELECT * FROM fallback;
			END IF;
			SELECT * FROM stage`, []string{"fallback", "flags", "raw"}},
		{"conditional drop exposes a physical table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT * FROM raw;
			IF EXISTS (SELECT 1 FROM flags) THEN DROP TABLE stage; END IF;
			SELECT * FROM stage`, []string{"flags", "raw", "stage"}},
		{"exception handler reads", "bigquery", `
			BEGIN
				CREATE TEMP TABLE stage AS SELECT * FROM raw;
				SELECT * FROM stage;
			EXCEPTION WHEN ERROR THEN
				SELECT * FROM fallback;
			END;`, []string{"fallback", "raw"}},
		{"handled block drop exposes a physical table", "bigquery", `
			BEGIN CREATE TEMP TABLE stage AS SELECT 1; END;
			BEGIN DROP TABLE stage; EXCEPTION WHEN ERROR THEN SELECT 1; END;
			SELECT * FROM stage`, []string{"stage"}},
		{"handler reads after a dropped table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			BEGIN DROP TABLE stage; SELECT 1/0; EXCEPTION WHEN ERROR THEN SELECT * FROM stage; END`, []string{"stage"}},
		{"handler drop exposes a physical table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			BEGIN SELECT 1; EXCEPTION WHEN ERROR THEN DROP TABLE stage; END;
			SELECT * FROM stage`, []string{"stage"}},
		{"untouched table stays local after a handled block", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT * FROM raw;
			BEGIN SELECT 1; EXCEPTION WHEN ERROR THEN SELECT 2; END;
			SELECT * FROM stage`, []string{"raw"}},
		{"loop drop exposes a physical table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE TRUE DO DROP TABLE stage; BREAK; END WHILE;
			SELECT * FROM stage`, []string{"stage"}},
		{"loop create stays non-local", "bigquery", `
			LOOP CREATE TEMP TABLE stage AS SELECT 1; BREAK; END LOOP;
			SELECT * FROM stage`, []string{"stage"}},
		{"loop recreating a table keeps it local", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE flag DO DROP TABLE stage; CREATE TEMP TABLE stage AS SELECT 1; END WHILE;
			SELECT * FROM stage`, nil},
		{"break between drop and create exposes a physical table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE flag DO DROP TABLE stage; IF done THEN BREAK; END IF; CREATE TEMP TABLE stage AS SELECT 1; END WHILE;
			SELECT * FROM stage`, []string{"stage"}},
		{"later iteration reads a dropped table", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE flag DO SELECT * FROM stage; DROP TABLE stage; END WHILE`, []string{"stage"}},
		{"labeled leave exits the outer loop", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			outer: LOOP
				LOOP DROP TABLE stage; LEAVE outer; END LOOP;
				CREATE TEMP TABLE stage AS SELECT 1;
				BREAK;
			END LOOP;
			SELECT * FROM stage`, []string{"stage"}},
		{"tsql break between drop and create", "tsql", `
			SELECT * INTO stage FROM a;
			WHILE 1=1 BEGIN DROP TABLE stage; IF @done = 1 BREAK; SELECT * INTO stage FROM a; END;
			SELECT * FROM stage`, []string{"a", "stage"}},
		{"break before another iteration keeps a read local", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE TRUE DO SELECT * FROM stage; DROP TABLE stage; BREAK; END WHILE`, nil},
		{"continue starts another iteration", "bigquery", `
			CREATE TEMP TABLE stage AS SELECT 1;
			WHILE flag DO SELECT * FROM stage; DROP TABLE stage; CONTINUE; END WHILE`, []string{"stage"}},
		{"conditional break keeps the other path", "bigquery", `
			WHILE flag DO
				IF done THEN BREAK; ELSE CREATE TEMP TABLE stage AS SELECT 1; END IF;
				SELECT * FROM stage;
			END WHILE`, nil},
		{"tsql break before another iteration", "tsql", `
			SELECT * INTO stage FROM a;
			WHILE 1=1 BEGIN SELECT * FROM stage; DROP TABLE stage; BREAK; END;`, []string{"a"}},
		{"return reads its expression", "snowflake", "BEGIN RETURN (SELECT COUNT(*) FROM raw.orders); END;", []string{"raw.orders"}},
		{"bigquery return ends the script", "bigquery", "SELECT * FROM a; RETURN;", []string{"a"}},
		{"tsql while drop exposes a physical table", "tsql", `
			SELECT * INTO stage FROM a;
			WHILE 1=1 BEGIN DROP TABLE stage; BREAK; END;
			SELECT * FROM stage`, []string{"a", "stage"}},
		{"tsql catch drop exposes a physical table", "tsql", `
			SELECT * INTO stage FROM a;
			BEGIN TRY DROP TABLE stage; END TRY BEGIN CATCH SELECT 1; END CATCH;
			SELECT * FROM stage`, []string{"a", "stage"}},
		{"copy to versus from", "postgres", "COPY src TO '/tmp/out'; COPY dst FROM '/tmp/in'", []string{"src"}},
		{"copy with columns", "duckdb", "COPY raw.orders (id) TO 'orders.csv'; COPY dst (id) FROM 'input.csv'", []string{"raw.orders"}},
		{"snowflake unload and load", "snowflake", "COPY INTO @stage FROM raw.orders; COPY INTO dst FROM @stage", []string{"raw.orders"}},
		{"summarize table", "duckdb", "SUMMARIZE raw.orders", []string{"raw.orders"}},
		{"describe as table", "duckdb", "SELECT * FROM (DESCRIBE raw.products)", []string{"raw.products"}},
		{"direct merge source", "snowflake", "MERGE INTO dst USING staged ON dst.id = staged.id WHEN MATCHED THEN DELETE", []string{"staged"}},
		{
			"quoted tables and table functions", "bigquery",
			"SELECT * FROM `proj.raw.events` e, UNNEST(e.items) i UNION ALL SELECT * FROM EXTERNAL_QUERY('conn','SELECT * FROM hidden')",
			[]string{"proj.raw.events"},
		},
		{"local and parameter tables", "tsql", "SELECT * INTO #intermediate FROM dbo.source; SELECT * FROM #intermediate JOIN @rows r ON 1=1 JOIN ##shared ON 1=1", []string{"dbo.source"}},
		{"USE is statement scoped", "tsql", "SELECT * FROM a; USE db1; SELECT * FROM b; USE db2; SELECT * FROM sales.c JOIN other..d ON 1=1", []string{"a", "db1.dbo.b", "db2.sales.c", "other.dbo.d"}},
		{"literals, comments and table function names", "duckdb", "SELECT 'FROM a' FROM read_parquet('b') /* JOIN c */", nil},
		{"BigQuery recursive forward CTE", "bigquery", "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT * FROM src) SELECT * FROM a", []string{"src"}},
		{"Snowflake implicit recursion", "snowflake", "WITH walk(id) AS (SELECT id FROM nodes UNION ALL SELECT w.id FROM walk w JOIN edges e ON w.id=e.id) SELECT * FROM walk", []string{"edges", "nodes"}},
		{"Snowflake clone source", "snowflake", "CREATE TABLE new_orders CLONE old_orders", []string{"old_orders"}},
		{"lateral with correlated nested query", "postgres", "SELECT * FROM customer c CROSS JOIN LATERAL (SELECT * FROM orders o WHERE o.customer_id=c.id ORDER BY o.ts LIMIT 1) recent", []string{"customer", "orders"}},
		{"four-part quoted reference", "bigquery", "SELECT * FROM `a.b.c.d`", []string{"a.b.c.d"}},
		{"postgres table shorthand", "postgres", "TABLE raw.orders UNION ALL TABLE orders; INSERT INTO dst TABLE input", []string{"input", "orders", "raw.orders"}},
		{"postgres wrapped table query", "postgres", "SELECT * FROM (TABLE raw.orders) q JOIN table AS t ON true", []string{"raw.orders", "table"}},
		{"postgres only parenthesized table", "postgres", "SELECT * FROM (TABLE ONLY (raw.orders)) AS q", []string{"raw.orders"}},
		{"clickhouse in table operands", "clickhouse", "WITH allowed AS (SELECT id FROM src) SELECT * FROM raw WHERE a GLOBAL IN sales.allowed AND b IN allowlist AND c IN allowed", []string{"allowlist", "raw", "sales.allowed", "src"}},
		{"clickhouse create as table", "clickhouse", "CREATE TABLE archive.orders AS raw.orders", []string{"raw.orders"}},
		{"duckdb quoted table", "duckdb", "SELECT * FROM 'orders'", []string{"orders"}},
		{"duckdb file scan after unicode", "duckdb", `SELECT '🦆' FROM 'orders.csv' JOIN "actual.csv" ON true`, []string{"actual.csv"}},
		{"case-sensitive CTE", "postgres", `WITH "Orders" AS (SELECT 1) SELECT * FROM orders JOIN "Orders" ON true`, []string{"orders"}},
		{"case-sensitive temp table", "postgres", `CREATE TEMP TABLE "Orders"(id int); SELECT * FROM orders JOIN "Orders" USING(id)`, []string{"orders"}},
		{"linked server after USE", "tsql", "USE localdb; SELECT * FROM srv.db.sales.t JOIN srv.db..u ON 1=1", []string{"srv.db.dbo.u", "srv.db.sales.t"}},
		{"parenthesized merge source", "tsql", "MERGE dst USING (src) AS s ON dst.id=s.id WHEN MATCHED THEN DELETE;", []string{"src"}},
		{"qualified session temp table", "bigquery", "CREATE TEMP TABLE _SESSION.tmp AS SELECT * FROM raw.src; SELECT * FROM tmp; DROP TABLE _SESSION.tmp; SELECT * FROM tmp", []string{"raw.src", "tmp"}},
		{"session temp hides unqualified read", "bigquery", "CREATE TEMP TABLE _SESSION.tmp AS SELECT * FROM raw.src; SELECT * FROM tmp", []string{"raw.src"}},
		{"select into with union", "tsql", "SELECT id INTO stage FROM a UNION ALL SELECT id FROM b; SELECT * FROM stage", []string{"a", "b"}},
		{"conditional create can read existing table", "postgres", "CREATE TABLE IF NOT EXISTS raw(id int); SELECT * FROM raw", []string{"raw"}},
		{"conditional temp create shadows a permanent table", "postgres", "CREATE TEMP TABLE IF NOT EXISTS stage AS SELECT 1; SELECT * FROM stage JOIN public.stage ON true", []string{"public.stage"}},
		{"nested joins", "duckdb", "SELECT * FROM (a JOIN b USING (id))", []string{"a", "b"}},
		{"uncalled procedure", "tsql", "CREATE PROCEDURE p AS BEGIN SELECT * FROM raw.orders END", nil},
		{"uncalled procedure without a block", "tsql", "CREATE OR ALTER PROC dbo.p @x INT AS SELECT * FROM raw.orders", nil},
		{"uncalled procedure in a string", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; END $$; SELECT * FROM raw.b", []string{"raw.b"}},
		{"statements after a procedure in mysql", "mysql", "CREATE PROCEDURE p() BEGIN SELECT * FROM raw.orders; END; SELECT * FROM raw.b", []string{"raw.b"}},
		{"statements after a one-statement procedure in mysql", "mysql", "CREATE PROCEDURE p() INSERT INTO a SELECT * FROM raw.orders; SELECT * FROM raw.b", []string{"raw.b"}},
		{"statements after a procedure in databricks", "databricks", "CREATE PROCEDURE p() LANGUAGE SQL AS BEGIN SELECT * FROM raw.orders; END; CREATE TABLE stage AS SELECT * FROM raw.b; SELECT * FROM stage", []string{"raw.b"}},
		{"statements after a procedure in oracle", "oracle", "CREATE PROCEDURE p AS BEGIN INSERT INTO a SELECT * FROM raw.orders; END; SELECT * FROM raw.b", []string{"raw.b"}},
		{"called procedure", "tsql", "CREATE PROCEDURE dbo.p AS BEGIN SELECT * FROM raw.orders END; EXECUTE [dbo].[P] @x = 1", []string{"raw.orders"}},
		{"called procedure in mysql", "mysql", "CREATE PROCEDURE p() BEGIN SELECT * FROM raw.orders; END; CALL p()", []string{"raw.orders"}},
		{"called procedure in a string", "snowflake", "CREATE PROCEDURE db.s.p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; END $$; CALL db.s.p()", []string{"raw.orders"}},
		{"procedure called by dynamic SQL", "tsql", "CREATE PROCEDURE p AS BEGIN SELECT * FROM raw.orders END; EXEC sp_executesql N'EXEC p'", []string{"raw.orders"}},
		{"procedure called by a called procedure", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN CALL q(); END $$; CREATE PROCEDURE q() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; CALL p(); END $$; CALL p()", []string{"raw.orders"}},
		{"procedures with the same name in two schemas", "tsql", "CREATE PROCEDURE a.p AS BEGIN SELECT * FROM raw.a END; CREATE PROCEDURE b.p AS BEGIN SELECT * FROM raw.b END; EXEC [a].[p]", []string{"raw.a"}},
		{"procedures with the same name in two schemas, CALL", "bigquery", "CREATE PROCEDURE a.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.a; END; CREATE PROCEDURE b.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.b; END; CALL `proj.a.p`()", []string{"raw.a"}},
		{"unqualified call can match both schemas", "tsql", "CREATE PROCEDURE a.p AS BEGIN SELECT * FROM raw.a END; CREATE PROCEDURE b.p AS BEGIN SELECT * FROM raw.b END; EXEC p", []string{"raw.a", "raw.b"}},
		{"qualified call of an unqualified procedure", "tsql", "CREATE PROCEDURE p AS BEGIN SELECT * FROM raw.a END; EXEC db..p", []string{"raw.a"}},
		{"overloaded procedures", "snowflake", "CREATE PROCEDURE s.p(x INT) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.a; END $$; CREATE PROCEDURE s.p(x STRING) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.b; END $$; CALL s.p(1)", []string{"raw.a", "raw.b"}},
		{"procedure name in the arguments of another call", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; END $$; CALL log_run('p')", nil},
		{"procedure name in the arguments of another execute", "tsql", "CREATE PROCEDURE p AS BEGIN SELECT * FROM raw.orders END; EXEC log_run 'p'", nil},
		{"procedure called by EXECUTE IMMEDIATE", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; END $$; EXECUTE IMMEDIATE 'CALL p()'", []string{"raw.orders"}},
		{"procedure called by an executed string", "tsql", "CREATE PROCEDURE dbo.p AS BEGIN SELECT * FROM raw.orders END; EXEC('EXEC dbo.p')", []string{"raw.orders"}},
		{"replaced procedure", "snowflake", "CREATE OR REPLACE PROCEDURE s.p(x INT) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.old; END $$; CREATE OR REPLACE PROCEDURE s.p(y INT) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.new; END $$; CALL s.p(1)", []string{"raw.new"}},
		{"replaced procedure called before and after", "snowflake", "CREATE OR REPLACE PROCEDURE s.p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.old; END $$; CALL s.p(); CREATE OR REPLACE PROCEDURE s.p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.new; END $$; CALL s.p()", []string{"raw.new", "raw.old"}},
		{"replaced overload", "snowflake", "CREATE OR REPLACE PROCEDURE s.p(x INT) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.old; END $$; CREATE OR REPLACE PROCEDURE s.p(x STRING) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.text; END $$; CREATE OR REPLACE PROCEDURE s.p(x INT) RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.new; END $$; CALL s.p(1)", []string{"raw.new", "raw.text"}},
		{"procedure that may already exist", "snowflake", "CREATE OR REPLACE PROCEDURE s.p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.old; END $$; CREATE PROCEDURE IF NOT EXISTS s.p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.new; END $$; CALL s.p()", []string{"raw.new", "raw.old"}},
		{"replaced procedure with other parameters", "tsql", "CREATE OR ALTER PROCEDURE p @x INT AS BEGIN SELECT * FROM raw.old END; CREATE OR ALTER PROCEDURE p AS BEGIN SELECT * FROM raw.new END; EXEC p", []string{"raw.new"}},
		{"procedure replaced in a branch", "bigquery", "CREATE PROCEDURE s.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.old; END; IF x THEN CREATE OR REPLACE PROCEDURE s.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.new; END; END IF; CALL s.p()", []string{"raw.new", "raw.old"}},
		{"procedure result as a table", "snowflake", "CREATE PROCEDURE p() RETURNS TABLE() LANGUAGE SQL AS $$ SELECT * FROM raw.orders $$; CREATE TABLE x AS SELECT * FROM TABLE(p())", []string{"raw.orders"}},
		{"column named like a procedure", "snowflake", "CREATE PROCEDURE p() RETURNS TABLE() LANGUAGE SQL AS $$ SELECT * FROM raw.orders $$; SELECT p FROM raw.b", []string{"raw.b"}},
		{"procedure name with a space", "snowflake", `CREATE PROCEDURE "My Proc"() RETURNS TABLE() LANGUAGE SQL AS $$ SELECT * FROM raw.orders $$; CALL "My Proc"()`, []string{"raw.orders"}},
		{"procedure name with a dash", "bigquery", "CREATE PROCEDURE `my-proj.s.p`() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.orders; END; CALL `my-proj`.s.p()", []string{"raw.orders"}},
		{"procedure called in a PL/SQL block", "oracle", "CREATE PROCEDURE p AS BEGIN INSERT INTO a SELECT * FROM raw.orders; END; BEGIN p; END;", []string{"raw.orders"}},
		{"another procedure called", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM raw.orders; END $$; CALL pp()", nil},
		{"called procedure reads a table the script created", "snowflake", "CREATE PROCEDURE p() RETURNS STRING LANGUAGE SQL AS $$ BEGIN SELECT * FROM stage; END $$; CREATE TEMP TABLE stage AS SELECT * FROM raw.orders; CALL p()", []string{"raw.orders"}},
		{"cursor of a variable", "tsql", "DECLARE @c CURSOR; SET @c = CURSOR FAST_FORWARD FOR SELECT id FROM dbo.orders; OPEN @c", []string{"dbo.orders"}},
		{"cursor for update", "tsql", "DECLARE c CURSOR FOR SELECT id FROM dbo.orders FOR UPDATE OF id; OPEN c", []string{"dbo.orders"}},
		{"procedure whose result is inserted", "tsql", "CREATE PROC p AS BEGIN SELECT * FROM raw.orders END\nGO\nINSERT INTO dbo.x EXEC p", []string{"raw.orders"}},
		{"bigquery validates procedure tables", "bigquery", "CREATE PROCEDURE ds.p() BEGIN SELECT * FROM raw.orders; END", []string{"raw.orders"}},
		{"bigquery procedure without strict mode", "bigquery", "CREATE PROCEDURE ds.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.orders; END", nil},
		{"called bigquery procedure without strict mode", "bigquery", "CREATE PROCEDURE ds.p() OPTIONS(strict_mode=FALSE) BEGIN SELECT * FROM raw.orders; END; CALL `ds.p`()", []string{"raw.orders"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := SourceTables(tc.query, tc.dialect)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSourceTablesRejectsPartialScript(t *testing.T) {
	t.Parallel()
	got, err := SourceTables("SELECT * FROM ok; SELECT * FROM", "duckdb")
	require.Error(t, err)
	require.Nil(t, got)
}
