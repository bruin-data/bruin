package sqlparser

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompareScripts(t *testing.T) {
	t.Parallel()

	const (
		same    = "same"
		rows    = "rows"
		unknown = "unknown"
	)
	const procedure = `CREATE OR ALTER PROCEDURE dbo.load @d DATE AS BEGIN
		SET NOCOUNT ON;
		IF OBJECT_ID('tempdb..#orders') IS NOT NULL DROP TABLE #orders;
		SELECT id, a * 0.20 AS tax INTO #orders FROM raw.orders WHERE day = @d;
		CREATE TABLE #u (id INT, a INT, tax INT);
		INSERT INTO #u (id, a, tax) SELECT id, 1, tax FROM #orders;
		UPDATE u SET a = 2 FROM #u u JOIN #orders o ON o.id = u.id;
		DELETE FROM m.x WHERE day = @d;
		INSERT INTO m.x (id, day, vat) SELECT id, @d, tax FROM #u;
		INSERT INTO m.log (n) SELECT COUNT(*) FROM #u;
	END`
	const merge = `DECLARE last DATE;
		SET last = (SELECT MAX(day) FROM m.x);
		CREATE TEMP TABLE t AS SELECT id, day, a * 0.20 AS tax FROM raw.o WHERE day > last;
		MERGE m.x x USING (SELECT id, day, tax FROM t) s ON x.id = s.id
			WHEN MATCHED THEN UPDATE SET tax = s.tax
			WHEN NOT MATCHED THEN INSERT (id, day, tax) VALUES (s.id, s.day, s.tax);
		CREATE OR REPLACE TABLE m.days AS SELECT day, COUNT(*) AS n FROM m.x GROUP BY day;
		CREATE OR REPLACE TABLE m.taxes AS SELECT day, SUM(tax) AS total FROM m.x GROUP BY day;`

	const oracle = `CREATE OR REPLACE PACKAGE BODY pk IS
		rate NUMBER := 0.20;
		PROCEDURE log_rows(n IN NUMBER) IS BEGIN INSERT INTO m.log (n) VALUES (n); END;
		PROCEDURE load(d IN DATE) IS
			last_day DATE;
			CURSOR c IS SELECT id, a FROM raw.o WHERE day > last_day;
		BEGIN
			SELECT MAX(day) INTO last_day FROM m.days;
			FOR r IN c LOOP
				INSERT INTO m.x (id, tax) VALUES (r.id, r.a * 2);
			END LOOP;
			EXECUTE IMMEDIATE 'TRUNCATE TABLE m.y';
			INSERT INTO m.y (id, tax) SELECT id, a * rate FROM raw.o;
			log_rows(SQL%ROWCOUNT);
		EXCEPTION WHEN OTHERS THEN
			ROLLBACK;
			RAISE;
		END;
	END pk;`
	const postgres = `CREATE OR REPLACE PROCEDURE m.load(d DATE) LANGUAGE plpgsql AS $$
	DECLARE last_day DATE; n INT := 0;
	BEGIN
		SELECT MAX(day) INTO last_day FROM m.days;
		DROP TABLE IF EXISTS t;
		CREATE TEMP TABLE t AS SELECT id, a * 0.20 AS tax FROM raw.o WHERE day > last_day;
		IF d IS NOT NULL THEN DELETE FROM m.x WHERE day = d; ELSE TRUNCATE m.x; END IF;
		INSERT INTO m.x (id, day, tax) SELECT id, d, tax FROM t;
		GET DIAGNOSTICS n = ROW_COUNT;
		INSERT INTO m.log (n) VALUES (n);
	END $$`
	const bare = `CREATE PROCEDURE dbo.load @d DATE AS
		DECLARE @last DATE, @n INT = 0
		DECLARE @gone TABLE (id INT)
		SELECT @last = MAX(day) FROM m.x WITH (NOLOCK)
		DELETE FROM m.x OUTPUT deleted.id INTO @gone WHERE day = @d
		INSERT INTO m.x (id, tax) SELECT id, a * 0.20 FROM raw.o WITH (NOLOCK) WHERE day > @last
		SET @n += @@ROWCOUNT
		INSERT INTO m.log (n) VALUES (@n)
		INSERT INTO m.gone (id) SELECT id FROM @gone`
	const mysql = `CREATE PROCEDURE load_x(IN d DATE)
	BEGIN
		DECLARE done INT DEFAULT 0;
		DECLARE v_id, v_a INT;
		DECLARE c CURSOR FOR SELECT id, a FROM raw_o WHERE day = d;
		DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
		OPEN c;
		read_loop: LOOP
			FETCH c INTO v_id, v_a;
			IF done THEN LEAVE read_loop; END IF;
			INSERT INTO x (id, a) VALUES (v_id, v_a);
		END LOOP;
		CLOSE c;
		INSERT INTO log (n) VALUES (done);
		CREATE TEMPORARY TABLE t AS SELECT id, a * 0.20 AS tax FROM raw_o;
		INSERT INTO y (id, tax) SELECT id, tax FROM t;
	END`
	const databricks = `CREATE OR REPLACE PROCEDURE c.m.load(IN d DATE) LANGUAGE SQL AS BEGIN
		DECLARE rate DOUBLE DEFAULT 1;
		SET rate = (SELECT MAX(rate) FROM m.rates);
		CREATE OR REPLACE TEMPORARY VIEW t AS SELECT id, a * 0.20 AS tax FROM raw.o;
		IF rate > 1 THEN INSERT INTO m.x (id, tax) SELECT id, tax * rate FROM t; END IF;
		FOR r AS SELECT id FROM raw.o DO INSERT INTO m.y (id) VALUES (r.id); END FOR;
	END`

	tests := []struct {
		name, dialect, script string
		replace, with         string // the edit
		want                  map[string]string
	}{
		{name: "column of a temporary table", dialect: "tsql", script: procedure, replace: "0.20", with: "0.25", want: map[string]string{"m.x": "vat", "m.log": same}},
		{name: "rewritten temporary table", dialect: "tsql", script: procedure, replace: "FROM raw.orders WHERE day = @d", with: "FROM raw.orders o WHERE @d = o.day", want: map[string]string{"m.x": same, "m.log": same}},
		{name: "filter of a temporary table", dialect: "tsql", script: procedure, replace: "day = @d;\n\t\tCREATE", with: "day = @d AND a > 1;\n\t\tCREATE", want: map[string]string{"m.x": rows, "m.log": rows}},
		{name: "UPDATE of an unused column", dialect: "tsql", script: procedure, replace: "SET a = 2", with: "SET a = 3", want: map[string]string{"m.x": same, "m.log": same}},
		{name: "DELETE", dialect: "tsql", script: procedure, replace: "DELETE FROM m.x WHERE day =", with: "DELETE FROM m.x WHERE day >=", want: map[string]string{"m.x": rows, "m.log": same}},
		{name: "column that the DELETE of the next run uses", dialect: "tsql", script: procedure, replace: "SELECT id, @d, tax", with: "SELECT id, DATEADD(day, 1, @d), tax", want: map[string]string{"m.x": rows, "m.log": same}},
		{name: "MERGE", dialect: "bigquery", script: merge, replace: "0.20", with: "0.25", want: map[string]string{"m.x": "tax", "m.days": same, "m.taxes": "total"}},
		{name: "key of a MERGE", dialect: "bigquery", script: merge, replace: "SELECT id, day, a", with: "SELECT id + 1 AS id, day, a", want: map[string]string{"m.x": rows, "m.days": rows, "m.taxes": rows}},
		{name: "variable", dialect: "bigquery", script: merge, replace: "MAX(day)", with: "MIN(day)", want: map[string]string{"m.x": rows, "m.days": rows, "m.taxes": rows}},
		{
			name: "columns by position", dialect: "bigquery", script: "INSERT INTO m.x (a, b) SELECT p AS b, q AS a FROM t",
			replace: "q AS a", with: "r AS a", want: map[string]string{"m.x": "b"},
		},
		{
			name: "INSERT without columns", dialect: "bigquery", script: "INSERT INTO m.x SELECT p AS b, q AS a FROM t",
			replace: "q AS a", with: "r AS a", want: map[string]string{"m.x": rows},
		},
		{
			name: "condition", dialect: "bigquery", script: "DECLARE n INT64 DEFAULT 1; IF n > 1 THEN INSERT INTO m.x (a) SELECT 1; END IF; INSERT INTO m.y (a) SELECT 1;",
			replace: "n > 1", with: "n > 2", want: map[string]string{"m.x": unknown, "m.y": same},
		},
		{
			name: "table that is not always replaced", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.x AS SELECT p + 1 AS a, b FROM t; IF EXISTS (SELECT 1 FROM u) THEN CREATE OR REPLACE TABLE m.x AS SELECT a, b FROM u; END IF;",
			replace: "p + 1", with: "p + 2", want: map[string]string{"m.x": "a"},
		},
		{
			name: "fewer rows before a MERGE", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.x AS SELECT id, a FROM t; MERGE m.x x USING (SELECT id, a FROM u) s ON x.id = s.id WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, s.a);",
			replace: "FROM t", with: "FROM t WHERE a > 1", want: map[string]string{"m.x": rows},
		},
		{
			name: "fewer rows before a DELETE that counts them", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.x AS SELECT id, a FROM t; DELETE FROM m.x WHERE id < (SELECT MAX(id) FROM m.x);",
			replace: "FROM t", with: "FROM t WHERE a > 1", want: map[string]string{"m.x": rows},
		},
		{
			name: "early RETURN", dialect: "bigquery", script: "DECLARE n INT64 DEFAULT 1; IF n > 1 THEN RETURN; END IF; TRUNCATE TABLE m.x;",
			replace: "n > 1", with: "n > 2", want: map[string]string{"m.x": unknown},
		},
		{
			name: "one more INSERT into a new table", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.x AS SELECT a FROM t;",
			replace: "FROM t;", with: "FROM t; INSERT INTO m.x (a) SELECT a FROM u;", want: map[string]string{"m.x": "rows added"},
		},
		{
			name: "table that is no longer temporary", dialect: "bigquery", script: "CREATE TEMP TABLE t AS SELECT 1 AS a; SELECT a FROM t",
			replace: "TEMP ", with: "", want: map[string]string{"t": unknown},
		},
		{
			name: "temporary table with the name of its source", dialect: "postgres", script: "CREATE TEMP TABLE orders AS SELECT id, a FROM raw.orders; CREATE TABLE m.y AS SELECT o.id, r.a FROM orders o JOIN raw.orders r ON r.id = o.id",
			replace: "id, a FROM", with: "id, a + 1 AS a FROM", want: map[string]string{"m.y": same},
		},
		{
			name: "code that is not shown", dialect: "tsql", script: "EXEC dbo.other; INSERT INTO m.x (a) SELECT 1",
			replace: "SELECT 1", with: "SELECT 2", want: map[string]string{"m.x": unknown},
		},
		{
			name: "quoted procedure body", dialect: "snowflake", script: "CREATE OR REPLACE PROCEDURE m.p() RETURNS VARCHAR LANGUAGE SQL AS $$ BEGIN INSERT INTO m.x (id, a) SELECT id, a FROM r; RETURN 'ok'; END; $$",
			replace: "SELECT id, a", with: "SELECT id, a + 1", want: map[string]string{"m.x": "A"},
		},
		{
			name: "variable declared before a block", dialect: "snowflake", script: "CREATE OR REPLACE PROCEDURE m.p() RETURNS VARCHAR LANGUAGE SQL AS $$ DECLARE n INT DEFAULT 1; BEGIN INSERT INTO m.x (id) SELECT id FROM r WHERE q > :n; RETURN 'ok'; END; $$",
			replace: "DEFAULT 1", with: "DEFAULT 2", want: map[string]string{"m.x": rows},
		},
		{
			name: "block with an exception handler", dialect: "snowflake", script: "BEGIN INSERT INTO m.x (id, a) SELECT id, a FROM r; EXCEPTION WHEN OTHER THEN INSERT INTO m.errors (n) SELECT 1; END;",
			replace: "SELECT 1", with: "SELECT 2", want: map[string]string{"m.x": same, "m.errors": "N"},
		},
		{
			name: "PL/pgSQL body", dialect: "postgres", script: "CREATE PROCEDURE m.p() LANGUAGE plpgsql AS $$ BEGIN CREATE TEMP TABLE t AS SELECT id, a FROM r; INSERT INTO m.x (id, a) SELECT id, a FROM t; END; $$",
			replace: "id, a FROM r", with: "id, a + 1 AS a FROM r", want: map[string]string{"m.x": "a"},
		},
		{name: "Oracle package variable", dialect: "oracle", script: oracle, replace: "0.20", with: "0.25", want: map[string]string{"m.x": unknown, "m.y": unknown, "m.log": unknown}},
		{name: "Oracle cursor loop", dialect: "oracle", script: oracle, replace: "r.a * 2", with: "r.a * 3", want: map[string]string{"m.x": "TAX", "m.y": same, "m.log": same}},
		{name: "Oracle query after dynamic SQL", dialect: "oracle", script: oracle, replace: "a * rate", with: "a + rate", want: map[string]string{"m.x": same, "m.y": "TAX", "m.log": same}},
		{name: "Oracle row count", dialect: "oracle", script: oracle, replace: "* rate FROM raw.o", with: "* rate FROM raw.o WHERE a > 1", want: map[string]string{"m.x": same, "m.y": rows, "m.log": rows}},
		{name: "PL/pgSQL temporary table", dialect: "postgres", script: postgres, replace: "0.20", with: "0.25", want: map[string]string{"m.x": "tax", "m.log": same}},
		{name: "PL/pgSQL variable", dialect: "postgres", script: postgres, replace: "MAX(day)", with: "MIN(day)", want: map[string]string{"m.x": rows, "m.log": rows}},
		{name: "T-SQL without semicolons", dialect: "tsql", script: bare, replace: "0.20", with: "0.25", want: map[string]string{"m.x": "tax", "m.log": same, "m.gone": same}},
		{name: "T-SQL OUTPUT INTO", dialect: "tsql", script: bare, replace: "day = @d", with: "day >= @d", want: map[string]string{"m.x": rows, "m.log": rows, "m.gone": rows}},
		{name: "MySQL temporary table", dialect: "mysql", script: mysql, replace: "0.20", with: "0.25", want: map[string]string{"x": same, "log": same, "y": "tax"}},
		{name: "MySQL handler", dialect: "mysql", script: mysql, replace: "SET done = 1", with: "SET done = 2", want: map[string]string{"x": unknown, "log": rows, "y": same}},
		{name: "Databricks view", dialect: "databricks", script: databricks, replace: "0.20", with: "0.25", want: map[string]string{"m.x": "tax", "m.y": same}},
		{name: "Databricks loop", dialect: "databricks", script: databricks, replace: "SELECT id FROM raw.o DO", with: "SELECT id FROM raw.o WHERE a > 1 DO", want: map[string]string{"m.x": same, "m.y": rows}},
		{
			name: "variable that is not always replaced", dialect: "tsql", script: "DECLARE @v INT = 1 IF EXISTS (SELECT 1 FROM u) SET @v = 2 INSERT INTO m.x (a) SELECT @v",
			replace: "IF", with: "SET @v = 7 IF", want: map[string]string{"m.x": "a"},
		},
		{
			name: "variable that a loop may not set", dialect: "postgres", script: "DO $$ DECLARE v INT := 1; r RECORD; BEGIN FOR r IN SELECT a FROM u LOOP v := r.a; END LOOP; INSERT INTO m.x (a) SELECT v; END $$",
			replace: ":= 1", with: ":= 2", want: map[string]string{"m.x": "a"},
		},
		{
			name: "setting that only one version has", dialect: "tsql", script: "SET LANGUAGE French INSERT INTO m.x (a) SELECT CONVERT(DATE, s) FROM u",
			replace: "SET LANGUAGE", with: "SET DATEFORMAT dmy SET LANGUAGE", want: map[string]string{"m.x": unknown},
		},
		{
			name: "variable that only one version sets", dialect: "mysql", script: "SET @g = 1; INSERT INTO x (a) SELECT @g",
			replace: "SET @g = 1;", with: "", want: map[string]string{"x": "a"},
		},
		{
			name: "function that writes", dialect: "postgres", script: "CREATE FUNCTION m.f() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM m.x WHERE a > 1; END $$",
			replace: "a > 1", with: "a > 2", want: map[string]string{"m.x": rows},
		},
		{
			name: "alias that a loop writes", dialect: "tsql", script: "DECLARE @v INT = 1 WHILE @v < 1 BEGIN UPDATE u SET a = 2 FROM m.x AS u DELETE y FROM m.t JOIN m.y AS y ON t.id = y.id SET @v += 1 END",
			replace: "@v < 1", with: "@v < 2", want: map[string]string{"m.x": unknown, "m.y": unknown, "m.t": unknown},
		},
		{
			name: "joined table that a loop writes", dialect: "mysql", script: "CREATE PROCEDURE p() BEGIN DECLARE v INT DEFAULT 1; WHILE v < 1 DO UPDATE t JOIN y ON t.id = y.id SET y.a = 2; SET v = v + 1; END WHILE; END",
			replace: "v < 1", with: "v < 2", want: map[string]string{"t": unknown, "y": unknown},
		},
		{
			name: "T-SQL type of a variable that is set later", dialect: "tsql", script: "DECLARE @r DECIMAL(5, 2) SET @r = 0.205 INSERT INTO m.x (a) SELECT @r",
			replace: "(5, 2)", with: "(5, 3)", want: map[string]string{"m.x": "a"},
		},
		{
			name: "BigQuery type of a variable that is set later", dialect: "bigquery", script: "DECLARE r NUMERIC(5, 2); SET r = 0.205; INSERT INTO m.x (a) SELECT r;",
			replace: "(5, 2)", with: "(5, 3)", want: map[string]string{"m.x": "a"},
		},
		{
			name: "PL/pgSQL type of a variable that is set later", dialect: "postgres", script: "DO $$ DECLARE r NUMERIC(5, 2); BEGIN SELECT MAX(z) INTO r FROM u; INSERT INTO m.x (a) SELECT r; END $$",
			replace: "(5, 2)", with: "(5, 3)", want: map[string]string{"m.x": "a"},
		},
		{
			name: "Oracle type of a variable that is set later", dialect: "oracle", script: "CREATE PROCEDURE p IS r NUMBER(5, 2); BEGIN r := 0.205; INSERT INTO m.x (a) SELECT r FROM dual; END;",
			replace: "(5, 2)", with: "(5, 3)", want: map[string]string{"m.x": "A"},
		},
		{
			name: "type that the first value decides", dialect: "snowflake", script: "BEGIN LET r := 1; r := 0.205; INSERT INTO m.x (a) SELECT :r; END",
			replace: ":= 1;", with: ":= 1.5;", want: map[string]string{"m.x": "A"},
		},
		{
			name: "order that picks the row of a variable", dialect: "tsql", script: "DECLARE @r INT SELECT @r = z FROM u ORDER BY z INSERT INTO m.x (a) SELECT @r",
			replace: "ORDER BY z", with: "ORDER BY z DESC", want: map[string]string{"m.x": "a"},
		},
		{
			name: "order of a cursor", dialect: "tsql", script: "DECLARE @r INT DECLARE c CURSOR FOR SELECT z FROM u ORDER BY z OPEN c FETCH NEXT FROM c INTO @r INSERT INTO m.x (a) SELECT @r",
			replace: "ORDER BY z", with: "ORDER BY z DESC", want: map[string]string{"m.x": "a"},
		},
		{
			name: "DECLARE with a query moved to SET", dialect: "tsql", script: "DECLARE @r INT = (SELECT r FROM u WHERE c = 'NL') INSERT INTO m.x (a) SELECT @r",
			replace: "= (SELECT r FROM u", with: "SET @r = (SELECT r AS rate FROM u", want: map[string]string{"m.x": same},
		},
		{
			name: "DECLARE with a query moved to SELECT", dialect: "tsql", script: "DECLARE @r INT = (SELECT r FROM u WHERE c = 'NL') INSERT INTO m.x (a) SELECT @r",
			replace: "= (SELECT r FROM u WHERE c = 'NL')", with: "= 0 SELECT @r = r FROM u WHERE c = 'NL'", want: map[string]string{"m.x": "a"}, // without a row it stays 0
		},
		{
			name: "DECLARE with a star in its query", dialect: "bigquery", script: "DECLARE v NUMERIC DEFAULT (SELECT r FROM q WHERE c = 'NL'); INSERT INTO m.x (a) SELECT v;",
			replace: "FROM q WHERE", with: "FROM (SELECT * FROM q) WHERE", want: map[string]string{"m.x": same},
		},
		{
			name: "T-SQL += reads the variable", dialect: "tsql", script: "DECLARE @n INT = 1; SET @n += 5; INSERT INTO m.x (a) SELECT @n",
			replace: "= 1", with: "= 2", want: map[string]string{"m.x": "a"},
		},
		{
			name: "Fabric += reads the variable", dialect: "fabric", script: "DECLARE @n INT = 1; SET @n += 5; INSERT INTO m.x (a) SELECT @n",
			replace: "= 1", with: "= 2", want: map[string]string{"m.x": "a"},
		},
		{
			name: "Synapse += in SELECT, SET and UPDATE", dialect: "synapse", script: "DECLARE @n INT = 1 SELECT @n *= MAX(a) FROM u SET @n += 5 UPDATE m.x SET a += @n INSERT INTO m.y (b) SELECT 1",
			replace: "= 1", with: "= 2", want: map[string]string{"m.x": "a", "m.y": same},
		},
		{
			name: "another assignment operator", dialect: "tsql", script: "DECLARE @n INT = 1; SET @n += 5; INSERT INTO m.x (a) SELECT @n",
			replace: "+=", with: "-=", want: map[string]string{"m.x": "a"},
		},
		{
			name: "T-SQL += written out", dialect: "tsql", script: "DECLARE @n INT = 1; SET @n += 5; INSERT INTO m.x (a) SELECT @n",
			replace: "@n += 5", with: "@n = @n + 5", want: map[string]string{"m.x": same},
		},
		{
			name: "IF NOT EXISTS keeps an old table", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.x AS SELECT a FROM t; INSERT INTO m.y (a) SELECT 1",
			replace: "CREATE OR REPLACE TABLE", with: "CREATE TABLE IF NOT EXISTS", want: map[string]string{"m.x": unknown, "m.y": same},
		},
		{
			name: "IF NOT EXISTS keeps a temporary table", dialect: "bigquery", script: "CREATE TEMP TABLE s AS SELECT 1 AS a; CREATE TEMP TABLE IF NOT EXISTS s AS SELECT 5 AS a; INSERT INTO m.x (a) SELECT a FROM s",
			replace: "1 AS a", with: "2 AS a", want: map[string]string{"m.x": "a"},
		},
		{
			name: "tables whose names differ in case", dialect: "postgres", script: `INSERT INTO "T" (a) SELECT 1; TRUNCATE t; INSERT INTO m.x (a) SELECT a FROM "T"`,
			replace: "SELECT 1", with: "SELECT 2", want: map[string]string{"T": unknown, "m.x": unknown},
		},
		{name: "written table in another case", dialect: "bigquery", script: "CREATE OR REPLACE TABLE m.Orders AS SELECT 1 AS a; INSERT INTO m.x (a) SELECT 2", replace: "m.Orders", with: "m.orders", want: map[string]string{"m.orders": "unknown", "m.x": same}},
		{name: "written table in another case that means nothing", dialect: "tsql", script: "INSERT INTO m.Orders (a) SELECT 1 INSERT INTO m.x (a) SELECT 2", replace: "m.Orders", with: "M.orders", want: map[string]string{"M.orders": same, "m.x": same}},
		{
			name: "cursor variable", dialect: "tsql", script: "DECLARE @c CURSOR, @v INT SET @c = CURSOR FAST_FORWARD FOR SELECT a FROM t OPEN @c FETCH NEXT FROM @c INTO @v INSERT INTO m.x (a) VALUES (@v)",
			replace: "SELECT a", with: "SELECT b", want: map[string]string{"m.x": rows},
		},
		{
			name: "variable of a cursor that changes before OPEN", dialect: "tsql", script: "DECLARE @k INT = 1, @v INT DECLARE c CURSOR FOR SELECT a FROM t WHERE k = @k SET @k = 5 OPEN c FETCH NEXT FROM c INTO @v INSERT INTO m.x (a) VALUES (@v)",
			replace: "@k INT = 1", with: "@k INT = 2", want: map[string]string{"m.x": rows},
		},
		{
			name: "two cursors with one name", dialect: "tsql", script: "DECLARE @v INT DECLARE c CURSOR LOCAL FOR SELECT a FROM t OPEN c FETCH NEXT FROM c INTO @v INSERT INTO m.x (a) VALUES (@v) DEALLOCATE c DECLARE c CURSOR LOCAL FOR SELECT a FROM u OPEN c FETCH NEXT FROM c INTO @v INSERT INTO m.y (a) VALUES (@v)",
			replace: "FROM t", with: "FROM w", want: map[string]string{"m.x": unknown, "m.y": unknown},
		},
		{
			name: "* next to a variable", dialect: "postgres", script: "DO $$ DECLARE r INT := 2; BEGIN CREATE TEMP TABLE s AS SELECT a, b FROM t; INSERT INTO m.x (a, b, c) SELECT *, b * r FROM s; END $$",
			replace: "b * r", with: "b * (r + 1)", want: map[string]string{"m.x": "c"},
		},
		{
			name: "alias before USING", dialect: "mysql", script: "DELETE FROM b USING t AS a JOIN y AS b ON a.id = b.id WHERE a.k > 1; INSERT INTO x (a) VALUES (1)",
			replace: "k > 1", with: "k > 2", want: map[string]string{"y": rows, "x": same},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Contains(t, tt.script, tt.replace)
			out := CompareScripts(tt.script, strings.Replace(tt.script, tt.replace, tt.with, 1), tt.dialect, KnownTables{}, nil)
			got := map[string]string{}
			for name, c := range out.Tables {
				switch {
				case c.Verdict == QueryEquivalent:
					got[name] = same
				case c.Verdict == QueryUnknown:
					got[name] = unknown
				case c.RowsChanged:
					got[name] = strings.TrimSpace(rows + " " + string(c.RowsOnly))
				default:
					got[name] = strings.Join(c.Changed, ",")
				}
			}
			require.Equal(t, tt.want, got)
		})
	}
}
