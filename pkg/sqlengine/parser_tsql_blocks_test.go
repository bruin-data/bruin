package sqlengine

import (
	"strings"
	"testing"
)

func TestTSQLTransactionBoundary(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"tsql", "synapse"} {
		d := MustDialect(dialect)
		for _, tc := range []struct{ start, next string }{
			{"BEGIN TRANSACTION", "INSERT INTO dst SELECT * FROM src"},
			{"BEGIN TRANSACTION\n", "SELECT * FROM src"},
			{"BEGIN TRANSACTION t1", "UPDATE dst SET x = 1"},
			{"BEGIN TRANSACTION cache", "SELECT * FROM src"},
			{"BEGIN TRANSACTION [INSERT]", "DELETE FROM dst"},
			{"BEGIN TRANSACTION @n", "INSERT INTO dst SELECT * FROM src"},
		} {
			sql := tc.start + " " + tc.next + "; COMMIT TRANSACTION;"
			stmts, err := d.Parse(sql, nil)
			if err != nil || len(stmts) != 3 || !stmts[0].IsA(KTransaction) || !stmts[2].IsA(KCommit) {
				t.Errorf("[%s] expected three statements for %s: %v", dialect, sql, err)
				continue
			}
			for i, want := range []string{strings.TrimSpace(tc.start), tc.next} {
				if got, err := d.Generate(stmts[i], nil); err != nil || got != want {
					t.Errorf("[%s] got %q, want %q: %v", dialect, got, want, err)
				}
			}
		}
	}
}

// TestTSQLBlocks checks T-SQL IF, WHILE and BEGIN ... END: END closes a block (it is never an
// alias), statements in a block need no semicolons, and the SQL written back keeps every END.
func TestTSQLBlocks(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		{
			"BEGIN TRY BEGIN TRANSACTION\nINSERT INTO dst SELECT * FROM src; COMMIT TRANSACTION; END TRY BEGIN CATCH ROLLBACK; END CATCH",
			"BEGIN TRY BEGIN TRANSACTION; INSERT INTO dst SELECT * FROM src; COMMIT TRANSACTION; END TRY BEGIN CATCH ROLLBACK TRANSACTION; END CATCH",
		},
		// END was read as an alias of the last table or column.
		{"IF @x = 1 BEGIN INSERT INTO t SELECT * FROM u END", "IF @x = 1 BEGIN INSERT INTO t SELECT * FROM u; END"},
		{"IF EXISTS (SELECT 1 FROM t) BEGIN SELECT 1 END ELSE BEGIN SELECT 2 END", "IF EXISTS(SELECT 1 FROM t) BEGIN SELECT 1; END ELSE BEGIN SELECT 2; END"},
		{"WHILE @i < 10 BEGIN SET @i = @i + 1; INSERT INTO t SELECT * FROM u END", "WHILE @i < 10 BEGIN SET @i = @i + 1; INSERT INTO t SELECT * FROM u; END"},
		{"CREATE PROCEDURE p AS BEGIN SELECT * FROM t END", "CREATE PROCEDURE p AS BEGIN SELECT * FROM t; END"},
		// A statement ends where the next one starts, and a procedure needs no BEGIN.
		{
			"CREATE PROCEDURE p AS DECLARE @n BIGINT = 1 SELECT @n += MAX(a) FROM t WITH (NOLOCK) DELETE FROM t OUTPUT deleted.a INTO @old (a) WHERE a = @n RETURN 0",
			"CREATE PROCEDURE p AS DECLARE @n BIGINT = 1; SELECT @n += MAX(a) FROM t WITH (NOLOCK); DELETE FROM t OUTPUT deleted.a INTO @old (a) WHERE a = @n; RETURN 0",
		},
		{
			"CREATE PROCEDURE p AS WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s SELECT 1",
			"CREATE PROCEDURE p AS WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s; SELECT 1",
		},
		// Without AS, a query after CREATE TABLE is the next statement.
		{"BEGIN CREATE TABLE #t (a VARCHAR(10)) SELECT a FROM #t END", "BEGIN CREATE TABLE #t (a VARCHAR(10)); SELECT a FROM #t; END"},
		{
			"BEGIN CREATE TABLE #t (a VARCHAR(10)) WITH s AS (SELECT a AS a FROM u) INSERT INTO #t SELECT a FROM s END",
			"BEGIN CREATE TABLE #t (a VARCHAR(10)); WITH s AS (SELECT a AS a FROM u) INSERT INTO #t SELECT a FROM s; END",
		},
		// The CTEs of the body moved in front of CREATE PROCEDURE.
		{
			"CREATE PROCEDURE p AS SET NOCOUNT ON; WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s",
			"CREATE PROCEDURE p AS SET NOCOUNT ON; WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s",
		},
		{
			"CREATE PROCEDURE p AS BEGIN WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s; END",
			"CREATE PROCEDURE p AS BEGIN WITH s AS (SELECT a AS a FROM u) INSERT INTO t SELECT a FROM s; END",
		},
		{"BEGIN EXEC('DELETE FROM t') UPDATE t SET a = 1 END", "BEGIN EXECUTE ('DELETE FROM t'); UPDATE t SET a = 1; END"},
		{
			"BEGIN DECLARE c CURSOR FAST_FORWARD FOR SELECT a FROM t OPEN c FETCH NEXT FROM c INTO @a END",
			"BEGIN DECLARE c CURSOR FAST_FORWARD FOR SELECT a FROM t; OPEN c; FETCH NEXT FROM c INTO @a; END",
		},
		// An IF without BEGIN runs one statement: no BEGIN is added and no END is lost.
		{"IF @x = 1 INSERT INTO t SELECT * FROM u; ELSE DELETE FROM t", "IF @x = 1 INSERT INTO t SELECT * FROM u ELSE DELETE FROM t"},
		{"IF @a = 1 IF @b = 1 SELECT 1 ELSE SELECT 2", "IF @a = 1 IF @b = 1 SELECT 1 ELSE SELECT 2"},
		{"WHILE @i < 10 SET @i = @i + 1", "WHILE @i < 10 SET @i = @i + 1"},
		// The ELSE after the END of a block may follow a semicolon or start the next chunk.
		{"IF @x = 1 BEGIN SELECT 1; END ELSE SELECT 2", "IF @x = 1 BEGIN SELECT 1; END ELSE SELECT 2"},
		{"IF @x = 1 BEGIN SELECT 1 END; ELSE BEGIN SELECT 2 END", "IF @x = 1 BEGIN SELECT 1; END ELSE BEGIN SELECT 2; END"},
		// A bare BEGIN ... END groups statements, with or without semicolons.
		{"BEGIN SELECT a FROM t SELECT b FROM u END", "BEGIN SELECT a FROM t; SELECT b FROM u; END"},
		{"BEGIN DECLARE @n BIGINT = 1; SET @n = 2; END", "BEGIN DECLARE @n BIGINT = 1; SET @n = 2; END"},
		// Statements kept as commands end before the END or ELSE that closes their body.
		{"BEGIN PRINT 'x' END", "BEGIN PRINT 'x'; END"},
		{"IF @x = 1 PRINT 'a' ELSE PRINT 'b'", "IF @x = 1 PRINT 'a' ELSE PRINT 'b'"},
		{"BEGIN EXEC dbo.p END", "BEGIN EXECUTE dbo.p; END"},
		// A condition may start with a parenthesized part.
		{"IF (@x = @y) OR (@z = 1) BEGIN SELECT 1 END", "IF (@x = @y) OR (@z = 1) BEGIN SELECT 1; END"},
		// EXEC of dynamic SQL is the IF's statement, not an alias of its condition.
		{"IF NOT EXISTS (SELECT * FROM s.t) EXEC('CREATE SCHEMA foo')", "IF NOT EXISTS(SELECT * FROM s.t) EXECUTE ('CREATE SCHEMA foo')"},
		// TRY ... CATCH was kept as text, or split into commands at each semicolon.
		{
			"BEGIN TRY INSERT INTO t SELECT * FROM u END TRY BEGIN CATCH INSERT INTO log SELECT ERROR_MESSAGE(); THROW; END CATCH",
			"BEGIN TRY INSERT INTO t SELECT * FROM u; END TRY BEGIN CATCH INSERT INTO log SELECT ERROR_MESSAGE(); THROW; END CATCH",
		},
		{"BEGIN TRY SELECT 1; END TRY; BEGIN CATCH END CATCH", "BEGIN TRY SELECT 1; END TRY BEGIN CATCH END CATCH"},
		{
			"CREATE PROCEDURE p AS BEGIN BEGIN TRY BEGIN TRAN; DELETE FROM t; COMMIT END TRY BEGIN CATCH IF @@TRANCOUNT > 0 ROLLBACK; THROW 50001, 'x', 1 END CATCH END",
			"CREATE PROCEDURE p AS BEGIN BEGIN TRY BEGIN TRANSACTION; DELETE FROM t; COMMIT TRANSACTION; END TRY BEGIN CATCH IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION; THROW 50001, 'x', 1; END CATCH; END",
		},
		// A procedure or IF body may be the TRY block itself.
		{
			"CREATE PROCEDURE p AS BEGIN TRY INSERT INTO t SELECT * FROM u END TRY BEGIN CATCH INSERT INTO log VALUES (1) END CATCH",
			"CREATE PROCEDURE p AS BEGIN TRY INSERT INTO t SELECT * FROM u; END TRY BEGIN CATCH INSERT INTO log VALUES (1); END CATCH",
		},
		{"IF @x = 1 BEGIN TRY DELETE FROM t END TRY BEGIN CATCH SELECT 2 END CATCH ELSE SELECT 3", "IF @x = 1 BEGIN TRY DELETE FROM t; END TRY BEGIN CATCH SELECT 2; END CATCH ELSE SELECT 3"},
		// COMMIT and ROLLBACK take no END as their transaction name.
		{"BEGIN COMMIT END", "BEGIN COMMIT TRANSACTION; END"},
		{"BEGIN ROLLBACK TRAN t1 END", "BEGIN ROLLBACK TRANSACTION t1; END"},
		// THROW with arguments failed to parse; it ends before the ELSE.
		{"THROW 50001, 'bad', 1", "THROW 50001, 'bad', 1"},
		{"IF @x = 1 THROW 50001, 'x', 1 ELSE SELECT 2", "IF @x = 1 THROW 50001, 'x', 1 ELSE SELECT 2"},
		// BEGIN TRANSACTION and CASE ... END are unchanged.
		{"BEGIN TRAN t1", "BEGIN TRANSACTION t1"},
		{"SELECT CASE WHEN a = 1 THEN 1 END AS e FROM t", "SELECT CASE WHEN a = 1 THEN 1 END AS e FROM t"},
		{"SELECT 1 AS [END]", "SELECT 1 AS [END]"},
		// Nested bare blocks recursed without end.
		{"BEGIN BEGIN SELECT 1 END END", "BEGIN BEGIN SELECT 1; END; END"},
		{"IF @x = 1 BEGIN BEGIN SELECT 1 END END ELSE SELECT 2", "IF @x = 1 BEGIN BEGIN SELECT 1; END; END ELSE SELECT 2"},
		// CREATE TABLE stops before the END that closes its block.
		{"BEGIN CREATE TABLE #t (id VARCHAR(10)) END", "BEGIN CREATE TABLE #t (id VARCHAR(10)); END"},
		// END closes the block rather than naming a transaction, and SET stops before it.
		{"BEGIN BEGIN TRANSACTION END", "BEGIN BEGIN TRANSACTION; END"},
		{"IF @x = 1 BEGIN TRAN ELSE SELECT 2", "IF @x = 1 BEGIN TRANSACTION ELSE SELECT 2"},
		{"BEGIN SET NOCOUNT ON END", "BEGIN SET NOCOUNT ON; END"},
		{"BEGIN SET @i = @i + 1 END", "BEGIN SET @i = @i + 1; END"},
		// A MERGE keeps the semicolon it needs before ELSE.
		{
			"IF @x = 1 MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE; ELSE SELECT 1",
			"IF @x = 1 MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE; ELSE SELECT 1",
		},
	}
	for _, dialect := range []string{"tsql", "fabric", "synapse"} {
		d := MustDialect(dialect)
		for _, c := range cases {
			stmts, err := d.Parse(c.sql, nil)
			if err != nil {
				t.Errorf("[%s] %s: %v", dialect, c.sql, err)
				continue
			}
			if len(stmts) != 1 {
				t.Errorf("[%s] %s: got %d statements, want 1", dialect, c.sql, len(stmts))
				continue
			}
			got, err := d.Generate(stmts[0], nil)
			if err != nil || got != c.want {
				t.Errorf("[%s] %s:\n got %s (%v)\nwant %s", dialect, c.sql, got, err, c.want)
			}
			// The regenerated SQL parses back to itself.
			if again, err := d.ParseOne(got, nil); err != nil {
				t.Errorf("[%s] %s: output does not parse: %v", dialect, got, err)
			} else if out, _ := d.Generate(again, nil); out != got {
				t.Errorf("[%s] %s: round trip gives %s", dialect, got, out)
			}
		}
	}

	// A comment after END TRY; does not stop the CATCH block, and is kept.
	for _, sql := range []string{"BEGIN TRY SELECT 1 END TRY; -- note\nBEGIN CATCH SELECT 2 END CATCH", "BEGIN TRY SELECT 1 END TRY; /* note */ BEGIN CATCH SELECT 2 END CATCH"} {
		e, err := MustDialect("tsql").ParseOne(sql, nil)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if got, _ := MustDialect("tsql").Generate(e, nil); got != "BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH /* note */" {
			t.Errorf("%s: got %s", sql, got)
		}
	}

	// A procedure whose body opens with a transaction runs to the end of the batch.
	proc, err := MustDialect("tsql").Parse("CREATE PROCEDURE p AS BEGIN TRANSACTION; INSERT INTO dbo.t SELECT * FROM dbo.s; COMMIT TRANSACTION;", nil)
	if err != nil || len(proc) != 1 {
		t.Fatalf("transaction-first procedure: %d statements, %v", len(proc), err)
	}
	var procTables []string
	for tb := range proc[0].FindAll(KTable) {
		procTables = append(procTables, exprSQL(tb))
	}
	if got := strings.Join(procTables, ","); got != "p,dbo.t,dbo.s" {
		t.Errorf("transaction-first procedure tables: got %s", got)
	}

	// A statement may follow a block without a semicolon.
	for sql, want := range map[string][]string{
		"BEGIN SELECT 1; END SELECT * FROM dbo.t":                  {"BEGIN SELECT 1; END", "SELECT * FROM dbo.t"},
		"IF @x = 1 BEGIN SELECT 1 END SELECT * FROM dbo.t":         {"IF @x = 1 BEGIN SELECT 1; END", "SELECT * FROM dbo.t"},
		"WHILE @i < 3 BEGIN SET @i = @i + 1 END DELETE FROM dbo.t": {"WHILE @i < 3 BEGIN SET @i = @i + 1; END", "DELETE FROM dbo.t"},
		// Nor does any other statement need one, even where the next word could continue it.
		"UPDATE x SET a = 1 FROM dbo.t AS x SET @v = 0":                                 {"UPDATE x SET a = 1 FROM dbo.t AS x", "SET @v = 0"},
		"SELECT a FROM dbo.t FETCH NEXT FROM c INTO @v":                                 {"SELECT a FROM dbo.t", "FETCH NEXT FROM c INTO @v"},
		"SELECT a FROM dbo.t ORDER BY a OFFSET 5 ROWS FETCH NEXT FROM c":                {"SELECT a FROM dbo.t ORDER BY a OFFSET 5 ROWS", "FETCH NEXT FROM c"},
		"SELECT a FROM dbo.t ORDER BY a OFFSET 5 ROWS FETCH NEXT 9 ROWS ONLY":           {"SELECT a FROM dbo.t ORDER BY a OFFSET 5 ROWS FETCH NEXT 9 ROWS ONLY"},
		"DECLARE @c CURSOR OPEN @c":                                                     {"DECLARE @c CURSOR", "OPEN @c"},
		"SET @c = CURSOR FAST_FORWARD FOR SELECT a FROM dbo.t OPEN @c":                  {"SET @c = CURSOR FAST_FORWARD FOR SELECT a FROM dbo.t", "OPEN @c"},
		"SET @c = CURSOR FOR SELECT a FROM dbo.t FOR READ ONLY OPEN @c":                 {"SET @c = CURSOR FOR SELECT a FROM dbo.t FOR READ ONLY", "OPEN @c"},
		"DECLARE c CURSOR FOR SELECT a FROM dbo.t ORDER BY a FOR UPDATE OF a, b OPEN c": {"DECLARE c CURSOR FOR SELECT a FROM dbo.t ORDER BY a FOR UPDATE OF a, b", "OPEN c"},
		"EXEC dbo.p @a = @v OUTPUT, @b = 2 SELECT @v":                                   {"EXECUTE dbo.p @a = @v OUTPUT, @b = 2", "SELECT @v"},
		"DELETE FROM dbo.t USE db":                                                      {"DELETE FROM dbo.t", "USE db"},
		"ALTER TABLE dbo.t ADD c INT TRUNCATE TABLE dbo.u":                              {"ALTER TABLE dbo.t ADD c INTEGER", "TRUNCATE TABLE dbo.u"},
		"ALTER TABLE dbo.t ALTER COLUMN c INT NOT NULL DELETE FROM dbo.u":               {"ALTER TABLE dbo.t ALTER COLUMN c INT NOT NULL", "DELETE FROM dbo.u"},
		"CREATE INDEX i ON dbo.t (a) WITH c AS (SELECT 1 AS a) SELECT a FROM c":         {"CREATE INDEX i ON dbo.t(a)", "WITH c AS (SELECT 1 AS a) SELECT a FROM c"},
	} {
		stmts, err := MustDialect("tsql").Parse(sql, nil)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		var got []string
		for _, e := range stmts {
			out, _ := MustDialect("tsql").Generate(e, nil)
			got = append(got, out)
		}
		if strings.Join(got, " | ") != strings.Join(want, " | ") {
			t.Errorf("%s: got %q, want %q", sql, got, want)
		}
	}

	// Synapse has the assignment operators too.
	for _, sql := range []string{"SET @n += 1", "SELECT @n -= MAX(a) FROM t", "UPDATE t SET a *= 2"} {
		e, err := MustDialect("synapse").ParseOne(sql, nil)
		if err != nil {
			t.Errorf("synapse: %s: %v", sql, err)
			continue
		}
		if got, _ := MustDialect("synapse").Generate(e, nil); got != sql {
			t.Errorf("synapse: got %s, want %s", got, sql)
		}
	}

	// The query after DEFAULT VALUES is not what the INSERT writes.
	if stmts, err := MustDialect("tsql").Parse("INSERT INTO dbo.t DEFAULT VALUES SELECT a FROM dbo.u", nil); err != nil || len(stmts) != 2 {
		t.Errorf("INSERT ... DEFAULT VALUES and a SELECT: got %d statements, %v", len(stmts), err)
	}

	// A command in a block keeps its trailing comment.
	for _, sql := range []string{"BEGIN PRINT 'x' /* note */ END", "BEGIN PRINT 'x' -- note\nEND"} {
		e, err := MustDialect("tsql").ParseOne(sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := MustDialect("tsql").Generate(e, nil); !strings.Contains(got, "note") || !strings.Contains(got, "PRINT 'x'") {
			t.Errorf("%s: got %s, want the comment kept", sql, got)
		}
	}

	// A table aliased END is gone, and the tables in both branches are found.
	e, err := MustDialect("tsql").ParseOne("IF @x = 1 BEGIN INSERT INTO a SELECT * FROM b END ELSE BEGIN DELETE FROM c END", nil)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for tb := range e.FindAll(KTable) {
		tables = append(tables, exprSQL(tb))
	}
	if got := strings.Join(tables, ","); got != "a,c,b" {
		t.Errorf("tables: got %s, want a,c,b", got)
	}

	for sql, want := range map[string]string{
		"BEGIN SELECT 1":               "Expected END to close BEGIN",
		"IF @x = 1":                    "Expected a statement after the IF condition",
		"IF(true, 1, null)":            "Expected a condition after IF",
		"BEGIN TRY SELECT 1":           "Expected END TRY",
		"BEGIN TRY SELECT 1 END TRY":   "Expected BEGIN CATCH after END TRY",
		"BEGIN TRY SELECT 1 END CATCH": "Expected END TRY",
	} {
		_, err := MustDialect("tsql").Parse(sql, nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error containing %q", sql, err, want)
		}
	}

	// A dialect without TRY ... CATCH reports that it drops the handler.
	tryBlock, err := MustDialect("tsql").ParseOne("BEGIN TRY SELECT 1 END TRY BEGIN CATCH SELECT 2 END CATCH", nil)
	if err != nil {
		t.Fatal(err)
	}
	raise := ErrorLevelRaise
	if _, err := MustDialect("postgres").Generate(tryBlock, &GenerateOptions{UnsupportedLevel: &raise}); err == nil {
		t.Error("postgres: TRY ... CATCH generated without an unsupported error")
	}
}
