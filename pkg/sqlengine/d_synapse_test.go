package sqlengine

import "testing"

// TestSynapse checks Synapse's table options, CTAS, OPENROWSET(BULK ...) and RENAME OBJECT: each
// parses and is written back as Synapse SQL, and the output parses back to itself.
func TestSynapse(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		{"BEGIN TRAN COPY INTO dbo.dst FROM 'https://example.com/data.csv'", "BEGIN TRANSACTION; COPY INTO dbo.dst FROM 'https://example.com/data.csv'"},
		{"BEGIN TRAN RENAME OBJECT dbo.dst TO next_dst", "BEGIN TRANSACTION; RENAME OBJECT dbo.dst TO next_dst"},
		// The default CTAS of a dedicated pool failed to parse under T-SQL.
		{"CREATE TABLE dbo.t WITH (DISTRIBUTION = HASH(a), CLUSTERED COLUMNSTORE INDEX) AS SELECT * FROM dbo.s", "CREATE TABLE dbo.t WITH (DISTRIBUTION=HASH(a), CLUSTERED COLUMNSTORE INDEX) AS SELECT * FROM dbo.s"},
		// T-SQL writes CTAS as SELECT ... INTO, which drops the options.
		{"CREATE TABLE dbo.t WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS SELECT a FROM dbo.s OPTION (LABEL = 'x')", "CREATE TABLE dbo.t WITH (DISTRIBUTION=ROUND_ROBIN, HEAP) AS SELECT a FROM dbo.s OPTION(LABEL = 'x')"},
		{"CREATE TABLE dbo.t WITH (DISTRIBUTION = REPLICATE, CLUSTERED INDEX (a, b)) AS SELECT * FROM dbo.s", "CREATE TABLE dbo.t WITH (DISTRIBUTION=REPLICATE, CLUSTERED INDEX (a, b)) AS SELECT * FROM dbo.s"},
		{"CREATE TABLE dbo.t AS SELECT * FROM dbo.s", "CREATE TABLE dbo.t AS SELECT * FROM dbo.s"},
		{"CREATE TABLE dbo.t WITH (DISTRIBUTION = HASH(a)) AS WITH c AS (SELECT * FROM dbo.s) SELECT * FROM c", "CREATE TABLE dbo.t WITH (DISTRIBUTION=HASH(a)) AS WITH c AS (SELECT * FROM dbo.s) SELECT * FROM c"},
		{
			"CREATE TABLE dbo.t (a INT, b VARCHAR(10)) WITH (DISTRIBUTION = HASH(a, b), CLUSTERED COLUMNSTORE INDEX ORDER (a), PARTITION (a RANGE RIGHT FOR VALUES (1, 2)))",
			"CREATE TABLE dbo.t (a INTEGER, b VARCHAR(10)) WITH (DISTRIBUTION=HASH(a, b), CLUSTERED COLUMNSTORE INDEX ORDER (a), PARTITION (a RANGE RIGHT FOR VALUES (1, 2)))",
		},
		// Serverless pools read files with OPENROWSET(BULK ...), optionally with a column list.
		{"SELECT * FROM OPENROWSET(BULK 'https://x.dfs.core.windows.net/c/*.parquet', FORMAT = 'PARQUET') AS r", "SELECT * FROM OPENROWSET(BULK 'https://x.dfs.core.windows.net/c/*.parquet', FORMAT = 'PARQUET') AS r"},
		{
			"SELECT r.a FROM OPENROWSET(BULK ('a/*.csv', 'b/*.csv'), DATA_SOURCE = 'ds', FORMAT = 'CSV', HEADER_ROW = TRUE) WITH (a INT, b VARCHAR(10) COLLATE Latin1_General_100_BIN2_UTF8) AS r JOIN dbo.t ON r.a = t.a",
			"SELECT r.a FROM OPENROWSET(BULK ('a/*.csv', 'b/*.csv'), DATA_SOURCE = 'ds', FORMAT = 'CSV', HEADER_ROW = TRUE) WITH (a INT, b VARCHAR(10) COLLATE Latin1_General_100_BIN2_UTF8) AS r JOIN dbo.t ON r.a = t.a",
		},
		// Tables are renamed with RENAME OBJECT, which was kept as unparsed text.
		{"RENAME OBJECT dbo.t_new TO t", "RENAME OBJECT dbo.t_new TO t"},
		{"RENAME OBJECT::dbo.t_new TO t", "RENAME OBJECT dbo.t_new TO t"},
		{"ALTER TABLE dbo.t_new RENAME TO t", "RENAME OBJECT dbo.t_new TO t"},
	}
	d := MustDialect("synapse")
	for _, c := range cases {
		e, err := d.ParseOne(c.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		got, err := d.Generate(e, nil)
		if err != nil || got != c.want {
			t.Errorf("%s:\n got %s (%v)\nwant %s", c.sql, got, err, c.want)
			continue
		}
		if again, err := d.ParseOne(got, nil); err != nil {
			t.Errorf("%s: output does not parse: %v", got, err)
		} else if out, _ := d.Generate(again, nil); out != got {
			t.Errorf("%s: round trip gives %s", got, out)
		}
	}

	// RENAME OBJECT takes no aliases, so a name a table rewrite aliased to its old name is written
	// without the alias: dbo.old renamed to dbo.old_dev stays RENAME OBJECT dbo.old_dev TO new.
	rename, err := d.ParseOne("RENAME OBJECT dbo.old_dev TO new", nil)
	if err != nil {
		t.Fatal(err)
	}
	rename.This().Set("alias", New(KTableAlias, "this", ToIdentifier("old", nil)))
	if got, err := d.Generate(rename, nil); err != nil || got != "RENAME OBJECT dbo.old_dev TO new" {
		t.Errorf("aliased rename: got %s (%v)", got, err)
	}

	// The CTAS source and target are tables of the statement.
	e, err := d.ParseOne("CREATE TABLE dbo.t WITH (DISTRIBUTION = HASH(a), CLUSTERED COLUMNSTORE INDEX) AS SELECT * FROM dbo.s JOIN dbo.u ON s.a = u.a", nil)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for tb := range e.FindAll(KTable) {
		tables = append(tables, exprSQL(tb))
	}
	if len(tables) != 3 {
		t.Errorf("tables: got %v, want dbo.t, dbo.s and dbo.u", tables)
	}

	// T-SQL itself keeps OPENROWSET(BULK ...) too, and other OPENROWSET forms are plain calls.
	for _, sql := range []string{
		"SELECT * FROM OPENROWSET(BULK 'p/*.parquet', FORMAT = 'PARQUET') AS r",
		"SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1') AS r",
	} {
		e, err := MustDialect("tsql").ParseOne(sql, nil)
		if err != nil {
			t.Errorf("tsql %s: %v", sql, err)
			continue
		}
		if got, _ := MustDialect("tsql").Generate(e, nil); got != sql {
			t.Errorf("tsql %s: got %s", sql, got)
		}
	}
}
