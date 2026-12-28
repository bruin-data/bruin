package sqlengine

import "testing"

func TestLocalTemporaryTable(t *testing.T) {
	t.Parallel()
	const suffix = " TABLE tmp ON COMMIT PRESERVE ROWS AS SELECT * FROM src"
	for _, dialect := range []string{"postgres", "vertica"} {
		d := MustDialect(dialect)
		for _, scope := range []string{"LOCAL TEMP", "LOCAL TEMPORARY"} {
			stmt, err := d.ParseOne("CREATE "+scope+suffix+";", nil)
			if err != nil || !stmt.IsA(KCreate) || !stmt.Expression().IsA(KSelect) {
				t.Errorf("[%s] expected structured %s CTAS: %v", dialect, scope, err)
				continue
			}
			if got, err := d.Generate(stmt, nil); err != nil || got != "CREATE LOCAL TEMPORARY"+suffix {
				t.Errorf("[%s] generated %q: %v", dialect, got, err)
			}
		}
	}
}

// TestPropertyModifierRejected checks that a property keyword given a modifier it does not take
// (NO LOCK, DEFAULT ENGINE, ...) is a parse error naming the property.
func TestPropertyModifierRejected(t *testing.T) {
	t.Parallel()
	cases := []struct{ dialect, sql, want string }{
		{"", "CREATE TABLE t, NO LOCK (a INT)", "Cannot parse property 'LOCK'. Line 1, Col: 25."},
		{"mysql", "CREATE TABLE t, NO LOCK (a INT)", "Cannot parse property 'LOCK'. Line 1, Col: 25."},
		{"", "CREATE TABLE t, NO ENGINE=x (a INT)", "Cannot parse property 'ENGINE'. Line 1, Col: 26."},
		{"", "CREATE TABLE t (a INT) DEFAULT ENGINE=x", "Cannot parse property 'ENGINE'. Line 1, Col: 38."},
		{"mysql", "CREATE TABLE t (a INT) DEFAULT LOCK", "Cannot parse property 'LOCK'. Line 1, Col: 35."},
		{"doris", "CREATE TABLE t (a INT) DEFAULT PROPERTIES ('k'='v')", "Cannot parse property 'PROPERTIES'. Line 1, Col: 43."},
	}
	for _, c := range cases {
		_, err := MustDialect(c.dialect).ParseOne(c.sql, nil)
		if _, ok := err.(*ParseError); !ok {
			t.Errorf("[%s] %s: got %T %v, want a ParseError", c.dialect, c.sql, err, err)
			continue
		}
		if got := firstLine(err.Error()); got != c.want {
			t.Errorf("[%s] %s:\n got %s\nwant %s", c.dialect, c.sql, got, c.want)
		}
	}

	// Modifiers a property does take still parse.
	for sql, want := range map[string]string{
		"CREATE TABLE t, NO FALLBACK (a INT)":                 "CREATE TABLE t (a INT)",
		"CREATE TABLE t (a INT) DEFAULT CHARACTER SET = utf8": "CREATE TABLE t (a INT) DEFAULT CHARACTER SET=utf8",
	} {
		d := MustDialect("")
		e, err := d.ParseOne(sql, nil)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if got, err := d.Generate(e, nil); err != nil || got != want {
			t.Errorf("%s: got %q (%v), want %q", sql, got, err, want)
		}
	}
}

// TestBigQueryExternalPartitionColumns checks that WITH PARTITION COLUMNS is part of the CREATE,
// with or without a column list, also inside a scripting block.
func TestBigQueryExternalPartitionColumns(t *testing.T) {
	t.Parallel()
	d := MustDialect("bigquery")
	const options = " OPTIONS (FORMAT='PARQUET', uris=['gs://x/*'])"
	for _, sql := range []string{
		"CREATE EXTERNAL TABLE ds.t (a STRING) WITH PARTITION COLUMNS" + options,
		"CREATE EXTERNAL TABLE ds.t (a STRING) WITH PARTITION COLUMNS (year INT64, month INT64)" + options,
		"CREATE OR REPLACE EXTERNAL TABLE ds.t WITH PARTITION COLUMNS (year INT64)" + options,
		"CREATE EXTERNAL TABLE ds.t WITH PARTITION COLUMNS" + options,
	} {
		stmt, err := d.ParseOne(sql, nil)
		if err != nil || !stmt.IsA(KCreate) {
			t.Errorf("%s: expected a CREATE, got %v (%v)", sql, stmt, err)
			continue
		}
		if got, err := d.Generate(stmt, nil); err != nil || got != sql {
			t.Errorf("round trip:\n got %q (%v)\nwant %q", got, err, sql)
		}
	}

	// A parenthesised PARTITION BY also yields a schema, but it declares no columns.
	for _, sql := range []string{
		"CREATE TABLE ds.t PARTITION BY (d) AS SELECT 1 AS d",
		"CREATE TABLE ds.t PARTITION BY (DATE(ts)) AS SELECT 1 AS ts",
	} {
		stmt, err := d.ParseOne(sql, nil)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if got, err := d.Generate(stmt, nil); err != nil || got != sql {
			t.Errorf("round trip:\n got %q (%v)\nwant %q", got, err, sql)
		}
	}

	stmts, err := d.Parse("BEGIN CREATE EXTERNAL TABLE ds.t WITH PARTITION COLUMNS (year INT64)"+options+"; END", nil)
	if err != nil {
		t.Fatal(err)
	}
	var columns []string
	for _, stmt := range stmts {
		for column := range stmt.FindAll(KColumnDef) {
			columns = append(columns, column.Name())
		}
	}
	if len(columns) != 1 || columns[0] != "year" {
		t.Errorf("partition columns in a block: got %v, want [year]", columns)
	}
}
