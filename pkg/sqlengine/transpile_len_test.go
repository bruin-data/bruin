package sqlengine

import "testing"

func TestMySQLByteLength(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ dialect, want string }{
		{"duckdb", "SELECT STRLEN('café'), LENGTH('café'), CASE TYPEOF(s) WHEN 'BLOB' THEN OCTET_LENGTH(CAST(s AS BLOB)) ELSE STRLEN(CAST(s AS TEXT)) END"},
		{"postgres", "SELECT OCTET_LENGTH('café'), LENGTH('café'), OCTET_LENGTH(s)"},
		{"mysql", "SELECT LENGTH('café'), CHAR_LENGTH('café'), LENGTH(s)"},
	} {
		if got := transpileOne(t, "mysql", c.dialect, "SELECT LENGTH('café'), CHAR_LENGTH('café'), LENGTH(s)"); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}

func TestClickHouseLengthToDuckDB(t *testing.T) {
	t.Parallel()
	sql := "SELECT length('café'), lengthUTF8('café'), length(s), length([1, 2])"
	want := "SELECT STRLEN('café'), LENGTH('café'), CASE TYPEOF(s) WHEN 'BLOB' THEN OCTET_LENGTH(CAST(s AS BLOB)) ELSE STRLEN(CAST(s AS TEXT)) END, LENGTH([1, 2])"
	if got := transpileOne(t, "clickhouse", "duckdb", sql); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	sql = "SELECT length(arrayConcat([1],[2])), length(MD5('abc'))"
	want = "SELECT LENGTH(LIST_CONCAT([1], [2])), OCTET_LENGTH(UNHEX(MD5('abc')))"
	if got := transpileOne(t, "clickhouse", "duckdb", sql); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestTSQLLenTrailingSpaces checks that T-SQL's LEN, which does not count trailing spaces, keeps
// that meaning in other dialects, and that a length counting them keeps it in T-SQL.
func TestTSQLLenTrailingSpaces(t *testing.T) {
	t.Parallel()
	cases := []struct{ read, write, sql, want string }{
		{"tsql", "duckdb", "SELECT LEN('ab  ')", "SELECT LENGTH(RTRIM('ab  ', ' '))"},
		{"tsql", "duckdb", "SELECT LEN(s)", "SELECT LENGTH(RTRIM(CAST(s AS TEXT), ' '))"},
		{"tsql", "postgres", "SELECT LEN(s)", "SELECT LENGTH(TRIM(TRAILING ' ' FROM CAST(s AS TEXT)))"},
		{"tsql", "mysql", "SELECT LEN(s)", "SELECT CHAR_LENGTH(TRIM(TRAILING ' ' FROM CAST(s AS CHAR)))"},
		{"tsql", "bigquery", "SELECT LEN(s)", "SELECT LENGTH(RTRIM(CAST(s AS STRING), ' '))"},
		{"tsql", "snowflake", "SELECT LEN(s)", "SELECT RTRIMMED_LENGTH(CAST(s AS VARCHAR))"},
		{"fabric", "duckdb", "SELECT LEN(s)", "SELECT LENGTH(RTRIM(CAST(s AS TEXT), ' '))"},
		{"snowflake", "postgres", "SELECT RTRIMMED_LENGTH(s)", "SELECT LENGTH(TRIM(TRAILING ' ' FROM s))"},
		{"snowflake", "tsql", "SELECT RTRIMMED_LENGTH(s)", "SELECT LEN(s)"},
		// Oracle's trimmed all-space string is NULL, so it counts 0 explicitly.
		{"tsql", "oracle", "SELECT LEN(s)", "SELECT NVL2(CAST(s AS CLOB), NVL(LENGTH(RTRIM(CAST(s AS CLOB), ' ')), 0), NULL)"},
		// Lengths that count trailing spaces.
		{"postgres", "tsql", "SELECT LENGTH(s), CHAR_LENGTH(s)", "SELECT LEN(REPLACE(s, ' ', '_')), LEN(REPLACE(s, ' ', '_'))"},
		{"snowflake", "tsql", "SELECT LENGTH(s)", "SELECT LEN(REPLACE(s, ' ', '_'))"},
	}
	for _, c := range cases {
		if got := transpileOne(t, c.read, c.write, c.sql); got != c.want {
			t.Errorf("[%s -> %s] %s:\n got %s\nwant %s", c.read, c.write, c.sql, got, c.want)
		}
	}
	for _, c := range []struct{ dialect, sql string }{
		{"tsql", "SELECT LEN(s), LEN('ab  '), LEN(RTRIM(s))"},
		{"fabric", "SELECT LEN(s)"},
		{"snowflake", "SELECT RTRIMMED_LENGTH(s), LENGTH(s)"},
	} {
		if got := transpileOne(t, c.dialect, c.dialect, c.sql); got != c.sql {
			t.Errorf("[%s round trip] got %s, want %s", c.dialect, got, c.sql)
		}
	}
	// Oracle's rewrite repeats the value, so a non-deterministic one is counted once and reported.
	e, err := MustDialect("tsql").ParseOne("SELECT LEN(CASE WHEN RAND() < 0.5 THEN NULL ELSE 'abc' END)", nil)
	if err != nil {
		t.Fatal(err)
	}
	g := MustDialect("oracle").NewGenerator(nil)
	got, err := g.Generate(e, true)
	if want := "SELECT LENGTH(RTRIM(CAST(CASE WHEN DBMS_RANDOM.VALUE() < 0.5 THEN NULL ELSE 'abc' END AS CLOB), ' '))"; err != nil || got != want {
		t.Errorf("[tsql -> oracle] LEN of RAND(): got %s, %v; want %s", got, err, want)
	}
	if w := g.Warnings(); len(w) != 1 || w[0] != "LEN of a non-deterministic value counts an all-space string as NULL in Oracle" {
		t.Errorf("[tsql -> oracle] LEN of RAND(): warnings %q", w)
	}

	// LEN keeps its integer type.
	for _, dialect := range []string{"tsql", "fabric"} {
		e, err := MustDialect(dialect).ParseOne("SELECT LEN('ab')", nil)
		if err != nil {
			t.Fatal(err)
		}
		if typ := AnnotateTypes(e, AnnotateOptions{Dialect: MustDialect(dialect)}).Expressions()[0].Type(); !DataTypeIsType(typ, []any{DT_INT}, false) {
			t.Errorf("[%s] LEN('ab') type %v, want INT", dialect, typ)
		}
	}
}
