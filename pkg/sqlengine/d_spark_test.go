package sqlengine

import "testing"

// TestSparkColumnNamedLikeAKeyword checks that a column definition's name may be any word in Spark and Databricks, as
// Spark allows and as SHOW CREATE TABLE writes an Iceberg table's columns: unquoted, even when reserved.
func TestSparkColumnNamedLikeAKeyword(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"spark", "databricks"} {
		d, err := GetDialect(dialect)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"select", "case", "not", "true", "null", "current_date", "from", "id"} {
			sql := "CREATE TABLE t (x INT, " + name + " STRING NOT NULL, z INT)"
			e, err := d.ParseOne(sql, nil)
			if err != nil {
				t.Errorf("%s: %s: %v", dialect, name, err)
				continue
			}
			cols := e.This().Expressions()
			if len(cols) != 3 || cols[1].Name() != name || !cols[1].IsA(KColumnDef) {
				t.Errorf("%s: %s: columns %v", dialect, name, cols)
				continue
			}
			out, err := e.SQL(dialect, nil)
			if err != nil || out != sql {
				t.Errorf("%s: %s: wrote %q (%v), want %q", dialect, name, out, err, sql)
			}
		}
		// Quoted names, and a dotted path naming a struct's field, keep their own parsing.
		for sql, want := range map[string]string{
			"CREATE TABLE t (`select` STRING, `a b` INT)":                             "CREATE TABLE t (`select` STRING, `a b` INT)",
			"ALTER TABLE t ADD COLUMNS (a.b INT)":                                     "ALTER TABLE t ADD COLUMNS (a.b INT)",
			"CREATE TABLE t (a INT, d DATE) USING ICEBERG PARTITIONED BY (MONTHS(d))": "CREATE TABLE t (a INT, d DATE) USING ICEBERG PARTITIONED BY (MONTHS(d))",
		} {
			e, err := d.ParseOne(sql, nil)
			if err != nil {
				t.Errorf("%s: %s: %v", dialect, sql, err)
				continue
			}
			if out, _ := e.SQL(dialect, nil); out != want {
				t.Errorf("%s: wrote %q, want %q", dialect, out, want)
			}
		}
	}
}
