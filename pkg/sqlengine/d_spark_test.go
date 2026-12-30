package sqlengine

import (
	"strings"
	"testing"
)

// TestSparkColumnNamedLikeAKeyword checks that a column definition's name may be any word in Spark and Databricks, as
// Spark allows and as SHOW CREATE TABLE writes an Iceberg table's columns: unquoted, even when reserved.
func TestSparkColumnNamedLikeAKeyword(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"spark", "databricks"} {
		d, err := GetDialect(dialect)
		if err != nil {
			t.Fatal(err)
		}
		names := []string{"select", "with", "case", "not", "true", "null", "current_date", "from", "constraint", "unique", "like", "exclude", "id"}
		for _, name := range names {
			// First, in the middle and last: a leading SELECT or WITH isn't a subquery here.
			for _, sql := range []string{
				"CREATE TABLE t (" + name + " STRING NOT NULL, z INT)",
				"CREATE TABLE t (x INT, " + name + " STRING NOT NULL, z INT)",
				"CREATE TABLE t (x INT, " + name + " STRING NOT NULL)",
			} {
				e, err := d.ParseOne(sql, nil)
				if err != nil {
					t.Errorf("%s: %s: %v", dialect, sql, err)
					continue
				}
				var got []string
				if schema := e.This(); schema != nil && schema.IsA(KSchema) {
					for _, c := range schema.Expressions() {
						if c.IsA(KColumnDef) {
							got = append(got, c.Name())
						}
					}
				}
				if !slicesContain(got, name) || len(got) != strings.Count(sql, ",")+1 {
					t.Errorf("%s: %s: columns %v", dialect, sql, got)
					continue
				}
				if out, err := e.SQL(dialect, nil); err != nil || out != sql {
					t.Errorf("%s: wrote %q (%v), want %q", dialect, out, err, sql)
				}
			}
		}
		// Quoted names, dotted struct paths, transforms, table constraints and an INSERT's subquery keep their parsing.
		for sql, want := range map[string]string{
			"CREATE TABLE t (`select` STRING, `a b` INT)":                             "CREATE TABLE t (`select` STRING, `a b` INT)",
			"ALTER TABLE t ADD COLUMNS (a.b INT)":                                     "ALTER TABLE t ADD COLUMNS (a.b INT)",
			"CREATE TABLE t (a INT, d DATE) USING ICEBERG PARTITIONED BY (MONTHS(d))": "CREATE TABLE t (a INT, d DATE) USING ICEBERG PARTITIONED BY (MONTHS(d))",
			"CREATE TABLE t (a INT, CONSTRAINT pk PRIMARY KEY (a))":                   "CREATE TABLE t (a INT, CONSTRAINT pk PRIMARY KEY (a))",
			"CREATE TABLE t (a INT, PRIMARY KEY (a))":                                 "CREATE TABLE t (a INT, PRIMARY KEY (a))",
			"CREATE TABLE t (a INT, CONSTRAINT int PRIMARY KEY (a))":                  "CREATE TABLE t (a INT, CONSTRAINT int PRIMARY KEY (a))",
			"CREATE TABLE t (a DATE, CONSTRAINT date CHECK (a > '2020-01-01'))":       "CREATE TABLE t (a DATE, CONSTRAINT date CHECK (a > '2020-01-01'))",
			"INSERT INTO t (SELECT date FROM s)":                                      "INSERT INTO t (SELECT date FROM s)",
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

func slicesContain(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// TestSparkColumnMask checks Unity Catalog column masks, as Databricks writes them in SHOW CREATE TABLE.
func TestSparkColumnMask(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"spark", "databricks"} {
		d, err := GetDialect(dialect)
		if err != nil {
			t.Fatal(err)
		}
		for sql, want := range map[string]string{
			"CREATE TABLE t (id INT NOT NULL, ssn STRING NOT NULL MASK `cat`.`sch`.`mask_ssn`)":           "CREATE TABLE t (id INT NOT NULL, ssn STRING NOT NULL MASK `cat`.`sch`.`mask_ssn`)",
			"CREATE TABLE t (id INT, ssn STRING COMMENT 'c' MASK cat.sch.mask_by USING COLUMNS(id, 'x'))": "CREATE TABLE t (id INT, ssn STRING COMMENT 'c' MASK cat.sch.mask_by USING COLUMNS (id, 'x'))",
			"CREATE TABLE t (id INT, ssn STRING MASK f, note STRING NOT NULL)":                            "CREATE TABLE t (id INT, ssn STRING MASK f, note STRING NOT NULL)",
		} {
			e, err := d.ParseOne(sql, nil)
			if err != nil {
				t.Errorf("%s: %s: %v", dialect, sql, err)
				continue
			}
			if out, err := e.SQL(dialect, nil); err != nil || out != want {
				t.Errorf("%s: wrote %q (%v), want %q", dialect, out, err, want)
			}
			if mask := e.Find(KMaskingPolicyColumnConstraint); mask == nil {
				t.Errorf("%s: %s: no mask", dialect, sql)
			}
		}
	}
}
