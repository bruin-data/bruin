package sqlengine

import (
	"strings"
	"testing"
)

func TestPostgresCaseCollision(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		`SELECT id, "ID" FROM (SELECT 1 AS id, 2 AS "ID") t`,
		`WITH t AS (SELECT 1 AS "ID", 2 AS id) SELECT * FROM t`,
		`SELECT * FROM (SELECT a.id, (b."ID") FROM a CROSS JOIN b) t`,
		`SELECT t.id FROM (SELECT CAST(a.id AS INTEGER), b."ID" FROM (SELECT 1 AS id) a CROSS JOIN (SELECT 2 AS "ID") b) t`,
		`SELECT * FROM (SELECT a.id, (b."ID")::int FROM a CROSS JOIN b) t`,
	} {
		e, err := MustDialect("postgres").ParseOne(sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := MustDialect("duckdb").Generate(e, nil); err == nil || !strings.Contains(err.Error(), "cannot distinguish") {
			t.Errorf("%s: expected case collision, got %v", sql, err)
		}
	}
	transpileOne(t, "postgres", "duckdb", `SELECT a.id, b."ID" AS other FROM (SELECT 1 AS id) a CROSS JOIN (SELECT 2 AS "ID") b`)
	transpileOne(t, "duckdb", "duckdb", `SELECT 1 AS id, 2 AS "ID"`)
	transpileOne(t, "postgres", "duckdb", `SELECT 'id', 2 AS "ID"`)
}
