//go:build transpile_engines

package sqlengine

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"testing"
)

// Run with uv installed: go test -tags=transpile_engines ./pkg/sqlengine -run TestTranspileRows -count=1
// Keep multi-row examples deterministic. A successful reparse alone cannot
// detect a different rounding overload, missing rows or NULL becoming an empty string.
func TestTranspileRows(t *testing.T) {
	t.Parallel()
	var input bytes.Buffer
	enc := json.NewEncoder(&input)
	for _, c := range []struct{ read, write, sql string }{
		{"clickhouse", "postgres", `SELECT round(CAST(2.5 AS Float64)), round(CAST(-2.5 AS Float64)), round(CAST(2.5 AS Decimal(4,1)))`},
		{"postgres", "duckdb", `SELECT COUNT(*) / 2, (5+2) / 2, 7 / 2 FROM (VALUES (1),(2),(3)) AS t(x)`},
		{"postgres", "duckdb", `SELECT 18014398509481983 / 2, -18014398509481983 / 2, 7 / 2 / 2`},
		{"postgres", "duckdb", `SELECT ROUND(2.49999::numeric), ROUND(2.49999::numeric(6,5))`},
		{"duckdb", "postgres", `SELECT DATE '2024-01-01' + INTERVAL (1.9) DAY, DATE '2024-01-01' + INTERVAL (-1.9) DAY, DATE '2024-01-01' + INTERVAL '1.5 days'`},
		{"duckdb", "postgres", `SELECT DATE '2024-01-01' + INTERVAL '1.9' DAY, DATE '2024-01-01' + INTERVAL '-1.9' DAY`},
		{"duckdb", "postgres", `SELECT DATE_DIFF('month', DATE '2024-01-31', DATE '2024-02-01'), DATE_DIFF('hour', TIMESTAMP '2024-03-03 02:00:00', TIMESTAMP '2024-03-03 01:59:00')`},
		{"duckdb", "postgres", `SELECT strftime(TIMESTAMP '2024-03-03 11:22:33','%Y-%m-%dT%H:%M:%S')`},
		{"postgres", "duckdb", `SELECT to_char(TIMESTAMP '2024-03-03 11:22:33','YYYY-MM-DD"T"HH24:MI:SS')`},
		{"postgres", "duckdb", `SELECT to_char(DATE '2024-03-03','Mon YYYY'), to_char(DATE '2024-03-03','Dy Day Month FMMonth "Mon"')`},
		{"postgres", "duckdb", `SELECT to_char(TIMESTAMP '2024-03-03 11:22:33.456','Day HH24:MI:SS.MS')`},
		{"clickhouse", "duckdb", `SELECT formatDateTime(TIMESTAMP '2024-03-03 01:02:03','%H:%i','Asia/Tokyo')`},
		{"postgres", "duckdb", `SELECT 'abc'::varchar(2), 'a '::char(2) = 'a'::char(2), NULL::varchar(3)`},
		{"postgres", "sqlite", `SELECT greatest(1,NULL), least(NULL,3,2), greatest(NULL,NULL), greatest(x,NULL,1) FROM (SELECT 5 AS x) t`},
		{"postgres", "sqlite", `WITH t(x) AS (VALUES (1),(2)) SELECT greatest(count(*),0) FROM t`},
		{"postgres", "sqlite", `WITH t(x) AS (VALUES (1),(2)) SELECT greatest(row_number() OVER (ORDER BY x),0) FROM t ORDER BY x`},
		{"postgres", "duckdb", `SELECT regexp_matches('abc','z')`},
		{"postgres", "duckdb", `SELECT regexp_matches('abb','(b)','g')`},
		{"duckdb", "postgres", `SELECT regexp_extract('abc','z'), regexp_extract(NULL,'z'), regexp_extract('abc',NULL), regexp_extract('abc','a(b)',1)`},
		{"duckdb", "postgres", `SELECT substring('abc',-1,1), substr('café',-2), substring('abc',-4,2), substring('abc',i,2) FROM (SELECT -2 AS i) t`},
		{"postgres", "duckdb", `SELECT 'a_c' LIKE 'a\_c', 'abc' LIKE 'a\_c'`},
		{"clickhouse", "duckdb", `SELECT length('café'), lengthUTF8('café')`},
		{"sqlite", "duckdb", `SELECT strftime('%Y-%m-%dT%H:%M:%f', '2024-03-03 11:22:33.456'), strftime('%s','1969-12-31 23:59:59.500')`},
		{"sqlite", "postgres", `SELECT strftime('%Y-%m-%dT%H:%M:%f', '2024-03-03 11:22:33.456'), strftime('%s','1969-12-31 23:59:59.500')`},
		// Current SQLite clamps .9999 to .999. Older versions carried into the next second.
		{"sqlite", "postgres", `SELECT strftime('%s','1970-01-01 00:00:00.9999'), strftime('%s','1970-01-01 00:00:00.9994')`},
		{"sqlite", "duckdb", `SELECT strftime('%s','1970-01-01 00:00:00.9999'), strftime('%s','1970-01-01 00:00:00.9994')`},
		{"sqlite", "duckdb", `SELECT 7 / 2, NULL, ''`},
		{"sqlite", "duckdb", `SELECT 'ABC' LIKE 'a%', 'É' LIKE 'é', 'É' COLLATE NOCASE = 'é', 'A' = 'a' COLLATE NOCASE, 'Ab' NOT LIKE 'a_', NULL LIKE 'x'`},
		{"sqlite", "duckdb", `SELECT 1 COLLATE NOCASE = 1.0, a COLLATE NOCASE <> b, 'ABC' LIKE 'a%' ESCAPE '!' FROM (SELECT 1 a, 1.0 b) t`},
	} {
		out := transpileOne(t, c.read, c.write, c.sql)
		if err := enc.Encode([4]string{c.read, c.write, c.sql, out}); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), "uv", "run", "--script", "testdata/compare_rows.py", t.TempDir())
	cmd.Stdin = &input
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}
