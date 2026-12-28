package sqlengine

import (
	"strings"
	"testing"
)

func TestPreviewDiagnostics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ source, target, sql, warning string }{
		{"bigquery", "postgres", "SELECT * FROM t PIVOT (SUM(v) FOR k IN ('a', 'b'))", "PIVOT unsupported"},
		{"snowflake", "tsql", "SELECT COUNT_IF(DISTINCT c) FROM t", "does not parse as TSQL"},
		{"bigquery", "postgres", "SELECT * FROM t", ""},
	} {
		e, err := MustDialect(tc.source).ParseOne(tc.sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, warnings, err := MustDialect(tc.target).GenerateWithWarnings(e, &GenerateOptions{Verify: true})
		if err != nil || out == "" || (tc.warning == "") != (len(warnings) == 0) || !strings.Contains(strings.Join(warnings, ";"), tc.warning) {
			t.Errorf("%s: got %q, %v, %v", tc.sql, out, warnings, err)
		}
	}
}
