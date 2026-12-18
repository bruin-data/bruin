package sqlengine

import (
	"slices"
	"strings"
	"testing"
)

func TestBigQueryExternalPartitionColumns(t *testing.T) {
	t.Parallel()
	d := MustDialect("bigquery")
	cases := []struct {
		clause  string
		columns []string
	}{
		{"", []string{"amount"}},
		{" WITH PARTITION COLUMNS", []string{"amount"}},
		{" WITH PARTITION COLUMNS (year INT64, month INT64)", []string{"amount", "year", "month"}},
	}
	for _, tc := range cases {
		sql := "CREATE EXTERNAL TABLE ds.events (amount INT64)" + tc.clause +
			" OPTIONS (format='PARQUET', uris=['gs://bucket/*'])"
		stmts, err := d.Parse(sql, nil)
		if err != nil || len(stmts) != 1 || !stmts[0].IsA(KCreate) {
			t.Fatalf("expected a CREATE statement for %q, got %v (%v)", sql, stmts, err)
		}
		var columns []string
		for column := range stmts[0].FindAll(KColumnDef) {
			columns = append(columns, column.Name())
		}
		if !slices.Equal(columns, tc.columns) {
			t.Fatalf("column names: got %v, want %v", columns, tc.columns)
		}
		rendered, err := d.Generate(stmts[0], nil)
		if err != nil || !strings.Contains(rendered, tc.clause+" OPTIONS") {
			t.Fatalf("partition clause did not round-trip: %s (%v)", rendered, err)
		}
	}
}
