package sqlengine

import (
	"strings"
	"testing"
)

// TestMergeBySourceTranspile covers MERGE's WHEN NOT MATCHED BY SOURCE, which acts on target rows
// that no source row matches. Snowflake has no BY SOURCE, and the clause used to lose it without
// a word: BigQuery's ... BY SOURCE THEN DELETE became WHEN NOT MATCHED THEN DELETE, a clause on
// unmatched source rows instead. It is now reported. BY TARGET is the default meaning of
// WHEN NOT MATCHED, so dropping it is exact.
func TestMergeBySourceTranspile(t *testing.T) {
	t.Parallel()
	const bySource = "MERGE t USING s ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN DELETE"
	const byTarget = "MERGE t USING s ON t.id = s.id WHEN NOT MATCHED BY TARGET THEN INSERT (id) VALUES (s.id)"
	raise := ErrorLevelRaise
	parse := func(sql string) *Expr {
		e, err := MustDialect("bigquery").ParseOne(sql, nil)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}

	_, err := MustDialect("snowflake").Generate(parse(bySource), &GenerateOptions{UnsupportedLevel: &raise})
	if err == nil || !strings.Contains(err.Error(), "WHEN NOT MATCHED BY SOURCE is unsupported") {
		t.Errorf("[bigquery -> snowflake] %s: got %v, want it reported", bySource, err)
	}

	for write, want := range map[string]string{
		"snowflake":  "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
		"postgres":   "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
		"databricks": "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
	} {
		if got, err := MustDialect(write).Generate(parse(byTarget), &GenerateOptions{UnsupportedLevel: &raise}); err != nil || got != want {
			t.Errorf("[bigquery -> %s] %s:\n got %s, %v\nwant %s", write, byTarget, got, err, want)
		}
	}
	// Targets with BY SOURCE keep it.
	for _, write := range []string{"postgres", "duckdb", "tsql", "databricks", "bigquery"} {
		got, err := MustDialect(write).Generate(parse(bySource), &GenerateOptions{UnsupportedLevel: &raise})
		if err != nil || !strings.Contains(got, "WHEN NOT MATCHED BY SOURCE THEN DELETE") {
			t.Errorf("[bigquery -> %s] %s: got %s, %v; want BY SOURCE kept", write, bySource, got, err)
		}
	}
}
