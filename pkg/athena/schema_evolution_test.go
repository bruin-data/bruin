package athena

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeAndSCD2WriteTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "ts", SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
			Columns: []pipeline.Column{
				{Name: "id", PrimaryKey: true},
				{Name: "name", UpdateOnMerge: true},
				{Name: "ts", Type: "TIMESTAMP"},
			},
		}
	}
	query := "SELECT id, name, ts, signup_date FROM raw.src"
	names := []string{"id", "name", "ts", "signup_date", "_valid_from"}

	merge, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge).WithInsertColumns(names[:4]), query, "s3://bucket/")
	require.NoError(t, err)
	assert.Contains(t, strings.Join(merge, "\n"), `INSERT("id", "name", "ts", "signup_date") VALUES(source."id", source."name", source."ts", source."signup_date")`)
	before, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge), query, "s3://bucket/")
	require.NoError(t, err)
	assert.Contains(t, strings.Join(before, "\n"), "INSERT(id, name, ts) VALUES(source.id, source.name, source.ts)", "without the check's names: the declared columns")

	for name, build := range map[string]func(*pipeline.Asset, string, string) ([]string, error){
		"by column": buildSCD2ByColumnQuery,
		"by time":   buildSCD2ByTimeQuery,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			strategy := pipeline.MaterializationStrategySCD2ByColumn
			if name == "by time" {
				strategy = pipeline.MaterializationStrategySCD2ByTime
			}
			// the query's _valid_from is left out: SCD2 writes its own, once
			got, err := build(asset(strategy).WithInsertColumns(names), query, "s3://bucket/")
			require.NoError(t, err)
			joined := strings.Join(got, "\n")
			assert.Contains(t, joined, `SELECT "id", "name", "ts", "signup_date", _valid_from, _valid_until, _is_current`)
			assert.NotContains(t, joined, `t."signup_date" != s."signup_date"`, "a new column isn't a change until it's declared")
			before, err := build(asset(strategy), query, "s3://bucket/")
			require.NoError(t, err)
			assert.Contains(t, strings.Join(before, "\n"), "SELECT id, name, ts, _valid_from, _valid_until, _is_current", "without the check's names: the declared columns")
		})
	}
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	got, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "ds.t"}, []sqlparser.Column{
		{Name: "signup_date", Type: "DATE"},
		{Name: "code", Type: "VARCHAR(20)"},
		{Name: "amount", Type: "DECIMAL(10, 2)"},
		{Name: "tags", Type: "ARRAY(INTEGER)"},
		{Name: "addr", Type: "ROW(a INTEGER, b VARCHAR)"},
		{Name: "ratio", Type: "REAL"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.t ADD COLUMNS (`signup_date` DATE, `code` STRING, `amount` DECIMAL(10, 2), `tags` ARRAY<INT>, `addr` STRUCT<a: INT, b: STRING>, `ratio` FLOAT)"}, got,
		"one ALTER, in the DDL Athena runs ALTERs with; any string as STRING, which Iceberg tables need")
}
