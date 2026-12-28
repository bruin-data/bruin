package athena

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	asset := func(strategy pipeline.MaterializationStrategy, enabled bool) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
			},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id`
	names := []string{"city", "id"}
	const list = `INSERT INTO ds.t ("city", "id") SELECT "city", "id" FROM (` + "\n"
	tests := []struct {
		strategy   pipeline.MaterializationStrategy
		positional string // main's statement, a prefix for delete+insert's temp table
		byName     string
	}{
		{pipeline.MaterializationStrategyAppend, "INSERT INTO ds.t " + source, list + source + "\n) AS q"},
		{pipeline.MaterializationStrategyTruncateInsert, "INSERT INTO ds.t " + source, list + source + "\n) AS q"},
		{pipeline.MaterializationStrategyTimeInterval, "INSERT INTO ds.t " + source, list + source + "\n) AS q"},
		{pipeline.MaterializationStrategyDeleteInsert, "INSERT INTO ds.t SELECT * FROM __bruin_tmp_", list + "SELECT * FROM __bruin_tmp_"},
	}
	m := NewMaterializer(false)
	insertOf := func(t *testing.T, queries []string) string {
		for _, q := range queries {
			if strings.HasPrefix(q, "INSERT INTO ds.t") {
				return q
			}
		}
		t.Fatalf("no INSERT in %v", queries)
		return ""
	}
	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy, true), source, "s3://bucket")
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(insertOf(t, positional), tt.positional), "no names: positional")
			assert.NotContains(t, insertOf(t, positional), ") AS q")

			off, err := m.Render(asset(tt.strategy, false).WithInsertColumns(names), source, "s3://bucket")
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(insertOf(t, off), tt.positional), "setting off: positional even with names")
			assert.NotContains(t, insertOf(t, off), ") AS q")

			got, err := m.Render(asset(tt.strategy, true).WithInsertColumns(names), source, "s3://bucket")
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(insertOf(t, got), tt.byName), insertOf(t, got))
		})
	}
}
