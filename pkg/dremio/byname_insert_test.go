package dremio

import (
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
			Type: pipeline.AssetTypeDremioQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
			},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id`
	names := []string{"city", "id"}
	tests := []struct {
		strategy   pipeline.MaterializationStrategy
		target     string
		positional string
		inner      string
	}{
		{pipeline.MaterializationStrategyAppend, `"ds"."t"`, source, source},
		{pipeline.MaterializationStrategyTruncateInsert, `"ds"."t"`, source, source},
		{pipeline.MaterializationStrategyTimeInterval, `"ds"."t"`, source, source},
		{pipeline.MaterializationStrategyDeleteInsert, `"ds"."t"`, "SELECT * FROM (" + source + ") AS new_data", "SELECT * FROM (" + source + ") AS new_data"},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			t.Parallel()
			positional := "INSERT INTO " + tt.target + " " + tt.positional
			got, err := m.Render(asset(tt.strategy, true), source)
			require.NoError(t, err)
			assert.Contains(t, got, positional, "no names: positional")

			got, err = m.Render(asset(tt.strategy, false).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, got, positional, "setting off: positional even with names")

			got, err = m.Render(asset(tt.strategy, true).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, got, "INSERT INTO "+tt.target+` ("city", "id") SELECT "city", "id" FROM (`+"\n"+tt.inner+"\n) AS q")
		})
	}
}
