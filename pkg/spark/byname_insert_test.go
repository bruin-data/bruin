package spark

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spark reuses Sail's insert builders; delete+insert and time_interval also quote the incremental key.
func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	on := true
	const source = "SELECT 'b' AS city, 2 AS id"
	const byName = "INSERT INTO `lake`.`ds`.`t` (`city`, `id`) SELECT `city`, `id` FROM (\n"
	tests := []struct {
		strategy pipeline.MaterializationStrategy
		want     string
	}{
		{pipeline.MaterializationStrategyAppend, byName + source + "\n) AS q"},
		{pipeline.MaterializationStrategyTruncateInsert, byName + source + "\n) AS q;"},
		{pipeline.MaterializationStrategyTimeInterval, byName + source + "\n) AS q;"},
		{pipeline.MaterializationStrategyDeleteInsert, byName + "SELECT * FROM (" + source + ") AS new_data\n) AS q;"},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name: "lake.ds.t",
				Type: pipeline.AssetTypeSparkQuery,
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable, Strategy: tt.strategy, IncrementalKey: "id",
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
					SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
				},
			}
			positional, err := m.Render(asset, source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset.WithInsertColumns([]string{"city", "id"}), source)
			require.NoError(t, err)
			assert.Contains(t, got, tt.want)
		})
	}
}

// The check reads the statement renderSparkQueries materializes after the USE before it, not a SET or RESET.
func TestCheckedQuery(t *testing.T) {
	t.Parallel()
	queries := query.SplitQueriesPreservingSessionStatements("SET spark.sql.ansi.enabled = true; RESET; USE lake.sales; SELECT 1 AS id")
	got, ok := query.MainQueryWithUse(queries)
	require.True(t, ok)
	assert.Equal(t, "USE lake.sales;\nSELECT 1 AS id", got)
	_, ok = query.MainQueryWithUse(queries[:1])
	assert.False(t, ok)
}
