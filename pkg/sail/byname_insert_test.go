package sail

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeSailQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
			},
		}
	}
	const source = "SELECT 'b' AS city, 2 AS id"
	const list = "`city`, `id`"
	byName := "INSERT INTO `ds`.`t` (" + list + ") SELECT " + list + " FROM (\n"
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		want     string
	}{
		{"append", pipeline.MaterializationStrategyAppend, byName + source + "\n) AS q"},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, "TRUNCATE TABLE `ds`.`t`;\n" + byName + source + "\n) AS q;"},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, byName + source + "\n) AS q;"},
		{"delete+insert", pipeline.MaterializationStrategyDeleteInsert, byName + "SELECT * FROM (" + source + ") AS new_data\n) AS q;"},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy), source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy).WithInsertColumns([]string{"city", "id"}), source)
			require.NoError(t, err)
			assert.Contains(t, got, tt.want)
		})
	}
}
