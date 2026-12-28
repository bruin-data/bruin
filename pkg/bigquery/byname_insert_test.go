package bigquery

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy, typedKey bool) *pipeline.Asset {
		a := &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
			},
		}
		if typedKey {
			a.Columns = []pipeline.Column{{Name: "id", Type: "INT64"}}
		}
		return a
	}
	const source = "SELECT 'b' AS city, 2 AS id"
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		typedKey bool
		want     string
	}{
		{"append", pipeline.MaterializationStrategyAppend, false, "INSERT INTO ds.t (`city`, `id`) SELECT `city`, `id` FROM (\n" + source + "\n) AS q"},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, false, "INSERT INTO ds.t (`city`, `id`) SELECT `city`, `id` FROM (\n" + source + "\n) AS q"},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, false, "INSERT INTO ds.t (`city`, `id`) SELECT `city`, `id` FROM (\n" + source + "\n) AS q"},
		{"delete+insert", pipeline.MaterializationStrategyDeleteInsert, false, ""},
		{"delete+insert typed key", pipeline.MaterializationStrategyDeleteInsert, true, ""},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy, tt.typedKey), source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy, tt.typedKey).WithInsertColumns([]string{"city", "id"}), source)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Regexp(t, "INSERT INTO ds.t \\(`city`, `id`\\) SELECT `city`, `id` FROM \\(\nSELECT \\* FROM __bruin_tmp_\\w+\n\\) AS q", got)
				return
			}
			assert.Contains(t, got, tt.want)
		})
	}
}
