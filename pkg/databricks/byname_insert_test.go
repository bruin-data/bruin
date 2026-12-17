package databricks

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy, replaceWhere string) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			Databricks:      pipeline.DatabricksConfig{ReplaceWhere: replaceWhere},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		}
	}
	const source = "SELECT 'b' AS city, 2 AS id"
	names := []string{"city", "id"}
	const byName = "INSERT INTO ds.t (`city`, `id`) "
	const wrapped = "SELECT `city`, `id` FROM (\n" + source + "\n) AS q"
	tests := []struct {
		name         string
		strategy     pipeline.MaterializationStrategy
		replaceWhere string
		positional   string
		want         string
	}{
		{"append", pipeline.MaterializationStrategyAppend, "", "INSERT INTO ds.t " + source, byName + wrapped},
		{"append with replace_where", pipeline.MaterializationStrategyAppend, "id > 1", "INSERT INTO ds.t REPLACE WHERE id > 1 " + source, byName + "REPLACE WHERE id > 1 " + wrapped},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, "", "INSERT INTO ds.t " + source, byName + wrapped},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, "", "INSERT INTO ds.t " + source, byName + wrapped},
		{"delete+insert", pipeline.MaterializationStrategyDeleteInsert, "", "INSERT INTO ds.t SELECT * FROM __bruin_tmp_", byName + "SELECT `city`, `id` FROM (\nSELECT * FROM __bruin_tmp_"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(false)
			positional, err := m.Render(asset(tt.strategy, tt.replaceWhere), source)
			require.NoError(t, err)
			assert.Contains(t, strings.Join(positional, "\n"), tt.positional, "no names: positional, as before")
			assert.NotContains(t, strings.Join(positional, "\n"), "AS q")

			got, err := m.Render(asset(tt.strategy, tt.replaceWhere).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, strings.Join(got, "\n"), tt.want)
		})
	}
}
