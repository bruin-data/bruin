package snowflake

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
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
			},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id, 3 AS "MyId"`
	// the names arrive in their stored form: unquoted ones in upper case, quoted ones as written
	names := []string{"CITY", "ID", "MyId"}
	const list = `"CITY", "ID", "MyId"`
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		want     string
	}{
		{"append", pipeline.MaterializationStrategyAppend, "INSERT INTO ds.t (" + list + ") SELECT " + list + " FROM (\n" + source + "\n) AS q"},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, "INSERT INTO ds.t (" + list + ") SELECT " + list + " FROM (\n" + source + "\n) AS q"},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, "INSERT INTO ds.t (" + list + ") SELECT " + list + " FROM (\n" + source + "\n) AS q"},
		{"delete+insert", pipeline.MaterializationStrategyDeleteInsert, ""},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy), source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy).WithInsertColumns(names), source)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Regexp(t, `INSERT INTO ds.t \("CITY", "ID", "MyId"\) SELECT "CITY", "ID", "MyId" FROM \(`+"\n"+`SELECT \* FROM __bruin_tmp_\w+`+"\n"+`\) AS q`, got)
				return
			}
			assert.Contains(t, got, tt.want)
		})
	}
}
