package vertica

import (
	"regexp"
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
			Type: pipeline.AssetTypeVerticaQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id, 3 AS MyId`
	names := []string{"city", "id", "MyId"}
	const list = `("city", "id", "MyId") SELECT "city", "id", "MyId" FROM (`
	tests := []struct {
		strategy   pipeline.MaterializationStrategy
		positional string
		byName     string
	}{
		{pipeline.MaterializationStrategyAppend, "INSERT INTO ds.t " + source, "INSERT INTO ds.t " + list + "\n" + source + "\n) AS q"},
		{pipeline.MaterializationStrategyTruncateInsert, "INSERT INTO ds.t " + source, "INSERT INTO ds.t " + list + "\n" + source + "\n) AS q"},
		{pipeline.MaterializationStrategyTimeInterval, "INSERT INTO ds.t " + source, "INSERT INTO ds.t " + list + "\n" + source + "\n) AS q"},
		{pipeline.MaterializationStrategyDeleteInsert, "INSERT INTO ds.t SELECT * FROM __bruin_tmp_", "INSERT INTO ds.t " + list + "\nSELECT * FROM __bruin_tmp_"},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy, true), source)
			require.NoError(t, err)
			assert.Contains(t, positional, tt.positional, "no names: positional")

			off, err := m.Render(asset(tt.strategy, false).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, off, tt.positional, "setting off: positional even with names")
			assert.NotContains(t, off, list)

			got, err := m.Render(asset(tt.strategy, true).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, got, tt.byName)
			if tt.strategy == pipeline.MaterializationStrategyDeleteInsert {
				assert.Regexp(t, regexp.MustCompile(`SELECT \* FROM __bruin_tmp_\w+\n\) AS q`), got)
			}
		})
	}
}
