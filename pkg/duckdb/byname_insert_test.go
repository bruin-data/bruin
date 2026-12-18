package duck

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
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
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		}
	}
	byName := "INSERT INTO ds.t (\"city\", \"id\") SELECT \"city\", \"id\" FROM (\n%s\n) AS q"
	tests := []struct {
		strategy pipeline.MaterializationStrategy
		source   string
	}{
		{pipeline.MaterializationStrategyAppend, "SELECT 'b' AS city, 2 AS id"},
		{pipeline.MaterializationStrategyTruncateInsert, "SELECT 'b' AS city, 2 AS id"},
		{pipeline.MaterializationStrategyTimeInterval, "SELECT 'b' AS city, 2 AS id"},
		{pipeline.MaterializationStrategyDeleteInsert, "SELECT * FROM __bruin_tmp_"},
	}
	m := NewMaterializer(false)
	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(tt.strategy), "SELECT 'b' AS city, 2 AS id")
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy).WithInsertColumns([]string{"city", "id"}), "SELECT 'b' AS city, 2 AS id")
			require.NoError(t, err)
			want := byName
			if tt.strategy == pipeline.MaterializationStrategyDeleteInsert {
				assert.Regexp(t, `INSERT INTO ds.t \("city", "id"\) SELECT "city", "id" FROM \(\nSELECT \* FROM __bruin_tmp_\w+\n\) AS q`, got)
				return
			}
			assert.Contains(t, got, want[:len(want)-len("%s\n) AS q")]+tt.source+"\n) AS q")
		})
	}
}

func TestTruncateInsertOtherPlatformsUnchanged(t *testing.T) {
	t.Parallel()
	on := true
	a := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeMotherduckQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTruncateInsert},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
	}
	want, err := ansisql.BuildTruncateInsertQuery(a, "SELECT 1 AS id;")
	require.NoError(t, err)
	got, err := ansisql.BuildTruncateInsertQuery(a.WithInsertColumns([]string{"id"}), "SELECT 1 AS id;")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, "BEGIN TRANSACTION;\nTRUNCATE TABLE ds.t;\nINSERT INTO ds.t SELECT 1 AS id;\nCOMMIT;", got)
}
