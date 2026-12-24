package clickhouse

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
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeClickHouse,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			Columns:         []pipeline.Column{{Name: "id", Type: "Int64", PrimaryKey: true}},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		}
	}
	const source = "SELECT 'b' AS City, 2 AS id"
	// ClickHouse names are case-sensitive: kept as written
	names := []string{"City", "id"}
	const byName = `INSERT INTO ds.t ("City", "id") `
	const wrapped = `SELECT "City", "id" FROM (` + "\n" + source + "\n) AS q"
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		cluster  string
		want     string
	}{
		{"append", pipeline.MaterializationStrategyAppend, "", byName + wrapped},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, "", byName + wrapped},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, "", byName + "SETTINGS insert_deduplicate = 0 " + wrapped},
		{"delete+insert", pipeline.MaterializationStrategyDeleteInsert, "", byName + `SETTINGS insert_deduplicate = 0 SELECT "City", "id" FROM (` + "\nSELECT * FROM ds.__bruin_tmp_"},
		{"merge", pipeline.MaterializationStrategyMerge, "", byName + `SETTINGS insert_deduplicate = 0 SELECT "City", "id" FROM (` + "\nSELECT * FROM ds.__bruin_tmp_"},
		{"merge: the LIMIT 0 probe too", pipeline.MaterializationStrategyMerge, "", byName + `SELECT "City", "id" FROM (` + "\nSELECT * FROM ds.__bruin_tmp_"},
		{"truncate+insert on a cluster", pipeline.MaterializationStrategyTruncateInsert, "c1", byName + wrapped},
		{"time_interval on a cluster", pipeline.MaterializationStrategyTimeInterval, "c1", byName + "SETTINGS insert_deduplicate = 0 " + wrapped},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(false, tt.cluster)
			positional, err := m.Render(asset(tt.strategy), source)
			require.NoError(t, err)
			assert.NotContains(t, strings.Join(positional, "\n"), "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, strings.Join(got, "\n"), tt.want)
		})
	}
}
