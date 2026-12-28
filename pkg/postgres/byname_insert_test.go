package postgres

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	asset := func(typ pipeline.AssetType, strategy pipeline.MaterializationStrategy, enabled bool) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.MyTable",
			Type: typ,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
			},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id, 3 AS "MyId"`
	names := []string{"city", "id", "MyId"}
	const columns = `"ds"."MyTable" ("city", "id", "MyId") SELECT "city", "id", "MyId" FROM (` + "\n"
	m := NewMaterializer(false)
	for _, typ := range []pipeline.AssetType{pipeline.AssetTypePostgresQuery, pipeline.AssetTypeRedshiftQuery} {
		for _, strategy := range []pipeline.MaterializationStrategy{
			pipeline.MaterializationStrategyAppend,
			pipeline.MaterializationStrategyTruncateInsert,
			pipeline.MaterializationStrategyTimeInterval,
			pipeline.MaterializationStrategyDeleteInsert,
		} {
			t.Run(string(typ)+"/"+string(strategy), func(t *testing.T) {
				t.Parallel()
				// delete+insert inserts from its temp table
				positional := `INSERT INTO "ds"."MyTable" ` + source
				// a query that names its columns goes unwrapped, so a string literal still takes the column's type
				byName := `INSERT INTO "ds"."MyTable" ("city", "id", "MyId")` + "\n" + source
				if strategy == pipeline.MaterializationStrategyDeleteInsert {
					positional = `INSERT INTO "ds"."MyTable" SELECT * FROM __bruin_tmp_`
					byName = `INSERT INTO ` + columns + "SELECT * FROM __bruin_tmp_"
				}

				got, err := m.Render(asset(typ, strategy, true), source)
				require.NoError(t, err)
				assert.Contains(t, got, positional, "no names: positional")

				got, err = m.Render(asset(typ, strategy, false).WithInsertColumns(names), source)
				require.NoError(t, err)
				assert.Contains(t, got, positional, "setting off: positional even with names")

				got, err = m.Render(asset(typ, strategy, true).WithInsertColumns(names), source)
				require.NoError(t, err)
				assert.Contains(t, got, byName)
			})
		}
	}
}
