package fabric

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Merge deletes the matching rows before inserting. Its keys match NULL to NULL unless they are declared
// `nullable: false`; the standalone delete+insert strategy keeps the plain `=`.
func TestMergeMatchesNullKeys(t *testing.T) {
	t.Parallel()

	const (
		plainID        = "[dbo].[Sales].[id] = [dbo].[Sales__bruin_tmp].[id]"
		plainRegion    = "[dbo].[Sales].[region] = [dbo].[Sales__bruin_tmp].[region]"
		nullSafeID     = "CHECKSUM(CASE WHEN 1 = 0 THEN [dbo].[Sales__bruin_tmp].[id] ELSE [dbo].[Sales].[id] END) = CHECKSUM(CASE WHEN 1 = 0 THEN [dbo].[Sales].[id] ELSE [dbo].[Sales__bruin_tmp].[id] END) AND (" + plainID + " OR ([dbo].[Sales].[id] IS NULL AND [dbo].[Sales__bruin_tmp].[id] IS NULL))"
		nullSafeRegion = "CHECKSUM(CASE WHEN 1 = 0 THEN [dbo].[Sales__bruin_tmp].[region] ELSE [dbo].[Sales].[region] END) = CHECKSUM(CASE WHEN 1 = 0 THEN [dbo].[Sales].[region] ELSE [dbo].[Sales__bruin_tmp].[region] END) AND (" + plainRegion + " OR ([dbo].[Sales].[region] IS NULL AND [dbo].[Sales__bruin_tmp].[region] IS NULL))"
	)

	no, yes := false, true
	notNull, nullable := pipeline.DefaultTrueBool{Value: &no}, pipeline.DefaultTrueBool{Value: &yes}

	tests := []struct {
		name       string
		strategy   pipeline.MaterializationStrategy
		id, region pipeline.DefaultTrueBool
		where      string
	}{
		{name: "all keys nullable by default", strategy: pipeline.MaterializationStrategyMerge, where: nullSafeID + " AND " + nullSafeRegion},
		{name: "all keys declared nullable", strategy: pipeline.MaterializationStrategyMerge, id: nullable, region: nullable, where: nullSafeID + " AND " + nullSafeRegion},
		{name: "one key not nullable", strategy: pipeline.MaterializationStrategyMerge, id: notNull, where: plainID + " AND " + nullSafeRegion},
		{name: "all keys not nullable", strategy: pipeline.MaterializationStrategyMerge, id: notNull, region: notNull, where: plainID + " AND " + plainRegion},
		{name: "delete+insert is unchanged", strategy: pipeline.MaterializationStrategyDeleteInsert, where: plainID + " AND " + plainRegion},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name:            "dbo.Sales",
				Type:            pipeline.AssetTypeFabricQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: tt.strategy},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Nullable: tt.id},
					{Name: "region", PrimaryKey: true, Nullable: tt.region},
					{Name: "amount"},
				},
			}

			got, err := NewMaterializer(false).Render(asset, "SELECT id, region, amount FROM src")
			require.NoError(t, err)
			assert.Equal(t, "DROP TABLE IF EXISTS [dbo].[Sales__bruin_tmp];\n"+
				"CREATE TABLE [dbo].[Sales__bruin_tmp] AS\n"+
				"SELECT id, region, amount FROM src;\n"+
				"DELETE FROM [dbo].[Sales] WHERE EXISTS (\n"+
				"  SELECT 1 FROM [dbo].[Sales__bruin_tmp] WHERE "+tt.where+"\n"+
				");\n"+
				"INSERT INTO [dbo].[Sales] SELECT * FROM [dbo].[Sales__bruin_tmp];\n"+
				"DROP TABLE IF EXISTS [dbo].[Sales__bruin_tmp];", got)
		})
	}
}
