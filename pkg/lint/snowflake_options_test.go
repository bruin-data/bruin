package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnowflakeDynamicTableAndOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("dynamic_table valid on sf.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:      pipeline.MaterializationTypeDynamicTable,
				ClusterBy: []string{"order_date"},
			},
			Snowflake: pipeline.SnowflakeConfig{
				TargetLag: "1 hour",
				Warehouse: "COMPUTE_WH",
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)

		sfIssues, err := EnsureSnowflakeTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, sfIssues)
	})

	t.Run("dynamic_table rejected on bq.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeDynamicTable,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "not supported for bq.sql assets")
	})

	t.Run("missing target_lag caught by snowflake lint rule", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeDynamicTable,
			},
			Snowflake: pipeline.SnowflakeConfig{
				Warehouse: "COMPUTE_WH",
			},
		}
		issues, err := EnsureSnowflakeTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "snowflake.target_lag is required")
	})

	t.Run("dynamic_table without a snowflake block caught by snowflake lint rule", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeDynamicTable,
			},
		}
		issues, err := EnsureSnowflakeTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "snowflake.target_lag is required")
	})
}
