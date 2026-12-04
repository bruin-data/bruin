package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStarRocksMaterializedViewAndOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("materialized_view valid on starrocks.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_orders",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
			StarRocks: pipeline.StarRocksConfig{
				DistributedBy: []string{"order_id"},
				RefreshMethod: "ASYNC",
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)

		srIssues, err := EnsureStarRocksTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, srIssues)
	})

	t.Run("invalid starrocks options caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable,
			},
			StarRocks: pipeline.StarRocksConfig{
				RefreshMethod: "ASYNC",
			},
		}
		issues, err := EnsureStarRocksTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "starrocks.refresh_method")
	})
}
