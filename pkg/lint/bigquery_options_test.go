package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBigQueryMaterializedViewAndExtendedOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("materialized_view allowed on bq.sql", func(t *testing.T) {
		t.Parallel()
		enableRefresh := true
		asset := &pipeline.Asset{
			Name: "analytics.mv_orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeMaterializedView,
				PartitionBy: "DATE(ts)",
				ClusterBy:   []string{"country"},
			},
			BigQuery: pipeline.BigQueryConfig{
				EnableRefresh: &enableRefresh,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)

		bqIssues, err := EnsureBigQueryTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, bqIssues)
	})

	t.Run("materialized_view rejected on pg.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_orders",
			Type: pipeline.AssetTypePostgresQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "not supported for pg.sql assets")
	})

	t.Run("materialized_view rejects strategy", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeMaterializedView,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "not supported for materialized views")
	})

	t.Run("invalid bigquery options caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable,
			},
			BigQuery: pipeline.BigQueryConfig{
				Priority: "invalid",
			},
		}
		issues, err := EnsureBigQueryTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "bigquery.priority")
	})
}
