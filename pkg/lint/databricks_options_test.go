package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDatabricksMaterializationAndOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("materialized_view and streaming_table allowed on databricks.sql", func(t *testing.T) {
		t.Parallel()
		for _, matType := range []pipeline.MaterializationType{
			pipeline.MaterializationTypeMaterializedView,
			pipeline.MaterializationTypeStreamingTable,
		} {
			asset := &pipeline.Asset{
				Name: "analytics.obj",
				Type: pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{
					Type: matType,
				},
				Databricks: pipeline.DatabricksConfig{
					LiquidClusteredBy: []string{"id"},
					Schedule:          &pipeline.DatabricksSchedule{Every: "1 HOUR"},
				},
			}
			issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			assert.Empty(t, issues)

			dbxIssues, err := EnsureDatabricksTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			assert.Empty(t, dbxIssues)
		}
	})

	t.Run("streaming_table rejected on bq.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.st_orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeStreamingTable,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "not supported for bq.sql assets")
	})

	t.Run("invalid databricks options caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				PartitionBy: "dt",
			},
			Databricks: pipeline.DatabricksConfig{
				LiquidClusteredBy: []string{"id"},
			},
		}
		issues, err := EnsureDatabricksTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "cannot be combined with materialization.partition_by")
	})
}
