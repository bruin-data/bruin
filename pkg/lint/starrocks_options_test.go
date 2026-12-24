package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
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

	t.Run("view inheriting table defaults from the pipeline passes lint", func(t *testing.T) {
		t.Parallel()
		var p pipeline.Pipeline
		require.NoError(t, yaml.Unmarshal([]byte(`
name: sr
default:
  starrocks:
    table_model: primary_key
    buckets: 8
    refresh_method: ASYNC
`), &p))
		asset := &pipeline.Asset{
			Name:            "analytics.orders_view",
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
		}
		asset, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		issues, err := EnsureStarRocksTableOptionsAreValid(t.Context(), &p, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("aggregate_key value column without aggregation caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name:            "analytics.daily",
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			Columns: []pipeline.Column{
				{Name: "dt", Type: "DATE"},
				{Name: "revenue", Type: "BIGINT"},
			},
			StarRocks: pipeline.StarRocksConfig{TableModel: "aggregate_key", Keys: []string{"dt"}},
		}
		issues, err := EnsureStarRocksTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, `aggregation method for value column "revenue"`)
	})

	t.Run("random distribution asset overriding pipeline hash default passes lint", func(t *testing.T) {
		t.Parallel()
		p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			StarRocks: pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}},
		}}
		asset := &pipeline.Asset{
			Name:            "analytics.logs",
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			StarRocks:       pipeline.StarRocksConfig{DistributedType: "random"},
		}
		asset, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
		require.NoError(t, err)
		issues, err := EnsureStarRocksTableOptionsAreValid(t.Context(), p, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)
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
