package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckDBExternalAndOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("external materialization valid on duckdb.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "exports.orders",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeExternal,
			},
			DuckDB: pipeline.DuckDBConfig{
				Location: "out/orders.parquet",
				Format:   "parquet",
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)

		duckIssues, err := EnsureDuckDBTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, duckIssues)
	})

	t.Run("external materialization rejected on bq.sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "exports.orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeExternal,
			},
		}
		issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "not supported for bq.sql assets")
	})

	t.Run("invalid duckdb options caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable,
			},
			DuckDB: pipeline.DuckDBConfig{
				Location: "out.parquet",
			},
		}
		issues, err := EnsureDuckDBTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "materialization.type: external")
	})
}
