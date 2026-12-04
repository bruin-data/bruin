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

func TestDuckDBTableOptionsLintRendersTemplates(t *testing.T) {
	t.Parallel()

	newPipeline := func(format string) *pipeline.Pipeline {
		return &pipeline.Pipeline{
			Name: "pipe",
			Variables: pipeline.Variables{
				"format": map[string]any{"type": "string", "default": format},
			},
		}
	}
	newAsset := func() *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "exports.orders",
			Type:            pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
			DuckDB: pipeline.DuckDBConfig{
				Location: "out/{{ start_date }}/orders.parquet",
				Format:   "{{ var.format }}",
			},
		}
	}

	t.Run("valid templated format passes", func(t *testing.T) {
		t.Parallel()
		asset := newAsset()
		issues, err := EnsureDuckDBTableOptionsAreValid(t.Context(), newPipeline("parquet"), asset)
		require.NoError(t, err)
		assert.Empty(t, issues)
		assert.Equal(t, "{{ var.format }}", asset.DuckDB.Format, "the asset itself must not be mutated")
		assert.Equal(t, "out/{{ start_date }}/orders.parquet", asset.DuckDB.Location)
	})

	t.Run("invalid rendered format fails", func(t *testing.T) {
		t.Parallel()
		issues, err := EnsureDuckDBTableOptionsAreValid(t.Context(), newPipeline("avro"), newAsset())
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, `duckdb.format "avro" is not supported`)
	})

	t.Run("render failure is reported as an issue", func(t *testing.T) {
		t.Parallel()
		asset := newAsset()
		asset.DuckDB.Format = "{{ var.format "
		issues, err := EnsureDuckDBTableOptionsAreValid(t.Context(), newPipeline("parquet"), asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "failed to render duckdb settings")
	})
}
