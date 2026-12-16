package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAthenaOptionsLint(t *testing.T) {
	t.Parallel()

	t.Run("valid hive athena options pass lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable,
			},
			Athena: pipeline.AthenaConfig{
				TableType:   "hive",
				Format:      "parquet",
				BucketedBy:  []string{"id"},
				BucketCount: 8,
			},
		}
		issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("bucketing on iceberg caught by lint", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable,
			},
			Athena: pipeline.AthenaConfig{
				BucketedBy:  []string{"id"},
				BucketCount: 8,
			},
		}
		issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "only supported when athena.table_type is 'hive'")
	})

	t.Run("duckdb engine rejects merge and optimize in lint", func(t *testing.T) {
		t.Parallel()
		opt := true
		for name, asset := range map[string]*pipeline.Asset{
			"merge": {
				Name: "analytics.orders",
				Type: pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Athena: pipeline.AthenaConfig{Engine: "duckdb"},
			},
			"optimize": {
				Name: "analytics.orders",
				Type: pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
				Athena: pipeline.AthenaConfig{Engine: "duckdb", Optimize: &opt},
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
				require.NoError(t, err)
				require.Len(t, issues, 1)
				assert.Contains(t, issues[0].Description, "Athena DuckDB")
			})
		}
	})
}

func TestEnsureAthenaTableOptionsAreValidHiveDDLPartitions(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.events",
		Type: pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			Strategy:    pipeline.MaterializationStrategyDDL,
			PartitionBy: "dt",
		},
		Athena:  pipeline.AthenaConfig{TableType: "hive"},
		Columns: []pipeline.Column{{Name: "id", Type: "BIGINT"}},
	}
	issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Contains(t, issues[0].Description, `partition column "dt" to be declared in columns with a type`)

	asset.Columns = append(asset.Columns, pipeline.Column{Name: "dt", Type: "STRING"})
	issues, err = EnsureAthenaTableOptionsAreValid(t.Context(), &pipeline.Pipeline{}, asset)
	require.NoError(t, err)
	assert.Empty(t, issues)
}

func TestAthenaTableOptionsLintRendersTemplates(t *testing.T) {
	t.Parallel()

	newPipeline := func(tableType string) *pipeline.Pipeline {
		return &pipeline.Pipeline{
			Name: "pipe",
			Variables: pipeline.Variables{
				"table_type": map[string]any{"type": "string", "default": tableType},
			},
		}
	}
	newAsset := func() *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			Athena: pipeline.AthenaConfig{
				Location:  "s3://lake/{{ start_date }}/orders",
				TableType: "{{ var.table_type }}",
			},
		}
	}

	t.Run("valid templated table type passes", func(t *testing.T) {
		t.Parallel()
		asset := newAsset()
		issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), newPipeline("hive"), asset)
		require.NoError(t, err)
		assert.Empty(t, issues)
		assert.Equal(t, "{{ var.table_type }}", asset.Athena.TableType, "the asset itself must not be mutated")
		assert.Equal(t, "s3://lake/{{ start_date }}/orders", asset.Athena.Location)
	})

	t.Run("invalid rendered table type fails", func(t *testing.T) {
		t.Parallel()
		issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), newPipeline("delta"), newAsset())
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, `athena.table_type must be 'iceberg' or 'hive', got "delta"`)
	})

	t.Run("render failure is reported as an issue", func(t *testing.T) {
		t.Parallel()
		asset := newAsset()
		asset.Athena.TableType = "{{ var.table_type "
		issues, err := EnsureAthenaTableOptionsAreValid(t.Context(), newPipeline("hive"), asset)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "failed to render athena settings")
	})
}
