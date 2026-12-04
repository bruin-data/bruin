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
}

func TestEnsureAthenaTableOptionsAreValidHiveDDLPartitions(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.events",
		Type: pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyDDL,
		},
		Athena:  pipeline.AthenaConfig{TableType: "hive", PartitionedBy: []string{"dt"}},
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
