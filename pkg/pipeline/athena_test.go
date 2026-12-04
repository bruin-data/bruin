package pipeline_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestAthenaExtendedConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.orders
type: athena.sql
materialization:
  type: table
athena:
  location: s3://custom-bucket/orders
  table_type: iceberg
  format: parquet
  write_compression: zstd
  partitioned_by: [day(order_ts), region]
  table_properties:
    vacuum_max_snapshot_age_seconds: "86400"
  workgroup: analytics_wg
  optimize: true
  vacuum: true
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "orders.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "orders.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("orders.sql")
	require.NoError(t, err)
	assert.Equal(t, "s3://custom-bucket/orders", asset.Athena.Location)
	assert.Equal(t, "iceberg", asset.Athena.TableType)
	assert.Equal(t, "parquet", asset.Athena.Format)
	assert.Equal(t, "zstd", asset.Athena.WriteCompression)
	assert.Equal(t, []string{"day(order_ts)", "region"}, asset.Athena.PartitionedBy)
	assert.Equal(t, map[string]string{"vacuum_max_snapshot_age_seconds": "86400"}, asset.Athena.TableProperties)
	assert.Equal(t, "analytics_wg", asset.Athena.Workgroup)
	require.NotNil(t, asset.Athena.Optimize)
	assert.True(t, *asset.Athena.Optimize)
	require.NotNil(t, asset.Athena.Vacuum)
	assert.True(t, *asset.Athena.Vacuum)

	marshaled, err := json.Marshal(asset.Athena)
	require.NoError(t, err)
	var roundTrip pipeline.AthenaConfig
	require.NoError(t, json.Unmarshal(marshaled, &roundTrip))
	assert.Equal(t, asset.Athena, roundTrip)
}

func TestAthenaLegacyQueryResultsPathAlias(t *testing.T) {
	t.Parallel()

	asset, err := pipeline.ConvertYamlToTask([]byte(`
name: analytics.orders
type: athena.sql
athena:
  query_results_path: s3://legacy-bucket/path
`))
	require.NoError(t, err)
	assert.Equal(t, "s3://legacy-bucket/path", asset.Athena.Location)
}

func TestPipelineAthenaDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: athena-pipeline
default:
  type: athena.sql
  athena:
    workgroup: default_wg
    format: parquet
    write_compression: zstd
    table_properties:
      write_target_data_file_size_bytes: "536870912"
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	a1, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Athena: pipeline.AthenaConfig{
			Workgroup: "override_wg",
		},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, "override_wg", a1.Athena.Workgroup)
	assert.Equal(t, "parquet", a1.Athena.Format)
	assert.Equal(t, "zstd", a1.Athena.WriteCompression)
	assert.Equal(t, map[string]string{"write_target_data_file_size_bytes": "536870912"}, a1.Athena.TableProperties)
}

func TestPipelineAthenaDefaultsSkipTableOptionsForViews(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: athena-pipeline
default:
  type: athena.sql
  athena:
    location: s3://lake/default
    workgroup: default_wg
    table_type: iceberg
    format: parquet
    write_compression: zstd
    partitioned_by: [dt]
    table_properties:
      write_target_data_file_size_bytes: "536870912"
    optimize: true
    vacuum: true
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	view, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, pipeline.AthenaConfig{
		Location:  "s3://lake/default",
		Workgroup: "default_wg",
	}, view.Athena)

	table, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, "default_wg", table.Athena.Workgroup)
	assert.Equal(t, "parquet", table.Athena.Format)
	assert.Equal(t, []string{"dt"}, table.Athena.PartitionedBy)
	require.NotNil(t, table.Athena.Optimize)
	assert.True(t, *table.Athena.Optimize)
}

func TestPipelineAthenaDefaultPartitionsYieldToAssetPartitionBy(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: athena-pipeline
default:
  type: athena.sql
  athena:
    partitioned_by: [region]
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	explicit, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, PartitionBy: "event_date"},
	}, &p)
	require.NoError(t, err)
	assert.Empty(t, explicit.Athena.PartitionedBy, "the asset's own partition_by must not be overridden by the default")
	assert.Equal(t, "event_date", explicit.Materialization.PartitionBy)

	inherited, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, []string{"region"}, inherited.Athena.PartitionedBy)
}
