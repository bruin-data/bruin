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

func TestDuckDBConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: exports.orders
type: duckdb.sql
materialization:
  type: external
duckdb:
  location: s3://bucket/orders.parquet
  format: parquet
  partition_by: [year]
  options:
    compression: zstd
  create_view: true
  extensions: [httpfs, spatial]
  settings:
    threads: "4"
  attach:
    - path: aux.duckdb
      alias: aux
      type: duckdb
      read_only: true
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "ext.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "ext.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("ext.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeExternal, asset.Materialization.Type)
	assert.Equal(t, "s3://bucket/orders.parquet", asset.DuckDB.Location)
	assert.Equal(t, "parquet", asset.DuckDB.Format)
	assert.Equal(t, []string{"year"}, asset.DuckDB.PartitionBy)
	assert.Equal(t, map[string]string{"compression": "zstd"}, asset.DuckDB.Options)
	require.NotNil(t, asset.DuckDB.CreateView)
	assert.True(t, *asset.DuckDB.CreateView)
	assert.Equal(t, []string{"httpfs", "spatial"}, asset.DuckDB.Extensions)
	assert.Equal(t, map[string]string{"threads": "4"}, asset.DuckDB.Settings)
	require.Len(t, asset.DuckDB.Attach, 1)
	assert.Equal(t, "aux.duckdb", asset.DuckDB.Attach[0].Path)
	assert.True(t, asset.DuckDB.Attach[0].ReadOnly)

	emptyAssetJSON, err := json.Marshal(pipeline.Asset{Name: "x"})
	require.NoError(t, err)
	assert.NotContains(t, string(emptyAssetJSON), `"duckdb"`)
}

func TestPipelineDuckDBDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: duck-pipeline
default:
  type: duckdb.sql
  duckdb:
    extensions: [httpfs]
    settings:
      threads: "4"
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	duckAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		DuckDB: pipeline.DuckDBConfig{
			Extensions: []string{"spatial"},
		},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, []string{"spatial", "httpfs"}, duckAsset.DuckDB.Extensions)
	assert.Equal(t, map[string]string{"threads": "4"}, duckAsset.DuckDB.Settings)

	pgAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery}, &p)
	require.NoError(t, err)
	assert.True(t, pgAsset.DuckDB.IsZero())
}

func TestPipelineDuckDBExportDefaultsOnlyApplyToExternal(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: duck-pipeline
default:
  type: duckdb.sql
  duckdb:
    format: csv
    delimiter: "|"
    partition_by: [year]
    create_view: true
    options:
      header: "true"
    extensions: [httpfs]
    settings:
      threads: "4"
    attach:
      - path: aux.duckdb
        alias: aux
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	tableAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
	}, &p)
	require.NoError(t, err)
	assert.Empty(t, tableAsset.DuckDB.Format)
	assert.Empty(t, tableAsset.DuckDB.Delimiter)
	assert.Empty(t, tableAsset.DuckDB.PartitionBy)
	assert.Nil(t, tableAsset.DuckDB.CreateView)
	assert.Empty(t, tableAsset.DuckDB.Options)
	assert.Equal(t, []string{"httpfs"}, tableAsset.DuckDB.Extensions)
	assert.Equal(t, map[string]string{"threads": "4"}, tableAsset.DuckDB.Settings)
	require.Len(t, tableAsset.DuckDB.Attach, 1)

	externalAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, "csv", externalAsset.DuckDB.Format)
	assert.Equal(t, "|", externalAsset.DuckDB.Delimiter)
	assert.Equal(t, []string{"year"}, externalAsset.DuckDB.PartitionBy)
	require.NotNil(t, externalAsset.DuckDB.CreateView)
	assert.True(t, *externalAsset.DuckDB.CreateView)
	assert.Equal(t, map[string]string{"header": "true"}, externalAsset.DuckDB.Options)
	assert.Equal(t, []string{"httpfs"}, externalAsset.DuckDB.Extensions)
}
