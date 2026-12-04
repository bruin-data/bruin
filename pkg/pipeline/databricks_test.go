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

func TestDatabricksConfigParsingAndSerialization(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.mv_orders
type: databricks.sql
materialization:
  type: materialized_view
databricks:
  file_format: delta
  location_root: s3://bucket/root
  liquid_clustered_by: [order_date, customer_id]
  tblproperties:
    delta.autoOptimize.optimizeWrite: "true"
  tags:
    env: prod
  schedule:
    cron: "0 0 * * * ?"
    timezone: UTC
  grants:
    SELECT:
      - analysts
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "mv.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "mv.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("mv.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeMaterializedView, asset.Materialization.Type)
	assert.Equal(t, "delta", asset.Databricks.FileFormat)
	assert.Equal(t, "s3://bucket/root", asset.Databricks.LocationRoot)
	assert.Equal(t, []string{"order_date", "customer_id"}, asset.Databricks.LiquidClusteredBy)
	require.NotNil(t, asset.Databricks.Schedule)
	assert.Equal(t, "0 0 * * * ?", asset.Databricks.Schedule.Cron)
	assert.Equal(t, "UTC", asset.Databricks.Schedule.Timezone)
	assert.Equal(t, map[string]string{"delta.autoOptimize.optimizeWrite": "true"}, asset.Databricks.TblProperties)
	assert.Equal(t, map[string]string{"env": "prod"}, asset.Databricks.Tags)
	assert.Equal(t, map[string][]string{"SELECT": {"analysts"}}, asset.Databricks.Grants)

	// Empty DatabricksConfig omits from Asset JSON via omitzero
	emptyAssetJSON, err := json.Marshal(pipeline.Asset{Name: "x"})
	require.NoError(t, err)
	assert.NotContains(t, string(emptyAssetJSON), `"databricks"`)
}

func TestPipelineDatabricksDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: dbx-pipeline
default:
  type: databricks.sql
  databricks:
    file_format: delta
    location_root: s3://bucket/root
    tblproperties:
      delta.autoOptimize.optimizeWrite: "true"
    tags:
      env: prod
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	dbxAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)
	assert.Equal(t, "delta", dbxAsset.Databricks.FileFormat)
	assert.Equal(t, "s3://bucket/root", dbxAsset.Databricks.LocationRoot)
	assert.Equal(t, map[string]string{"env": "prod"}, dbxAsset.Databricks.Tags)

	// Non-Databricks asset does not inherit databricks defaults
	pgAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery}, &p)
	require.NoError(t, err)
	assert.True(t, pgAsset.Databricks.IsZero())
}
