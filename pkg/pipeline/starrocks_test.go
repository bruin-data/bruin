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

func TestStarRocksExtendedConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.mv_orders
type: starrocks.sql
materialization:
  type: materialized_view
starrocks:
  distributed_by: [order_id]
  buckets: 8
  partition_by: [order_date]
  partition_type: RANGE
  refresh_method: ASYNC
  properties:
    replication_num: "3"
  grants:
    SELECT:
      - analyst_role
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "mv.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "mv.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("mv.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeMaterializedView, asset.Materialization.Type)
	assert.Equal(t, []string{"order_id"}, asset.StarRocks.DistributedBy)
	assert.Equal(t, 8, asset.StarRocks.Buckets)
	assert.Equal(t, []string{"order_date"}, asset.StarRocks.PartitionBy)
	assert.Equal(t, "RANGE", asset.StarRocks.PartitionType)
	assert.Equal(t, "ASYNC", asset.StarRocks.RefreshMethod)
	assert.Equal(t, map[string]string{"replication_num": "3"}, asset.StarRocks.Properties)
	assert.Equal(t, map[string][]string{"SELECT": {"analyst_role"}}, asset.StarRocks.Grants)

	marshaled, err := json.Marshal(asset.StarRocks)
	require.NoError(t, err)
	var roundTrip pipeline.StarRocksConfig
	require.NoError(t, json.Unmarshal(marshaled, &roundTrip))
	assert.Equal(t, asset.StarRocks, roundTrip)
}

func TestPipelineStarRocksExtendedDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: sr-pipeline
default:
  type: starrocks.sql
  starrocks:
    engine: OLAP
    distributed_by: [id]
    dynamic_overwrite: true
    indexes:
      - name: idx_status
        columns: [status]
        type: BITMAP
    grants:
      SELECT:
        - viewer_role
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	a1, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)
	assert.Equal(t, "OLAP", a1.StarRocks.Engine)
	assert.Equal(t, []string{"id"}, a1.StarRocks.DistributedBy)
	require.NotNil(t, a1.StarRocks.DynamicOverwrite)
	assert.True(t, *a1.StarRocks.DynamicOverwrite)
	require.Len(t, a1.StarRocks.Indexes, 1)
	assert.Equal(t, "idx_status", a1.StarRocks.Indexes[0].Name)

	a1.StarRocks.Indexes[0].Columns[0] = "mutated"
	assert.Equal(t, "status", p.DefaultValues.StarRocks.Indexes[0].Columns[0])
}
