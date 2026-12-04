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

func TestPipelineStarRocksDefaultsSkipOptionsThatDoNotApply(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: sr-pipeline
default:
  type: starrocks.sql
  starrocks:
    engine: OLAP
    table_model: aggregate_key
    keys: [id]
    distributed_by: [id]
    buckets: 8
    order_by: [id]
    aggregations:
      amount: SUM
    indexes:
      - name: idx_status
        columns: [status]
    dynamic_overwrite: true
    refresh_method: ASYNC
    properties:
      replication_num: "3"
    grants:
      SELECT: [viewer_role]
`), &p)
	require.NoError(t, err)
	builder := &pipeline.Builder{}

	t.Run("view inherits only grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Equal(t, pipeline.StarRocksConfig{Grants: map[string][]string{"SELECT": {"viewer_role"}}}, got.StarRocks)
	})

	t.Run("view keeps options set on the asset itself", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key"},
		}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Equal(t, "primary_key", got.StarRocks.TableModel)
	})

	t.Run("materialized view skips table-only defaults", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		sr := got.StarRocks
		assert.Empty(t, sr.Engine)
		assert.Empty(t, sr.TableModel)
		assert.Empty(t, sr.Keys)
		assert.Empty(t, sr.OrderBy)
		assert.Empty(t, sr.Aggregations)
		assert.Empty(t, sr.Indexes)
		assert.Nil(t, sr.DynamicOverwrite)
		assert.Equal(t, []string{"id"}, sr.DistributedBy)
		assert.Equal(t, 8, sr.Buckets)
		assert.Equal(t, "ASYNC", sr.RefreshMethod)
		assert.Equal(t, map[string]string{"replication_num": "3"}, sr.Properties)
	})

	t.Run("table skips refresh_method default", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Empty(t, got.StarRocks.RefreshMethod)
		assert.Equal(t, "aggregate_key", got.StarRocks.TableModel)
		assert.Equal(t, map[string]string{"amount": "SUM"}, got.StarRocks.Aggregations)
	})
}
