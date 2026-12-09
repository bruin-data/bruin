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
	dbxAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
	}, &p)
	require.NoError(t, err)
	assert.Equal(t, "delta", dbxAsset.Databricks.FileFormat)
	assert.Equal(t, "s3://bucket/root", dbxAsset.Databricks.LocationRoot)
	assert.Equal(t, map[string]string{"env": "prod"}, dbxAsset.Databricks.Tags)

	// Non-Databricks asset does not inherit databricks defaults
	pgAsset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery}, &p)
	require.NoError(t, err)
	assert.True(t, pgAsset.Databricks.IsZero())
}

func TestPipelineDatabricksDefaultsByMaterialization(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: dbx-pipeline
default:
  type: databricks.sql
  databricks:
    file_format: delta
    location_root: s3://bucket/root
    liquid_clustered_by: [event_date]
    zorder: [user_id]
    optimize: true
    merge_with_schema_evolution: true
    replace_where: "event_date >= '2024-01-01'"
    schedule:
      every: 1 HOUR
    tblproperties:
      delta.appendOnly: "true"
    tags:
      env: prod
    grants:
      SELECT: [analysts]
`), &p)
	require.NoError(t, err)
	builder := &pipeline.Builder{}

	setup := func(t *testing.T, asset *pipeline.Asset) *pipeline.Asset {
		t.Helper()
		out, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		return out
	}

	t.Run("view inherits only properties, tags and grants", func(t *testing.T) {
		t.Parallel()
		view := setup(t, &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}})
		assert.Equal(t, pipeline.DatabricksConfig{
			TblProperties: map[string]string{"delta.appendOnly": "true"},
			Tags:          map[string]string{"env": "prod"},
			Grants:        map[string][]string{"SELECT": {"analysts"}},
		}, view.Databricks)
	})

	t.Run("materialized view inherits clustering and schedule but not storage", func(t *testing.T) {
		t.Parallel()
		mv := setup(t, &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView}})
		assert.Equal(t, []string{"event_date"}, mv.Databricks.LiquidClusteredBy)
		require.NotNil(t, mv.Databricks.Schedule)
		assert.Equal(t, "1 HOUR", mv.Databricks.Schedule.Every)
		assert.Empty(t, mv.Databricks.FileFormat)
		assert.Empty(t, mv.Databricks.LocationRoot)
		assert.Empty(t, mv.Databricks.ZOrder)
		assert.Nil(t, mv.Databricks.Optimize)
		assert.Empty(t, mv.Databricks.ReplaceWhere)
	})

	t.Run("table inherits storage but not schedule; replace_where only for append", func(t *testing.T) {
		t.Parallel()
		tbl := setup(t, &pipeline.Asset{Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyMerge,
		}})
		assert.Equal(t, "delta", tbl.Databricks.FileFormat)
		assert.Equal(t, "s3://bucket/root", tbl.Databricks.LocationRoot)
		assert.Equal(t, []string{"event_date"}, tbl.Databricks.LiquidClusteredBy)
		assert.Equal(t, []string{"user_id"}, tbl.Databricks.ZOrder)
		require.NotNil(t, tbl.Databricks.MergeWithSchemaEvolution)
		assert.True(t, *tbl.Databricks.MergeWithSchemaEvolution)
		assert.Nil(t, tbl.Databricks.Schedule)
		assert.Empty(t, tbl.Databricks.ReplaceWhere)

		appendTbl := setup(t, &pipeline.Asset{Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyAppend,
		}})
		assert.Equal(t, "event_date >= '2024-01-01'", appendTbl.Databricks.ReplaceWhere)
	})

	t.Run("explicit location skips inherited location_root", func(t *testing.T) {
		t.Parallel()
		tbl := setup(t, &pipeline.Asset{
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			Databricks:      pipeline.DatabricksConfig{Location: "s3://other/orders"},
		})
		assert.Equal(t, "s3://other/orders", tbl.Databricks.Location)
		assert.Empty(t, tbl.Databricks.LocationRoot)
	})

	t.Run("asset layout blocks inherited layout", func(t *testing.T) {
		t.Parallel()
		tbl := setup(t, &pipeline.Asset{Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			PartitionBy: "event_date",
		}})
		assert.Empty(t, tbl.Databricks.LiquidClusteredBy)
		assert.Empty(t, tbl.Databricks.ZOrder)
		assert.Equal(t, "delta", tbl.Databricks.FileFormat)
	})

	t.Run("non-materialized asset inherits nothing", func(t *testing.T) {
		t.Parallel()
		asset := setup(t, &pipeline.Asset{})
		assert.True(t, asset.Databricks.IsZero())
	})
}
