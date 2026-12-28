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

func TestSnowflakeExtendedConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.dt_orders
type: sf.sql
materialization:
  type: dynamic_table
  cluster_by: [order_date]
snowflake:
  warehouse: COMPUTE_WH
  transient: true
  copy_grants: true
  data_retention_time_in_days: 7
  change_tracking: true
  query_tag: dbt_parity_run
  target_lag: 30 minutes
  refresh_mode: INCREMENTAL
  initialize: ON_CREATE
  row_access_policy: sec.region_policy ON (region)
  tags:
    env: prod
  grants:
    SELECT:
      - ANALYST_ROLE
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "dt.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "dt.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("dt.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeDynamicTable, asset.Materialization.Type)
	assert.Equal(t, "COMPUTE_WH", asset.Snowflake.Warehouse)
	require.NotNil(t, asset.Snowflake.Transient)
	assert.True(t, *asset.Snowflake.Transient)
	require.NotNil(t, asset.Snowflake.CopyGrants)
	assert.True(t, *asset.Snowflake.CopyGrants)
	require.NotNil(t, asset.Snowflake.DataRetentionTimeInDays)
	assert.Equal(t, 7, *asset.Snowflake.DataRetentionTimeInDays)
	assert.Equal(t, "dbt_parity_run", asset.Snowflake.QueryTag)
	assert.Equal(t, "30 minutes", asset.Snowflake.TargetLag)
	assert.Equal(t, "INCREMENTAL", asset.Snowflake.RefreshMode)
	assert.Equal(t, "ON_CREATE", asset.Snowflake.Initialize)
	assert.Equal(t, "sec.region_policy ON (region)", asset.Snowflake.RowAccessPolicy)
	assert.Equal(t, map[string]string{"env": "prod"}, asset.Snowflake.Tags)
	assert.Equal(t, map[string][]string{"SELECT": {"ANALYST_ROLE"}}, asset.Snowflake.Grants)

	marshaled, err := json.Marshal(asset.Snowflake)
	require.NoError(t, err)
	var roundTrip pipeline.SnowflakeConfig
	require.NoError(t, json.Unmarshal(marshaled, &roundTrip))
	assert.Equal(t, asset.Snowflake, roundTrip)
}

func TestPipelineSnowflakeDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: sf-pipeline
default:
  type: sf.sql
  snowflake:
    warehouse: DEFAULT_WH
    transient: true
    copy_grants: true
    query_tag: core_pipeline
    tags:
      env: prod
    grants:
      SELECT:
        - VIEWER_ROLE
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	a1, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Snowflake: pipeline.SnowflakeConfig{
			Warehouse: "OVERRIDE_WH",
			Tags:      map[string]string{"team": "finance"},
		},
	}, &p)
	require.NoError(t, err)
	a2, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)

	assert.Equal(t, "OVERRIDE_WH", a1.Snowflake.Warehouse)
	assert.Equal(t, "DEFAULT_WH", a2.Snowflake.Warehouse)
	assert.Equal(t, "core_pipeline", a1.Snowflake.QueryTag)
	assert.Equal(t, map[string]string{"env": "prod", "team": "finance"}, a1.Snowflake.Tags)
	a1.Snowflake.Grants["SELECT"][0] = "MUTATED"
	assert.Equal(t, "VIEWER_ROLE", p.DefaultValues.Snowflake.Grants["SELECT"][0])
}
