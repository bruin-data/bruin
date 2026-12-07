package snowflake

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sfBoolPtr(v bool) *bool { return &v }
func sfIntPtr(v int) *int    { return &v }

func TestSnowflakeDynamicTableMaterialization(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("basic dynamic table", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeDynamicTable,
			},
			Snowflake: pipeline.SnowflakeConfig{
				TargetLag: "1 hour",
				Warehouse: "COMPUTE_WH",
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders")
		require.NoError(t, err)
		want := "CREATE OR REPLACE DYNAMIC TABLE analytics.dt_orders\n" +
			"TARGET_LAG = '1 hour'\n" +
			"WAREHOUSE = COMPUTE_WH\n" +
			"AS\n" +
			"SELECT * FROM raw.orders"
		assert.Equal(t, want, got)
	})

	t.Run("transient dynamic table with downstream lag, refresh_mode, initialize, cluster, retention, tags, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dt_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:      pipeline.MaterializationTypeDynamicTable,
				ClusterBy: []string{"order_date", "country"},
			},
			Snowflake: pipeline.SnowflakeConfig{
				Transient:               sfBoolPtr(true),
				TargetLag:               "downstream",
				Warehouse:               "TRANSFORM_WH",
				RefreshMode:             "incremental",
				Initialize:              "on_create",
				CopyGrants:              sfBoolPtr(true),
				DataRetentionTimeInDays: sfIntPtr(7),
				ChangeTracking:          sfBoolPtr(true),
				Tags:                    map[string]string{"cost_center": "eng"},
				Grants:                  map[string][]string{"select": {"ANALYST_ROLE"}},
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders")
		require.NoError(t, err)
		want := "CREATE OR REPLACE TRANSIENT DYNAMIC TABLE analytics.dt_orders\n" +
			"TARGET_LAG = DOWNSTREAM\n" +
			"WAREHOUSE = TRANSFORM_WH\n" +
			"REFRESH_MODE = INCREMENTAL\n" +
			"INITIALIZE = ON_CREATE\n" +
			"CLUSTER BY (order_date, country)\n" +
			"COPY GRANTS DATA_RETENTION_TIME_IN_DAYS = 7 CHANGE_TRACKING = TRUE WITH TAG (cost_center = 'eng')\n" +
			"AS\n" +
			"SELECT * FROM raw.orders;\n" +
			"GRANT SELECT ON DYNAMIC TABLE analytics.dt_orders TO ROLE ANALYST_ROLE;"
		assert.Equal(t, want, got)
	})
}

func TestSnowflakeTableAndViewExtendedOptions(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("transient table with copy_grants, retention, automatic_clustering, tags, row_access_policy, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:      pipeline.MaterializationTypeTable,
				Strategy:  pipeline.MaterializationStrategyCreateReplace,
				ClusterBy: []string{"order_date"},
			},
			Snowflake: pipeline.SnowflakeConfig{
				Transient:               sfBoolPtr(true),
				CopyGrants:              sfBoolPtr(true),
				AutomaticClustering:     sfBoolPtr(true),
				DataRetentionTimeInDays: sfIntPtr(1),
				ChangeTracking:          sfBoolPtr(false),
				Tags:                    map[string]string{"env": "prod", "pii": "false"},
				RowAccessPolicy:         "sec.region_policy ON (region)",
				Grants:                  map[string][]string{"select": {"BI_ROLE", "ANALYST_ROLE"}},
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		want := "CREATE OR REPLACE TRANSIENT TABLE analytics.orders CLUSTER BY (order_date) COPY GRANTS DATA_RETENTION_TIME_IN_DAYS = 1 CHANGE_TRACKING = FALSE WITH TAG (env = 'prod', pii = 'false') WITH ROW ACCESS POLICY sec.region_policy ON (region) AS\n" +
			"SELECT 1 AS id;\n" +
			"ALTER TABLE analytics.orders RESUME RECLUSTER;\n" +
			"GRANT SELECT ON TABLE analytics.orders TO ROLE BI_ROLE;\n" +
			"GRANT SELECT ON TABLE analytics.orders TO ROLE ANALYST_ROLE;"
		assert.Equal(t, want, got)
	})

	t.Run("secure view with copy_grants, tags, and grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.v_orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeView,
			},
			Snowflake: pipeline.SnowflakeConfig{
				Secure:     sfBoolPtr(true),
				CopyGrants: sfBoolPtr(true),
				Tags:       map[string]string{"tier": "gold"},
				Grants:     map[string][]string{"SELECT": {"REPORTING_ROLE"}},
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		want := "CREATE OR REPLACE SECURE VIEW analytics.v_orders COPY GRANTS WITH TAG (tier = 'gold') AS\n" +
			"SELECT 1 AS id;\n" +
			"GRANT SELECT ON VIEW analytics.v_orders TO ROLE REPORTING_ROLE;"
		assert.Equal(t, want, got)
	})

	t.Run("ddl emits NOT NULL and transient", func(t *testing.T) {
		t.Parallel()
		notNull := false
		asset := &pipeline.Asset{
			Name: "analytics.events",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			Snowflake: pipeline.SnowflakeConfig{
				Transient:               sfBoolPtr(true),
				DataRetentionTimeInDays: sfIntPtr(0),
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "NUMBER", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "payload", Type: "VARIANT"},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "CREATE TRANSIENT TABLE IF NOT EXISTS analytics.events (\n" +
			"id NUMBER NOT NULL,\n" +
			"payload VARIANT,\n" +
			"primary key (id)\n" +
			") DATA_RETENTION_TIME_IN_DAYS = 0"
		assert.Equal(t, want, got)
	})
}

func TestSnowflakeValidateTableOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "secure rejected on table",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Snowflake:       pipeline.SnowflakeConfig{Secure: sfBoolPtr(true)},
			},
			wantErr: "snowflake.secure is only supported for view assets",
		},
		{
			name: "transient rejected on iceberg",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					TableFormat: pipeline.MaterializationTableFormatIceberg,
				},
				Snowflake: pipeline.SnowflakeConfig{Transient: sfBoolPtr(true)},
			},
			wantErr: "snowflake.transient is not supported for Iceberg tables",
		},
		{
			name: "automatic_clustering requires cluster_by",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Snowflake:       pipeline.SnowflakeConfig{AutomaticClustering: sfBoolPtr(true)},
			},
			wantErr: "snowflake.automatic_clustering requires materialization.cluster_by",
		},
		{
			name: "dynamic_table requires target_lag",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeDynamicTable},
				Snowflake:       pipeline.SnowflakeConfig{Warehouse: "WH"},
			},
			wantErr: "snowflake.target_lag is required",
		},
		{
			name: "dynamic_table requires warehouse",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeDynamicTable},
				Snowflake:       pipeline.SnowflakeConfig{TargetLag: "1 hour"},
			},
			wantErr: "snowflake.warehouse is required",
		},
		{
			name: "invalid refresh_mode",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeDynamicTable},
				Snowflake:       pipeline.SnowflakeConfig{TargetLag: "1 hour", Warehouse: "WH", RefreshMode: "MAGIC"},
			},
			wantErr: "snowflake.refresh_mode must be AUTO, FULL, or INCREMENTAL",
		},
		{
			name: "retention out of bounds",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Snowflake:       pipeline.SnowflakeConfig{DataRetentionTimeInDays: sfIntPtr(120)},
			},
			wantErr: "snowflake.data_retention_time_in_days must be between 0 and 90",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateTableOptions(tt.asset)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestResolveWarehouse(t *testing.T) {
	t.Parallel()

	t.Run("prefers snowflake.warehouse over parameters.warehouse", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Snowflake:  pipeline.SnowflakeConfig{Warehouse: "SF_WH"},
			Parameters: pipeline.ParameterMap{"warehouse": "PARAM_WH"},
		}
		assert.Equal(t, "SF_WH", resolveWarehouse(asset))
	})

	t.Run("falls back to parameters.warehouse", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Parameters: pipeline.ParameterMap{"warehouse": "PARAM_WH"},
		}
		assert.Equal(t, "PARAM_WH", resolveWarehouse(asset))
	})
}

func TestSnowflakeDynamicTableWithoutSnowflakeBlock(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.dt_orders",
		Type: pipeline.AssetTypeSnowflakeQuery,
		Materialization: pipeline.Materialization{
			Type: pipeline.MaterializationTypeDynamicTable,
		},
	}
	require.ErrorContains(t, ValidateTableOptions(asset), "snowflake.target_lag is required")

	_, err := NewMaterializer(false).Render(asset, "SELECT 1")
	require.ErrorContains(t, err, "snowflake.target_lag is required")

	asset.Snowflake.TargetLag = "1 hour"
	require.ErrorContains(t, ValidateTableOptions(asset), "snowflake.warehouse is required")

	asset.Parameters = pipeline.ParameterMap{"warehouse": "COMPUTE_WH"}
	require.NoError(t, ValidateTableOptions(asset))

	plain := &pipeline.Asset{
		Name:            "analytics.orders",
		Type:            pipeline.AssetTypeSnowflakeQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
	}
	require.NoError(t, ValidateTableOptions(plain), "tables without a snowflake block stay valid")
}

func TestSnowflakeIncrementalStrategiesApplyPostStatements(t *testing.T) {
	t.Parallel()

	post := ";\nALTER TABLE analytics.orders SUSPEND RECLUSTER;\n" +
		"GRANT SELECT ON TABLE analytics.orders TO ROLE BI_ROLE;"

	newAsset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:            pipeline.MaterializationTypeTable,
				Strategy:        strategy,
				ClusterBy:       []string{"order_date"},
				IncrementalKey:  "order_date",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			Columns: []pipeline.Column{
				{Name: "id", PrimaryKey: true},
				{Name: "order_date"},
				{Name: "amount"},
			},
			Snowflake: pipeline.SnowflakeConfig{
				AutomaticClustering: sfBoolPtr(false),
				Grants:              map[string][]string{"select": {"BI_ROLE"}},
			},
		}
	}

	strategies := []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyAppend,
		pipeline.MaterializationStrategyDeleteInsert,
		pipeline.MaterializationStrategyTruncateInsert,
		pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategySCD2ByColumn,
	}
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			t.Parallel()
			got, err := NewMaterializer(false).Render(newAsset(strategy), "SELECT id, order_date, amount FROM raw.orders")
			require.NoError(t, err)
			assert.True(t, strings.HasSuffix(got, post), "expected post statements at the end of:\n%s", got)
			assert.Equal(t, 1, strings.Count(got, "GRANT SELECT"), "grants must be applied exactly once")
		})
	}

	t.Run("full refresh applies post statements once", func(t *testing.T) {
		t.Parallel()
		got, err := NewMaterializer(true).Render(newAsset(pipeline.MaterializationStrategyMerge), "SELECT id, order_date, amount FROM raw.orders")
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(got, "CREATE OR REPLACE TABLE"))
		assert.True(t, strings.HasSuffix(got, post))
		assert.Equal(t, 1, strings.Count(got, "GRANT SELECT"))
	})

	t.Run("no options leaves incremental SQL unchanged", func(t *testing.T) {
		t.Parallel()
		asset := newAsset(pipeline.MaterializationStrategyAppend)
		asset.Snowflake = pipeline.SnowflakeConfig{}
		got, err := NewMaterializer(false).Render(asset, "SELECT 1")
		require.NoError(t, err)
		assert.Equal(t, "INSERT INTO analytics.orders SELECT 1", got)
	})

	t.Run("invalid options fail incremental runs", func(t *testing.T) {
		t.Parallel()
		asset := newAsset(pipeline.MaterializationStrategyAppend)
		asset.Snowflake.Grants = map[string][]string{"select": {}}
		_, err := NewMaterializer(false).Render(asset, "SELECT 1")
		require.ErrorContains(t, err, "must specify at least one role")
	})
}
