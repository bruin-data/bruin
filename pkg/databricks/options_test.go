package databricks

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dbxBoolPtr(v bool) *bool { return &v }

func TestDatabricksMaterializedViewAndStreamingTable(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("materialized view with liquid clustering, schedule, tblproperties, tags, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
			Databricks: pipeline.DatabricksConfig{
				LiquidClusteredBy: []string{"order_date", "country"},
				Schedule:          &pipeline.DatabricksSchedule{Cron: "0 0 * * * ?", Timezone: "UTC"},
				TblProperties:     map[string]string{"pipelines.autoOptimize.managed": "true"},
				Tags:              map[string]string{"env": "prod", "gold": ""},
				Grants:            map[string][]string{"SELECT": {"analysts"}},
			},
		}
		got, err := m.Render(asset, "SELECT order_date, country, COUNT(*) AS cnt FROM raw.orders GROUP BY 1, 2")
		require.NoError(t, err)
		want := []string{
			"CREATE OR REPLACE MATERIALIZED VIEW analytics.mv_orders\n" +
				"CLUSTER BY (order_date, country)\n" +
				"TBLPROPERTIES ('pipelines.autoOptimize.managed' = 'true')\n" +
				"SCHEDULE CRON '0 0 * * * ?' AT TIME ZONE 'UTC' AS\n" +
				"SELECT order_date, country, COUNT(*) AS cnt FROM raw.orders GROUP BY 1, 2",
			"ALTER MATERIALIZED VIEW analytics.mv_orders SET TAGS ('env' = 'prod', 'gold')",
			"GRANT SELECT ON TABLE analytics.mv_orders TO `analysts`",
		}
		assert.Equal(t, want, got)
	})

	t.Run("streaming table with auto liquid clustering and every schedule", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.st_events",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeStreamingTable,
			},
			Databricks: pipeline.DatabricksConfig{
				LiquidClusteredByAuto: dbxBoolPtr(true),
				Schedule:              &pipeline.DatabricksSchedule{Every: "1 HOUR"},
			},
		}
		got, err := m.Render(asset, "SELECT * FROM STREAM(raw.events)")
		require.NoError(t, err)
		want := []string{
			"CREATE OR REFRESH STREAMING TABLE analytics.st_events\n" +
				"CLUSTER BY AUTO\n" +
				"SCHEDULE EVERY 1 HOUR AS\n" +
				"SELECT * FROM STREAM(raw.events)",
		}
		assert.Equal(t, want, got)
	})
}

func TestDatabricksTableOptionsAndBugsFixed(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("create+replace with file_format, partition_by, location_root, tblproperties, zorder, tags, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "main.analytics.orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "order_date",
			},
			Databricks: pipeline.DatabricksConfig{
				FileFormat:    "delta",
				LocationRoot:  "s3://my-bucket/lakehouse",
				TblProperties: map[string]string{"delta.autoOptimize.optimizeWrite": "true"},
				ZOrder:        []string{"customer_id", "status"},
				Tags:          map[string]string{"domain": "commerce"},
				Grants:        map[string][]string{"SELECT": {"bi_users"}},
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders")
		require.NoError(t, err)
		want := []string{
			"CREATE OR REPLACE TABLE main.analytics.orders\n" +
				"USING DELTA\n" +
				"PARTITIONED BY (order_date)\n" +
				"LOCATION 's3://my-bucket/lakehouse/orders'\n" +
				"TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true') AS\n" +
				"SELECT * FROM raw.orders",
			"ALTER TABLE main.analytics.orders SET TAGS ('domain' = 'commerce')",
			"OPTIMIZE main.analytics.orders ZORDER BY (customer_id, status)",
			"GRANT SELECT ON TABLE main.analytics.orders TO `bi_users`",
		}
		assert.Equal(t, want, got)
	})

	t.Run("append with replace_where and optimize", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyAppend,
			},
			Databricks: pipeline.DatabricksConfig{
				ReplaceWhere: "order_date >= '2026-01-01'",
				Optimize:     dbxBoolPtr(true),
			},
		}
		got, err := m.Render(asset, "SELECT * FROM staging.orders")
		require.NoError(t, err)
		want := []string{
			"INSERT INTO analytics.orders REPLACE WHERE order_date >= '2026-01-01' SELECT * FROM staging.orders",
			"OPTIMIZE analytics.orders",
		}
		assert.Equal(t, want, got)
	})

	t.Run("merge with schema evolution and merge_sql", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyMerge,
			},
			Databricks: pipeline.DatabricksConfig{
				MergeWithSchemaEvolution: dbxBoolPtr(true),
			},
			Columns: []pipeline.Column{
				{Name: "id", PrimaryKey: true},
				{Name: "amount", UpdateOnMerge: true},
				{Name: "updated_at", MergeSQL: "GREATEST(target.updated_at, source.updated_at)"},
			},
		}
		got, err := m.Render(asset, "SELECT id, amount, updated_at FROM staging.orders")
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Contains(t, got[0], "MERGE WITH SCHEMA EVOLUTION INTO analytics.orders target")
		assert.Contains(t, got[0], "WHEN MATCHED THEN UPDATE SET amount = source.amount, updated_at = GREATEST(target.updated_at, source.updated_at)")
	})

	t.Run("ddl with composite PK, NOT NULL, escaped comments, bucketed_by", func(t *testing.T) {
		t.Parallel()
		notNull := false
		asset := &pipeline.Asset{
			Name: "analytics.events",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			Databricks: pipeline.DatabricksConfig{
				FileFormat: "parquet",
				BucketedBy: []string{"tenant_id"},
				Buckets:    16,
			},
			Columns: []pipeline.Column{
				{Name: "tenant_id", Type: "STRING", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "event_id", Type: "BIGINT", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "note", Type: "STRING", Description: "user's note"},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := []string{
			"CREATE TABLE IF NOT EXISTS analytics.events (\n" +
				"tenant_id STRING NOT NULL,\n" +
				"event_id BIGINT NOT NULL,\n" +
				"note STRING COMMENT 'user''s note',\n" +
				"PRIMARY KEY (tenant_id, event_id)\n" +
				")\n" +
				"USING PARQUET\n" +
				"CLUSTERED BY (tenant_id) INTO 16 BUCKETS",
		}
		assert.Equal(t, want, got)
	})
}

func TestDatabricksValidateTableOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "invalid file_format",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Databricks:      pipeline.DatabricksConfig{FileFormat: "xml"},
			},
			wantErr: "databricks.file_format",
		},
		{
			name: "liquid clustering conflicts with partition_by",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "dt",
				},
				Databricks: pipeline.DatabricksConfig{LiquidClusteredBy: []string{"id"}},
			},
			wantErr: "cannot be combined with materialization.partition_by",
		},
		{
			name: "liquid clustering conflicts with zorder",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Databricks: pipeline.DatabricksConfig{
					LiquidClusteredByAuto: dbxBoolPtr(true),
					ZOrder:                []string{"id"},
				},
			},
			wantErr: "cannot be combined with databricks.zorder",
		},
		{
			name: "schedule rejected on table",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Databricks:      pipeline.DatabricksConfig{Schedule: &pipeline.DatabricksSchedule{Every: "1 HOUR"}},
			},
			wantErr: "databricks.schedule is only supported for materialized_view and streaming_table",
		},
		{
			name: "replace_where requires append",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
				Databricks: pipeline.DatabricksConfig{ReplaceWhere: "dt >= '2026-01-01'"},
			},
			wantErr: "databricks.replace_where is only supported for table assets with the append strategy",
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
