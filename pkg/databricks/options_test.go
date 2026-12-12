package databricks

import (
	"fmt"
	"strings"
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
		{
			name: "materialization.cluster_by alias conflicts with partition_by without a databricks block",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeDatabricksQuery,
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "dt",
					ClusterBy:   []string{"id"},
				},
			},
			wantErr: "databricks liquid clustering cannot be combined with materialization.partition_by",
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

func TestDatabricksTableOptionsAppliedToAllTableStrategies(t *testing.T) {
	t.Parallel()

	options := pipeline.DatabricksConfig{
		ZOrder: []string{"id"},
		Tags:   map[string]string{"env": "prod"},
		Grants: map[string][]string{"SELECT": {"analysts"}},
	}
	wantPost := []string{
		"ALTER TABLE analytics.orders SET TAGS ('env' = 'prod')",
		"OPTIMIZE analytics.orders ZORDER BY (id)",
		"GRANT SELECT ON TABLE analytics.orders TO `analysts`",
	}
	columns := []pipeline.Column{
		{Name: "id", Type: "int", PrimaryKey: true},
		{Name: "dt", Type: "timestamp"},
		{Name: "amount", Type: "int"},
	}

	strategies := []struct {
		name string
		mat  pipeline.Materialization
	}{
		{"delete+insert", pipeline.Materialization{Strategy: pipeline.MaterializationStrategyDeleteInsert, IncrementalKey: "dt"}},
		{"truncate+insert", pipeline.Materialization{Strategy: pipeline.MaterializationStrategyTruncateInsert}},
		{"time_interval", pipeline.Materialization{Strategy: pipeline.MaterializationStrategyTimeInterval, IncrementalKey: "dt", TimeGranularity: pipeline.MaterializationTimeGranularityDate}},
		{"scd2_by_column", pipeline.Materialization{Strategy: pipeline.MaterializationStrategySCD2ByColumn}},
		{"scd2_by_time", pipeline.Materialization{Strategy: pipeline.MaterializationStrategySCD2ByTime, IncrementalKey: "dt"}},
	}

	for _, fullRefresh := range []bool{false, true} {
		m := NewMaterializer(fullRefresh)
		for _, s := range strategies {
			t.Run(fmt.Sprintf("%s/full_refresh=%t", s.name, fullRefresh), func(t *testing.T) {
				t.Parallel()
				mat := s.mat
				mat.Type = pipeline.MaterializationTypeTable
				asset := &pipeline.Asset{
					Name:            "analytics.orders",
					Type:            pipeline.AssetTypeDatabricksQuery,
					Materialization: mat,
					Columns:         columns,
					Databricks:      options,
				}
				got, err := m.Render(asset, "SELECT id, dt, amount FROM raw.orders")
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(got), len(wantPost))
				assert.Equal(t, wantPost, got[len(got)-len(wantPost):])
			})
		}
	}

	t.Run("invalid options are rejected by every table strategy", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		for _, s := range strategies {
			mat := s.mat
			mat.Type = pipeline.MaterializationTypeTable
			asset := &pipeline.Asset{
				Name:            "analytics.orders",
				Type:            pipeline.AssetTypeDatabricksQuery,
				Materialization: mat,
				Columns:         columns,
				Databricks:      pipeline.DatabricksConfig{FileFormat: "xml"},
			}
			_, err := m.Render(asset, "SELECT 1")
			require.Error(t, err, s.name)
			assert.Contains(t, err.Error(), "databricks.file_format", s.name)
		}
	})
}

func TestDatabricksSCD2FullRefreshIncludesTableClauses(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(true)
	asset := &pipeline.Asset{
		Name: "analytics.customers",
		Type: pipeline.AssetTypeDatabricksQuery,
		Materialization: pipeline.Materialization{
			Type:      pipeline.MaterializationTypeTable,
			Strategy:  pipeline.MaterializationStrategySCD2ByColumn,
			ClusterBy: []string{"id"},
		},
		Columns: []pipeline.Column{{Name: "id", Type: "int", PrimaryKey: true}, {Name: "name", Type: "string"}},
		Databricks: pipeline.DatabricksConfig{
			FileFormat:    "delta",
			LocationRoot:  "s3://bucket/root/",
			TblProperties: map[string]string{"delta.enableChangeDataFeed": "true"},
		},
	}
	got, err := m.Render(asset, "SELECT id, name FROM raw.customers")
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.True(t, strings.HasPrefix(got[0], "CREATE OR REPLACE TABLE analytics.customers\n"+
		"USING DELTA\n"+
		"CLUSTER BY (id)\n"+
		"LOCATION 's3://bucket/root/customers'\n"+
		"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') AS\nSELECT\n"), got[0])
}

func TestDatabricksNonDeltaFormatsAvoidCreateOrReplace(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	newAsset := func(cfg pipeline.DatabricksConfig) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			Databricks: cfg,
		}
	}

	t.Run("parquet without location stages a temp table", func(t *testing.T) {
		t.Parallel()
		got, err := m.Render(newAsset(pipeline.DatabricksConfig{FileFormat: "parquet"}), "SELECT 1")
		require.NoError(t, err)
		require.Len(t, got, 3)
		assert.Regexp(t, `^CREATE TABLE analytics\.__bruin_tmp_\w+\nUSING PARQUET AS\nSELECT 1;$`, got[0])
		assert.Equal(t, "DROP TABLE IF EXISTS analytics.orders;", got[1])
		assert.Regexp(t, `^ALTER TABLE analytics\.__bruin_tmp_\w+ RENAME TO analytics\.orders;$`, got[2])
		for _, stmt := range got {
			assert.NotContains(t, stmt, "CREATE OR REPLACE")
		}
	})

	t.Run("csv with location drops and recreates in place", func(t *testing.T) {
		t.Parallel()
		got, err := m.Render(newAsset(pipeline.DatabricksConfig{FileFormat: "csv", LocationRoot: "s3://bucket/root"}), "SELECT 1")
		require.NoError(t, err)
		assert.Equal(t, []string{
			"DROP TABLE IF EXISTS analytics.orders;",
			"CREATE TABLE analytics.orders\nUSING CSV\nLOCATION 's3://bucket/root/orders' AS\nSELECT 1",
		}, got)
	})

	t.Run("delta and iceberg keep CREATE OR REPLACE", func(t *testing.T) {
		t.Parallel()
		for _, format := range []string{"delta", "ICEBERG"} {
			got, err := m.Render(newAsset(pipeline.DatabricksConfig{FileFormat: format}), "SELECT 1")
			require.NoError(t, err, format)
			require.Len(t, got, 1, format)
			assert.True(t, strings.HasPrefix(got[0], "CREATE OR REPLACE TABLE analytics.orders\nUSING "), format)
		}
	})

	t.Run("first run of an append asset uses the plain-create path", func(t *testing.T) {
		t.Parallel()
		asset := newAsset(pipeline.DatabricksConfig{FileFormat: "orc"})
		asset.Materialization.Strategy = pipeline.MaterializationStrategyAppend
		got, err := NewMaterializer(true).Render(asset, "SELECT 1")
		require.NoError(t, err)
		for _, stmt := range got {
			assert.NotContains(t, stmt, "CREATE OR REPLACE")
		}
	})
}

func TestDatabricksNonDeltaFormatsRejectDeltaDML(t *testing.T) {
	t.Parallel()

	for _, strategy := range []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategyDeleteInsert,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategySCD2ByColumn,
		pipeline.MaterializationStrategySCD2ByTime,
	} {
		asset := &pipeline.Asset{
			Type:            pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
			Databricks:      pipeline.DatabricksConfig{FileFormat: "parquet"},
		}
		err := ValidateTableOptions(asset)
		require.Error(t, err, strategy)
		assert.Contains(t, err.Error(), "requires a delta or iceberg table", strategy)

		asset.Databricks.FileFormat = "iceberg"
		require.NoError(t, ValidateTableOptions(asset), strategy)
	}

	appendAsset := &pipeline.Asset{
		Type:            pipeline.AssetTypeDatabricksQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		Databricks:      pipeline.DatabricksConfig{FileFormat: "json", ReplaceWhere: "dt >= '2024-01-01'"},
	}
	err := ValidateTableOptions(appendAsset)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "databricks.replace_where requires a delta or iceberg table")

	appendAsset.Databricks.ReplaceWhere = ""
	require.NoError(t, ValidateTableOptions(appendAsset))
}
