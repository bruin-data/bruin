package athena

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func athenaBoolPtr(v bool) *bool { return &v }

func TestAthenaExtendedOptions(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("iceberg create+replace with per-asset location, format, compression, multi-partition, properties, optimize, vacuum", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "day(order_ts), region",
			},
			Athena: pipeline.AthenaConfig{
				Location:         "s3://custom-bucket/iceberg/",
				TableType:        "iceberg",
				Format:           "parquet",
				WriteCompression: "zstd",
				TableProperties: map[string]string{
					"vacuum_max_snapshot_age_seconds": "86400",
				},
				Optimize: athenaBoolPtr(true),
				Vacuum:   athenaBoolPtr(true),
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders", "s3://default-bucket")
		require.NoError(t, err)
		require.Len(t, got, 5)
		assert.Contains(t, got[0], "table_type='ICEBERG', is_external=false, location='s3://custom-bucket/iceberg/__bruin_tmp_")
		assert.Contains(t, got[0], "format='PARQUET', write_compression='ZSTD'")
		assert.Contains(t, got[0], "partitioning = ARRAY['day(order_ts)', 'region']")
		assert.Contains(t, got[0], "vacuum_max_snapshot_age_seconds=86400")
		assert.Equal(t, "DROP TABLE IF EXISTS analytics.orders", got[1])
		assert.True(t, strings.HasPrefix(got[2], "ALTER TABLE __bruin_tmp_"))
		assert.Equal(t, "OPTIMIZE analytics.orders REWRITE DATA USING BIN_PACK", got[3])
		assert.Equal(t, "VACUUM analytics.orders", got[4])
	})

	t.Run("iceberg multi-argument transform partition_by preserves inner commas", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.bucketed_orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "bucket(16, user_id), day(order_ts)",
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders", "s3://default-bucket")
		require.NoError(t, err)
		assert.Contains(t, got[0], "partitioning = ARRAY['bucket(16, user_id)', 'day(order_ts)']")
	})

	t.Run("hive create+replace with format, compression, partition_by, bucketed_by, bucket_count", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.hive_events",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "dt, country",
			},
			Athena: pipeline.AthenaConfig{
				Location:         "s3://lake-bucket/hive",
				TableType:        "hive",
				Format:           "orc",
				WriteCompression: "snappy",
				BucketedBy:       []string{"user_id"},
				BucketCount:      16,
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.events", "s3://default-bucket")
		require.NoError(t, err)
		require.Len(t, got, 3)
		assert.Contains(t, got[0], "table_type='HIVE', format='ORC', external_location='s3://lake-bucket/hive/__bruin_tmp_")
		assert.Contains(t, got[0], "write_compression='SNAPPY'")
		assert.Contains(t, got[0], "partitioned_by = ARRAY['dt', 'country']")
		assert.Contains(t, got[0], "bucketed_by = ARRAY['user_id'], bucket_count = 16")
	})

	t.Run("hive ddl with bucketing, format, compression, properties", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.hive_ddl",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyDDL,
				PartitionBy: "dt",
			},
			Athena: pipeline.AthenaConfig{
				Location:         "s3://lake-bucket/hive/",
				TableType:        "hive",
				Format:           "parquet",
				WriteCompression: "zstd",
				BucketedBy:       []string{"id"},
				BucketCount:      8,
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "BIGINT"},
				{Name: "dt", Type: "STRING"},
			},
		}
		got, err := m.Render(asset, "", "s3://default-bucket")
		require.NoError(t, err)
		want := []string{
			"CREATE EXTERNAL TABLE IF NOT EXISTS analytics.hive_ddl (\n" +
				"id BIGINT\n" +
				")\n" +
				"PARTITIONED BY (dt STRING)\n" +
				"CLUSTERED BY (id) INTO 8 BUCKETS\n" +
				"STORED AS PARQUET\n" +
				"LOCATION 's3://lake-bucket/hive/analytics.hive_ddl'\n" +
				"TBLPROPERTIES('parquet.compression'='ZSTD')",
		}
		assert.Equal(t, want, got)
	})

	t.Run("scd2_by_time accepts parameterized timestamp(6)", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dim_users",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:           pipeline.MaterializationTypeTable,
				Strategy:       pipeline.MaterializationStrategySCD2ByTime,
				IncrementalKey: "updated_at",
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "BIGINT", PrimaryKey: true},
				{Name: "updated_at", Type: "timestamp(6)"},
			},
		}
		got, err := m.Render(asset, "SELECT id, updated_at FROM raw.users", "s3://default-bucket")
		require.NoError(t, err)
		require.Len(t, got, 3)
	})
}

func TestAthenaConfigWorkgroupAndForWorkgroup(t *testing.T) {
	t.Parallel()

	cfg := &Config{
		OutputBucket:    "s3://bucket/results",
		Region:          "us-east-1",
		AccessID:        "AKIA",
		SecretAccessKey: "SECRET",
		Database:        "analytics",
		Workgroup:       "analytics_wg",
	}
	uri, err := cfg.ToDBConnectionURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "workgroupName=analytics_wg")
	assert.Contains(t, uri, "WGRemoteCreation=false")

	db := NewDB(cfg)
	same := db.ForWorkgroup("analytics_wg")
	assert.Same(t, db, same)

	overridden := db.ForWorkgroup("heavy_wg")
	assert.NotSame(t, db, overridden)
	overriddenDB, ok := overridden.(*DB)
	require.True(t, ok)
	assert.Equal(t, "heavy_wg", overriddenDB.config.Workgroup)
	assert.Same(t, overridden, db.ForWorkgroup("heavy_wg"))
}

func TestAthenaValidateTableOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "invalid table_type",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Athena:          pipeline.AthenaConfig{TableType: "delta"},
			},
			wantErr: "athena.table_type must be 'iceberg' or 'hive'",
		},
		{
			name: "invalid format",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Athena:          pipeline.AthenaConfig{Format: "xml"},
			},
			wantErr: "athena.format",
		},
		{
			name: "bucketing rejected on iceberg",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Athena:          pipeline.AthenaConfig{BucketedBy: []string{"id"}, BucketCount: 4},
			},
			wantErr: "only supported when athena.table_type is 'hive'",
		},
		{
			name: "optimize rejected on hive",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				Athena:          pipeline.AthenaConfig{TableType: "hive", Optimize: athenaBoolPtr(true)},
			},
			wantErr: "athena.optimize and athena.vacuum are only supported for Iceberg tables",
		},
		{
			name: "table options rejected on view",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
				Athena:          pipeline.AthenaConfig{Format: "parquet"},
			},
			wantErr: "table options under athena are not supported for views",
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
