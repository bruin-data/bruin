package athena

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAthenaValidateTableOptionsStorageCompatibility(t *testing.T) {
	t.Parallel()

	table := func(strategy pipeline.MaterializationStrategy, cfg pipeline.AthenaConfig) *pipeline.Asset {
		return &pipeline.Asset{
			Type:            pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
			Athena:          cfg,
		}
	}

	rejected := map[string]struct {
		asset   *pipeline.Asset
		wantErr string
	}{
		"iceberg json":     {table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Format: "json"}), "not supported for Iceberg tables"},
		"iceberg textfile": {table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "iceberg", Format: "textfile"}), "not supported for Iceberg tables"},
	}
	for _, strategy := range []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategyDeleteInsert,
		pipeline.MaterializationStrategyTruncateInsert,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategySCD2ByColumn,
		pipeline.MaterializationStrategySCD2ByTime,
	} {
		rejected["hive "+string(strategy)] = struct {
			asset   *pipeline.Asset
			wantErr string
		}{
			table(strategy, pipeline.AthenaConfig{TableType: "hive"}),
			"materialization strategy " + string(strategy) + " is not supported when athena.table_type is 'hive'",
		}
	}
	rejected["hive bucketed append"] = struct {
		asset   *pipeline.Asset
		wantErr string
	}{
		table(pipeline.MaterializationStrategyAppend, pipeline.AthenaConfig{TableType: "hive", BucketedBy: []string{"id"}, BucketCount: 8}),
		"not supported with the append strategy",
	}
	for name, tt := range rejected {
		t.Run("rejects "+name, func(t *testing.T) {
			t.Parallel()
			err := ValidateTableOptions(tt.asset)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}

	accepted := map[string]*pipeline.Asset{
		"iceberg avro":          table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Format: "avro"}),
		"hive json":             table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "json"}),
		"hive textfile ddl":     table(pipeline.MaterializationStrategyDDL, pipeline.AthenaConfig{TableType: "hive", Format: "textfile"}),
		"hive append":           table(pipeline.MaterializationStrategyAppend, pipeline.AthenaConfig{TableType: "hive"}),
		"view with workgroup":   {Type: pipeline.AssetTypeAthenaQuery, Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}, Athena: pipeline.AthenaConfig{Workgroup: "wg", Location: "s3://x"}},
		"iceberg merge options": table(pipeline.MaterializationStrategyMerge, pipeline.AthenaConfig{Format: "parquet", Optimize: athenaBoolPtr(true)}),
	}
	for name, asset := range accepted {
		t.Run("accepts "+name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateTableOptions(asset))
		})
	}
}

func TestAthenaHiveRejectsIcebergOnlyStrategiesAtRender(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	asset := &pipeline.Asset{
		Name: "analytics.events",
		Type: pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{
			Type:            pipeline.MaterializationTypeTable,
			Strategy:        pipeline.MaterializationStrategyTimeInterval,
			IncrementalKey:  "dt",
			TimeGranularity: pipeline.MaterializationTimeGranularityDate,
		},
		Athena: pipeline.AthenaConfig{TableType: "hive"},
	}
	_, err := m.Render(asset, "SELECT 1", "s3://bucket")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported when athena.table_type is 'hive'")
}

func TestAthenaHiveDDLPartitionsAndFormats(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	hiveDDL := func(format string, partitionedBy []string, columns []pipeline.Column) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.events",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			Athena:  pipeline.AthenaConfig{Location: "s3://lake/hive", TableType: "hive", Format: format, PartitionedBy: partitionedBy},
			Columns: columns,
		}
	}

	t.Run("json uses the hive json serde and typed partitions", func(t *testing.T) {
		t.Parallel()
		got, err := m.Render(hiveDDL("json", []string{"dt"}, []pipeline.Column{
			{Name: "id", Type: "BIGINT"},
			{Name: "dt", Type: "STRING", Description: "event's day"},
		}), "", "s3://default")
		require.NoError(t, err)
		assert.Equal(t, []string{
			"CREATE EXTERNAL TABLE IF NOT EXISTS analytics.events (\n" +
				"id BIGINT\n" +
				")\n" +
				"PARTITIONED BY (dt STRING COMMENT 'event''s day')\n" +
				"ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'\n" +
				"STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'\n" +
				"OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'\n" +
				"LOCATION 's3://lake/hive/analytics.events'",
		}, got)
		assert.NotContains(t, got[0], "STORED AS JSON")
	})

	t.Run("textfile is stored as textfile", func(t *testing.T) {
		t.Parallel()
		got, err := m.Render(hiveDDL("textfile", nil, []pipeline.Column{{Name: "id", Type: "BIGINT"}}), "", "s3://default")
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Contains(t, got[0], "\nSTORED AS TEXTFILE\n")
	})

	t.Run("undeclared partition column is rejected", func(t *testing.T) {
		t.Parallel()
		_, err := m.Render(hiveDDL("parquet", []string{"dt"}, []pipeline.Column{{Name: "id", Type: "BIGINT"}}), "", "s3://default")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `partition column "dt" to be declared in columns with a type`)
	})

	t.Run("partition-only columns are rejected", func(t *testing.T) {
		t.Parallel()
		_, err := m.Render(hiveDDL("parquet", []string{"dt"}, []pipeline.Column{{Name: "dt", Type: "STRING"}}), "", "s3://default")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one non-partition column")
	})
}

func TestAthenaSCD2HonorsStorageSettingsAndMaintenance(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	fullRefresh := NewMaterializer(true)
	storage := pipeline.AthenaConfig{
		Location:         "s3://lake/scd2",
		Format:           "orc",
		WriteCompression: "zstd",
		TableProperties:  map[string]string{"vacuum_max_snapshot_age_seconds": "3600"},
		Optimize:         athenaBoolPtr(true),
		Vacuum:           athenaBoolPtr(true),
	}
	columns := []pipeline.Column{
		{Name: "id", Type: "BIGINT", PrimaryKey: true},
		{Name: "name", Type: "VARCHAR"},
		{Name: "updated_at", Type: "TIMESTAMP"},
	}

	for _, strategy := range []pipeline.MaterializationStrategy{pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime} {
		for name, mat := range map[string]*Materializer{"incremental": m, "full refresh": fullRefresh} {
			t.Run(string(strategy)+" "+name, func(t *testing.T) {
				t.Parallel()
				asset := &pipeline.Asset{
					Name: "analytics.dim_users",
					Type: pipeline.AssetTypeAthenaQuery,
					Materialization: pipeline.Materialization{
						Type:           pipeline.MaterializationTypeTable,
						Strategy:       strategy,
						IncrementalKey: "updated_at",
					},
					Athena:  storage,
					Columns: columns,
				}
				got, err := mat.Render(asset, "SELECT id, name, updated_at FROM raw.users", "s3://default")
				require.NoError(t, err)
				require.Len(t, got, 5)
				assert.Contains(t, got[0], "table_type='ICEBERG', is_external=false, location='s3://lake/scd2/__bruin_tmp_")
				assert.Contains(t, got[0], "format='ORC', write_compression='ZSTD'")
				assert.Contains(t, got[0], "vacuum_max_snapshot_age_seconds=3600")
				assert.Equal(t, "OPTIMIZE analytics.dim_users REWRITE DATA USING BIN_PACK", got[3])
				assert.Equal(t, "VACUUM analytics.dim_users", got[4])
			})
		}
	}

	t.Run("hive table type is rejected", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.dim_users",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategySCD2ByColumn,
			},
			Athena:  pipeline.AthenaConfig{TableType: "hive"},
			Columns: columns,
		}
		_, err := m.Render(asset, "SELECT 1", "s3://default")
		require.Error(t, err)
	})
}

func TestAthenaIcebergDDLRunsMaintenance(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.events",
		Type: pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyDDL,
		},
		Athena:  pipeline.AthenaConfig{Optimize: athenaBoolPtr(true), Vacuum: athenaBoolPtr(true)},
		Columns: []pipeline.Column{{Name: "id", Type: "BIGINT"}},
	}
	got, err := NewMaterializer(false).Render(asset, "", "s3://default")
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.True(t, strings.HasPrefix(got[0], "CREATE TABLE IF NOT EXISTS analytics.events"))
	assert.Equal(t, "OPTIMIZE analytics.events REWRITE DATA USING BIN_PACK", got[1])
	assert.Equal(t, "VACUUM analytics.events", got[2])
}

func TestAthenaLocationIsEscaped(t *testing.T) {
	t.Parallel()

	const loc = "s3://lake/team's-data/"
	const escaped = "s3://lake/team''s-data"
	m := NewMaterializer(false)

	cases := map[string]struct {
		asset *pipeline.Asset
		want  string
	}{
		"iceberg create+replace": {
			asset: &pipeline.Asset{
				Name:            "a.t",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyCreateReplace},
				Athena:          pipeline.AthenaConfig{Location: loc},
			},
			want: "location='" + escaped + "/__bruin_tmp_",
		},
		"hive create+replace": {
			asset: &pipeline.Asset{
				Name:            "a.t",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyCreateReplace},
				Athena:          pipeline.AthenaConfig{Location: loc, TableType: "hive"},
			},
			want: "external_location='" + escaped + "/__bruin_tmp_",
		},
		"delete+insert": {
			asset: &pipeline.Asset{
				Name:            "a.t",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDeleteInsert, IncrementalKey: "id"},
				Athena:          pipeline.AthenaConfig{Location: loc},
			},
			want: "location='" + escaped + "/__bruin_tmp_",
		},
		"iceberg ddl": {
			asset: &pipeline.Asset{
				Name:            "a.t",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
				Athena:          pipeline.AthenaConfig{Location: loc},
				Columns:         []pipeline.Column{{Name: "id", Type: "BIGINT"}},
			},
			want: "LOCATION '" + escaped + "/a.t'",
		},
		"hive ddl": {
			asset: &pipeline.Asset{
				Name:            "a.t",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
				Athena:          pipeline.AthenaConfig{Location: loc, TableType: "hive"},
				Columns:         []pipeline.Column{{Name: "id", Type: "BIGINT"}},
			},
			want: "LOCATION '" + escaped + "/a.t'",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := m.Render(tc.asset, "SELECT 1", "s3://default")
			require.NoError(t, err)
			assert.Contains(t, got[0], tc.want)
		})
	}
}

func TestAthenaCTASPropertyValueTypes(t *testing.T) {
	t.Parallel()

	const ageKey = "vacuum_max_snapshot_age_seconds"
	assert.Equal(t, "86400", athenaCTASPropertyValue(ageKey, "86400"))
	assert.Equal(t, "86400", athenaCTASPropertyValue("VACUUM_MAX_SNAPSHOT_AGE_SECONDS", " 86400 "))
	assert.Equal(t, "16", athenaCTASPropertyValue("bucket_count", "16"))
	assert.Equal(t, "'soon'", athenaCTASPropertyValue(ageKey, "soon"), "non-numeric values stay strings")
	assert.Equal(t, "false", athenaCTASPropertyValue("is_external", "FALSE"))
	assert.Equal(t, "'1'", athenaCTASPropertyValue("field_delimiter", "1"), "digit delimiters stay strings")
	assert.Equal(t, "'true'", athenaCTASPropertyValue("custom_flag", "true"), "unknown properties stay strings")
	assert.Equal(t, "'0.5'", athenaCTASPropertyValue("custom_ratio", "0.5"))
	assert.Equal(t, "'it''s'", athenaCTASPropertyValue("comment", "it's"))

	// CTAS gets typed literals; Iceberg DDL keeps every TBLPROPERTIES value a string.
	props := map[string]string{"vacuum_max_snapshot_age_seconds": "86400", "field_delimiter": "1"}
	ctas := &pipeline.Asset{
		Name:            "analytics.orders",
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyCreateReplace},
		Athena:          pipeline.AthenaConfig{TableProperties: props},
	}
	got, err := NewMaterializer(false).Render(ctas, "SELECT 1", "s3://default")
	require.NoError(t, err)
	assert.Contains(t, got[0], "field_delimiter='1', vacuum_max_snapshot_age_seconds=86400")

	ddl := &pipeline.Asset{
		Name:            "analytics.orders",
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Athena:          pipeline.AthenaConfig{TableProperties: props},
		Columns:         []pipeline.Column{{Name: "id", Type: "BIGINT"}},
	}
	got, err = NewMaterializer(false).Render(ddl, "", "s3://default")
	require.NoError(t, err)
	assert.Contains(t, got[0], "'vacuum_max_snapshot_age_seconds'='86400'")
}
