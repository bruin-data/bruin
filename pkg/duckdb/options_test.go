package duck

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func duckBoolPtr(v bool) *bool { return &v }

func TestDuckDBExternalMaterialization(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("default parquet export", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "exports.orders",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeExternal,
			},
		}
		got, err := m.Render(asset, "SELECT * FROM raw.orders")
		require.NoError(t, err)
		assert.Equal(t, "COPY (SELECT * FROM raw.orders) TO 'exports.orders.parquet' (FORMAT PARQUET);", got)
	})

	t.Run("partitioned s3 parquet export with options, extensions, settings, attach, and view", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders_ext",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeExternal,
			},
			DuckDB: pipeline.DuckDBConfig{
				Location:    "s3://my-bucket/exports/orders",
				Format:      "parquet",
				PartitionBy: []string{"year", "month"},
				Options: map[string]string{
					"compression":         "zstd",
					"overwrite_or_ignore": "true",
				},
				CreateView: duckBoolPtr(true),
				Extensions: []string{"httpfs"},
				Settings: map[string]string{
					"s3_region": "us-east-1",
					"threads":   "4",
				},
				Attach: []pipeline.DuckDBAttach{
					{Path: "aux.duckdb", Alias: "aux_db", Type: "duckdb", ReadOnly: true},
				},
			},
		}
		got, err := m.Render(asset, "SELECT * FROM aux_db.orders")
		require.NoError(t, err)
		want := "INSTALL httpfs;\n" +
			"LOAD httpfs;\n" +
			"SET s3_region = 'us-east-1';\n" +
			"SET threads = 4;\n" +
			"ATTACH IF NOT EXISTS 'aux.duckdb' AS aux_db (TYPE DUCKDB, READ_ONLY);\n" +
			"COPY (SELECT * FROM aux_db.orders) TO 's3://my-bucket/exports/orders' (FORMAT PARQUET, PARTITION_BY (year, month), COMPRESSION 'zstd', OVERWRITE_OR_IGNORE true);\n" +
			"CREATE OR REPLACE VIEW analytics.orders_ext AS SELECT * FROM read_parquet('s3://my-bucket/exports/orders/**/*.parquet', hive_partitioning = true);"
		assert.Equal(t, want, got)
	})

	t.Run("csv export with delimiter", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "exports.users",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeExternal,
			},
			DuckDB: pipeline.DuckDBConfig{
				Location:  "out/users.csv",
				Format:    "csv",
				Delimiter: "|",
				Options:   map[string]string{"header": "true"},
			},
		}
		got, err := m.Render(asset, "SELECT id, name FROM raw.users")
		require.NoError(t, err)
		assert.Equal(t, "COPY (SELECT id, name FROM raw.users) TO 'out/users.csv' (FORMAT CSV, DELIMITER '|', HEADER true);", got)
	})

	t.Run("table with session preamble and DDL NOT NULL", func(t *testing.T) {
		t.Parallel()
		notNull := false
		asset := &pipeline.Asset{
			Name: "analytics.events",
			Type: pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			DuckDB: pipeline.DuckDBConfig{
				Extensions: []string{"spatial"},
				Settings:   map[string]string{"memory_limit": "4GB"},
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "BIGINT", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "payload", Type: "VARCHAR"},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "INSTALL spatial;\n" +
			"LOAD spatial;\n" +
			"SET memory_limit = '4GB';\n" +
			"CREATE TABLE IF NOT EXISTS analytics.events (\n" +
			"  id BIGINT NOT NULL,\n" +
			"  payload VARCHAR,\n" +
			"  PRIMARY KEY (id)\n" +
			")"
		assert.Equal(t, want, got)
	})
}

func TestDuckDBValidateTableOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "invalid format",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDuckDBQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
				DuckDB:          pipeline.DuckDBConfig{Format: "avro"},
			},
			wantErr: "duckdb.format",
		},
		{
			name: "delimiter only valid for csv",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDuckDBQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
				DuckDB:          pipeline.DuckDBConfig{Format: "parquet", Delimiter: ","},
			},
			wantErr: "duckdb.delimiter is only supported when duckdb.format is 'csv'",
		},
		{
			name: "external options rejected on table",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDuckDBQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				DuckDB:          pipeline.DuckDBConfig{Location: "out.parquet"},
			},
			wantErr: "only supported with materialization.type: external",
		},
		{
			name: "attach requires path",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeDuckDBQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				DuckDB:          pipeline.DuckDBConfig{Attach: []pipeline.DuckDBAttach{{Alias: "aux"}}},
			},
			wantErr: "duckdb.attach[0].path is required",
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

func TestDuckDBSessionPreambleRunsBeforeHooks(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name:            "aux.analytics.orders",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
		Hooks:           pipeline.Hooks{Pre: []pipeline.Hook{{Query: "SELECT * FROM aux.raw.orders LIMIT 0"}}},
		DuckDB: pipeline.DuckDBConfig{
			Attach: []pipeline.DuckDBAttach{{Path: "aux.duckdb", Alias: "aux"}},
		},
	}

	m := NewMaterializer(false)
	assert.True(t, m.WrapsHooks())
	got, err := m.Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(got, "LIMIT 0"))
	assert.True(t, strings.HasPrefix(got, "ATTACH IF NOT EXISTS 'aux.duckdb' AS aux;\nSELECT * FROM aux.raw.orders LIMIT 0;"), got)
}

func TestDuckDBCreatesRelation(t *testing.T) {
	t.Parallel()

	assert.False(t, CreatesRelation(&pipeline.Asset{}))
	assert.True(t, CreatesRelation(&pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable}}))
	assert.False(t, CreatesRelation(&pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal}}))
	assert.True(t, CreatesRelation(&pipeline.Asset{
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
		DuckDB:          pipeline.DuckDBConfig{CreateView: duckBoolPtr(true)},
	}))
}
