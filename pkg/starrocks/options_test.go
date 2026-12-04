package starrocks

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func srBoolPtr(v bool) *bool { return &v }
func srIntPtr(v int) *int    { return &v }

func TestStarRocksMaterializedView(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("materialized view with async refresh, distribution, buckets, partition, properties, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_sales",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
			StarRocks: pipeline.StarRocksConfig{
				PartitionBy:   []string{"date_trunc('day', event_ts)"},
				DistributedBy: []string{"store_id"},
				Buckets:       8,
				RefreshMethod: "ASYNC EVERY (INTERVAL 1 HOUR)",
				Properties:    map[string]string{"replication_num": "3"},
				Grants:        map[string][]string{"SELECT": {"analyst_role"}},
			},
		}
		got, err := m.Render(asset, "SELECT store_id, event_ts, SUM(amount) AS total FROM raw.sales GROUP BY 1, 2")
		require.NoError(t, err)
		want := "DROP MATERIALIZED VIEW IF EXISTS `analytics`.`mv_sales`;\n" +
			"CREATE MATERIALIZED VIEW `analytics`.`mv_sales`\n" +
			"PARTITION BY date_trunc('day', event_ts)\n" +
			"DISTRIBUTED BY HASH(`store_id`) BUCKETS 8\n" +
			"REFRESH ASYNC EVERY (INTERVAL 1 HOUR)\n" +
			"PROPERTIES (\"replication_num\" = \"3\")\n" +
			"AS\n" +
			"SELECT store_id, event_ts, SUM(amount) AS total FROM raw.sales GROUP BY 1, 2;\n" +
			"GRANT SELECT ON MATERIALIZED VIEW `analytics`.`mv_sales` TO ROLE analyst_role;"
		assert.Equal(t, want, got)
	})

	t.Run("materialized view defaults refresh to MANUAL", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_simple",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
		}
		got, err := m.Render(asset, "SELECT 1")
		require.NoError(t, err)
		assert.Contains(t, got, "REFRESH MANUAL\nAS\nSELECT 1;")
	})
}

func TestStarRocksExtendedTableOptions(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("ddl with engine, aggregate_key, indexes, distributed_by, partition_type, precision/scale, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.daily_metrics",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			StarRocks: pipeline.StarRocksConfig{
				Engine:        "OLAP",
				TableModel:    "aggregate_key",
				Keys:          []string{"dt", "country"},
				DistributedBy: []string{"country"},
				Buckets:       4,
				PartitionBy:   []string{"dt"},
				PartitionType: "RANGE",
				Indexes: []pipeline.StarRocksIndex{
					{Name: "idx_country", Columns: []string{"country"}, Type: "BITMAP", Comment: "country bitmap"},
				},
				Grants: map[string][]string{"SELECT": {"bi_role"}},
			},
			Columns: []pipeline.Column{
				{Name: "dt", Type: "DATE"},
				{Name: "country", Type: "VARCHAR", Length: srIntPtr(32)},
				{Name: "revenue", Type: "DECIMAL", Precision: srIntPtr(18), Scale: srIntPtr(2)},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "CREATE TABLE IF NOT EXISTS `analytics`.`daily_metrics` (\n" +
			"`dt` DATE,\n" +
			"`country` VARCHAR(32),\n" +
			"`revenue` DECIMAL(18, 2),\n" +
			"INDEX `idx_country` (`country`) USING BITMAP COMMENT 'country bitmap'\n" +
			")\n" +
			"ENGINE = OLAP\n" +
			"AGGREGATE KEY(`dt`, `country`)\n" +
			"PARTITION BY RANGE(dt)\n" +
			"DISTRIBUTED BY HASH(`country`) BUCKETS 4\n" +
			"PROPERTIES (\"replication_num\" = \"1\");\n" +
			"GRANT SELECT ON TABLE `analytics`.`daily_metrics` TO ROLE bi_role;"
		assert.Equal(t, want, got)
	})

	t.Run("random distribution even with keys", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.logs",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			StarRocks: pipeline.StarRocksConfig{
				Keys:            []string{"id"},
				DistributedType: "random",
				Buckets:         6,
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		assert.Contains(t, got, "DISTRIBUTED BY RANDOM BUCKETS 6")
	})

	t.Run("truncate+insert with dynamic_overwrite", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyTruncateInsert,
			},
			StarRocks: pipeline.StarRocksConfig{
				DynamicOverwrite: srBoolPtr(true),
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		assert.Equal(t, "SET dynamic_overwrite = true;\nINSERT OVERWRITE `analytics`.`orders` SELECT 1 AS id;", got)
	})
}

func TestStarRocksValidateTableOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "invalid distributed_type",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{DistributedType: "round_robin"},
			},
			wantErr: "starrocks.distributed_type must be 'hash' or 'random'",
		},
		{
			name: "random distributed_type conflicts with distributed_by",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{DistributedType: "random", DistributedBy: []string{"id"}},
			},
			wantErr: "cannot be combined with starrocks.distributed_by",
		},
		{
			name: "refresh_method rejected on table",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{RefreshMethod: "ASYNC"},
			},
			wantErr: "starrocks.refresh_method is only supported for materialized_view assets",
		},
		{
			name: "table-only option rejected on materialized_view",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView},
				StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key"},
			},
			wantErr: "not supported for materialized views",
		},
		{
			name: "duplicate index names",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks: pipeline.StarRocksConfig{
					Indexes: []pipeline.StarRocksIndex{
						{Name: "idx_a", Columns: []string{"a"}},
						{Name: "idx_a", Columns: []string{"b"}},
					},
				},
			},
			wantErr: "duplicate StarRocks index name",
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
