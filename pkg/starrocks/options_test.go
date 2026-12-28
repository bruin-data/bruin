package starrocks

import (
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/jmoiron/sqlx"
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
				Type:        pipeline.MaterializationTypeMaterializedView,
				PartitionBy: "date_trunc('day', event_ts)",
			},
			StarRocks: pipeline.StarRocksConfig{
				DistributedBy: []string{"store_id"},
				Buckets:       8,
				RefreshMethod: "ASYNC EVERY (INTERVAL 1 HOUR)",
				Properties:    map[string]string{"replication_num": "3"},
				Grants:        map[string][]string{"SELECT": {"analyst_role"}},
			},
		}
		got, err := m.Render(asset, "SELECT store_id, event_ts, SUM(amount) AS total FROM raw.sales GROUP BY 1, 2")
		require.NoError(t, err)
		want := "CREATE MATERIALIZED VIEW IF NOT EXISTS `analytics`.`mv_sales`\n" +
			"PARTITION BY date_trunc('day', event_ts)\n" +
			"DISTRIBUTED BY HASH(`store_id`) BUCKETS 8\n" +
			"REFRESH ASYNC EVERY (INTERVAL 1 HOUR)\n" +
			"PROPERTIES (\"replication_num\" = \"3\")\n" +
			"AS\n" +
			"SELECT store_id, event_ts, SUM(amount) AS total FROM raw.sales GROUP BY 1, 2;\n" +
			"REFRESH MATERIALIZED VIEW `analytics`.`mv_sales` WITH SYNC MODE;\n" +
			"GRANT SELECT ON MATERIALIZED VIEW `analytics`.`mv_sales` TO ROLE analyst_role;"
		assert.Equal(t, want, got)
	})

	t.Run("normal run keeps the existing view and refreshes it synchronously", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_manual",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
			StarRocks: pipeline.StarRocksConfig{RefreshMethod: "DEFERRED MANUAL"},
		}
		got, err := m.Render(asset, "SELECT 1")
		require.NoError(t, err)
		assert.Equal(t, "CREATE MATERIALIZED VIEW IF NOT EXISTS `analytics`.`mv_manual`\n"+
			"REFRESH DEFERRED MANUAL\n"+
			"AS\n"+
			"SELECT 1;\n"+
			"REFRESH MATERIALIZED VIEW `analytics`.`mv_manual` WITH SYNC MODE;", got)
		assert.NotContains(t, got, "DROP MATERIALIZED VIEW")
	})

	t.Run("full refresh rebuilds and refreshes the view", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.mv_manual",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
			StarRocks: pipeline.StarRocksConfig{RefreshMethod: "DEFERRED MANUAL"},
		}
		got, err := NewMaterializer(true).Render(asset, "SELECT 1")
		require.NoError(t, err)
		assert.Equal(t, "DROP MATERIALIZED VIEW IF EXISTS `analytics`.`mv_manual`;\n"+
			"CREATE MATERIALIZED VIEW `analytics`.`mv_manual`\n"+
			"REFRESH DEFERRED MANUAL\n"+
			"AS\n"+
			"SELECT 1;\n"+
			"REFRESH MATERIALIZED VIEW `analytics`.`mv_manual` WITH SYNC MODE;", got)
	})

	t.Run("refresh_restricted asset is not rebuilt on full refresh", func(t *testing.T) {
		t.Parallel()
		restricted := true
		asset := &pipeline.Asset{
			Name:              "analytics.mv_restricted",
			Type:              pipeline.AssetTypeStarRocksQuery,
			RefreshRestricted: &restricted,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
		}
		got, err := NewMaterializer(true).Render(asset, "SELECT 1")
		require.NoError(t, err)
		assert.NotContains(t, got, "DROP MATERIALIZED VIEW")
		assert.Contains(t, got, "CREATE MATERIALIZED VIEW IF NOT EXISTS")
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
		assert.Contains(t, got, "REFRESH MANUAL\nAS\nSELECT 1;\nREFRESH MATERIALIZED VIEW `analytics`.`mv_simple` WITH SYNC MODE;")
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
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyDDL,
				PartitionBy: "dt",
			},
			StarRocks: pipeline.StarRocksConfig{
				Engine:        "OLAP",
				TableModel:    "aggregate_key",
				Keys:          []string{"dt", "country"},
				DistributedBy: []string{"country"},
				Buckets:       4,
				PartitionType: "RANGE",
				Aggregations:  map[string]string{"revenue": "sum", "last_seen": "REPLACE"},
				Indexes: []pipeline.StarRocksIndex{
					{Name: "idx_country", Columns: []string{"country"}, Type: "BITMAP", Comment: "country bitmap"},
				},
				Grants: map[string][]string{"SELECT": {"bi_role"}},
			},
			Columns: []pipeline.Column{
				{Name: "dt", Type: "DATE"},
				{Name: "country", Type: "VARCHAR", Length: srIntPtr(32)},
				{Name: "revenue", Type: "DECIMAL", Precision: srIntPtr(18), Scale: srIntPtr(2)},
				{Name: "last_seen", Type: "DATETIME"},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "CREATE TABLE IF NOT EXISTS `analytics`.`daily_metrics` (\n" +
			"`dt` DATE,\n" +
			"`country` VARCHAR(32),\n" +
			"`revenue` DECIMAL(18, 2) SUM,\n" +
			"`last_seen` DATETIME REPLACE,\n" +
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

	t.Run("multi-column and expression partition_by via materialization.partition_by", func(t *testing.T) {
		t.Parallel()
		listAsset := &pipeline.Asset{
			Name: "analytics.events_list",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "dt, region",
			},
			StarRocks: pipeline.StarRocksConfig{
				PartitionType: "LIST",
			},
		}
		gotList, err := m.Render(listAsset, "SELECT dt, region FROM raw.events")
		require.NoError(t, err)
		assert.Contains(t, gotList, "PARTITION BY LIST(dt, region)")

		exprAsset := &pipeline.Asset{
			Name: "analytics.events_expr",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "date_trunc('day', event_ts), region",
			},
		}
		gotExpr, err := m.Render(exprAsset, "SELECT event_ts, region FROM raw.events")
		require.NoError(t, err)
		assert.Contains(t, gotExpr, "PARTITION BY (date_trunc('day', event_ts), region)")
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
		// The session variable is set by the operator on a dedicated connection,
		// never as a statement on the shared pool.
		assert.Equal(t, "INSERT OVERWRITE `analytics`.`orders` SELECT 1 AS id;", got)
		assert.NotContains(t, got, "SET dynamic_overwrite")
	})
}

func TestStarRocksGrantsAppliedOnEveryTableStrategy(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	columns := []pipeline.Column{
		{Name: "id", Type: "BIGINT", PrimaryKey: true},
		{Name: "dt", Type: "DATE"},
	}
	strategies := []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyAppend,
		pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategyTruncateInsert,
		pipeline.MaterializationStrategyDeleteInsert,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategyCreateReplace,
		pipeline.MaterializationStrategyDDL,
	}
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name: "analytics.orders",
				Type: pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        strategy,
					IncrementalKey:  "dt",
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				},
				Columns: columns,
				StarRocks: pipeline.StarRocksConfig{
					Grants: map[string][]string{"SELECT": {"reader", "analyst"}},
				},
			}
			got, err := m.Render(asset, "SELECT id, dt FROM raw.orders")
			require.NoError(t, err)
			assert.True(t, strings.HasSuffix(got,
				"GRANT SELECT ON TABLE `analytics`.`orders` TO ROLE reader;\n"+
					"GRANT SELECT ON TABLE `analytics`.`orders` TO ROLE analyst;"), got)
		})
	}

	t.Run("invalid grants fail incremental strategies", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyAppend,
			},
			StarRocks: pipeline.StarRocksConfig{Grants: map[string][]string{"SELECT": {}}},
		}
		_, err := m.Render(asset, "SELECT 1")
		require.ErrorContains(t, err, "must specify at least one role")
	})
}

func TestInsertOverwriteSessionVariables(t *testing.T) {
	t.Parallel()

	tableAsset := func(dynamicOverwrite *bool) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyTruncateInsert,
			},
			StarRocks: pipeline.StarRocksConfig{DynamicOverwrite: dynamicOverwrite},
		}
	}
	insertOverwrite := "INSERT OVERWRITE `analytics`.`orders` SELECT 1 AS id"

	assert.Equal(t, []string{"SET dynamic_overwrite = true"}, insertOverwriteSessionVariables(tableAsset(srBoolPtr(true)), insertOverwrite))
	assert.Equal(t, []string{"SET dynamic_overwrite = false"}, insertOverwriteSessionVariables(tableAsset(srBoolPtr(false)), insertOverwrite))
	assert.Equal(t, []string{"SET dynamic_overwrite = true"}, insertOverwriteSessionVariables(tableAsset(srBoolPtr(true)), "insert\n  overwrite t SELECT 1"))
	assert.Nil(t, insertOverwriteSessionVariables(tableAsset(nil), insertOverwrite))
	// Hooks run in the same script as the materialized statements, ahead of the INSERT OVERWRITE.
	withHook := "UPDATE `analytics`.`audit` SET touched = 1;\n" + insertOverwrite + ";\nGRANT SELECT ON TABLE `analytics`.`orders` TO ROLE r;"
	assert.Equal(t, []string{"SET dynamic_overwrite = true"}, insertOverwriteSessionVariables(tableAsset(srBoolPtr(true)), withHook))
	assert.Nil(t, insertOverwriteSessionVariables(tableAsset(srBoolPtr(true)), "INSERT INTO `analytics`.`orders` SELECT 1"))
	assert.Nil(t, insertOverwriteSessionVariables(tableAsset(srBoolPtr(true)), "GRANT SELECT ON TABLE `analytics`.`orders` TO ROLE r"))

	view := tableAsset(srBoolPtr(true))
	view.Materialization.Type = pipeline.MaterializationTypeView
	assert.Nil(t, insertOverwriteSessionVariables(view, insertOverwrite))
}

func TestRunQueryWithSessionVariablesUsesDedicatedDiscardedConnection(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockDB.Close() })

	mock.ExpectExec("SET dynamic_overwrite = true").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT OVERWRITE t SELECT 1").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectClose()

	client := &Client{conn: sqlx.NewDb(mockDB, "sqlmock")}
	err = client.RunQueryWithSessionVariables(t.Context(), &query.Query{Query: "INSERT OVERWRITE t SELECT 1"}, []string{"SET dynamic_overwrite = true"})
	require.NoError(t, err)

	// The connection carrying the session variable must not go back to the pool.
	assert.Equal(t, 0, mockDB.Stats().OpenConnections)
	assert.Equal(t, 0, mockDB.Stats().Idle)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRunQueryWithSessionVariablesStopsOnFailedSet(t *testing.T) {
	t.Parallel()

	mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockDB.Close() })

	mock.ExpectExec("SET dynamic_overwrite = true").WillReturnError(errors.New("unknown variable"))
	mock.ExpectClose()

	client := &Client{conn: sqlx.NewDb(mockDB, "sqlmock")}
	err = client.RunQueryWithSessionVariables(t.Context(), &query.Query{Query: "INSERT OVERWRITE t SELECT 1"}, []string{"SET dynamic_overwrite = true"})
	require.ErrorContains(t, err, "unknown variable")
	assert.Equal(t, 0, mockDB.Stats().OpenConnections)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStarRocksAggregateKeyAggregations(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)
	newAsset := func(aggregations map[string]string) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "analytics.daily",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			StarRocks: pipeline.StarRocksConfig{
				TableModel:   "aggregate_key",
				Keys:         []string{"dt"},
				Aggregations: aggregations,
			},
			Columns: []pipeline.Column{
				{Name: "dt", Type: "DATE"},
				{Name: "revenue", Type: "BIGINT", Nullable: pipeline.DefaultTrueBool{Value: srBoolPtr(false)}},
				{Name: "max_price", Type: "DOUBLE"},
			},
		}
	}

	t.Run("emits the aggregation method after the column type", func(t *testing.T) {
		t.Parallel()
		got, err := m.Render(newAsset(map[string]string{"revenue": "SUM", "max_price": "max"}), "SELECT dt, revenue, max_price FROM raw.sales")
		require.NoError(t, err)
		assert.Contains(t, got, "`dt` DATE,\n`revenue` BIGINT SUM NOT NULL,\n`max_price` DOUBLE MAX\n)\nAGGREGATE KEY(`dt`)")
	})

	tests := []struct {
		name         string
		aggregations map[string]string
		wantErr      string
	}{
		{name: "missing method for a value column", aggregations: map[string]string{"revenue": "SUM"}, wantErr: `requires an aggregation method for value column "max_price"`},
		{name: "no aggregations at all", aggregations: nil, wantErr: `requires an aggregation method for value column "revenue"`},
		{name: "unsupported method", aggregations: map[string]string{"revenue": "AVG", "max_price": "MAX"}, wantErr: `unsupported method "AVG"`},
		{name: "method on key column", aggregations: map[string]string{"dt": "MAX", "revenue": "SUM", "max_price": "MAX"}, wantErr: `"dt" is a key column`},
		{name: "method on undeclared column", aggregations: map[string]string{"other": "SUM", "revenue": "SUM", "max_price": "MAX"}, wantErr: `"other" is not one of the asset's`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := newAsset(tt.aggregations)
			require.ErrorContains(t, ValidateTableOptions(asset), tt.wantErr)
			_, err := m.Render(asset, "SELECT 1")
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	t.Run("aggregations rejected for other table models", func(t *testing.T) {
		t.Parallel()
		asset := newAsset(map[string]string{"revenue": "SUM"})
		asset.StarRocks.TableModel = "duplicate_key"
		require.ErrorContains(t, ValidateTableOptions(asset), "starrocks.aggregations is only supported with table_model \"aggregate_key\"")
	})
}

func TestStarRocksIndexesRequireTypedColumns(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeStarRocksQuery,
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
		StarRocks: pipeline.StarRocksConfig{
			Indexes: []pipeline.StarRocksIndex{{Name: "idx_status", Columns: []string{"status"}}},
		},
	}
	require.ErrorContains(t, ValidateTableOptions(asset), "starrocks.indexes requires typed `columns`")
	_, err := NewMaterializer(false).Render(asset, "SELECT 1 AS status")
	require.ErrorContains(t, err, "starrocks.indexes requires typed `columns`")

	asset.Columns = []pipeline.Column{{Name: "id", Type: "BIGINT"}}
	_, err = NewMaterializer(false).Render(asset, "SELECT 1 AS id")
	require.ErrorContains(t, err, `starrocks index "idx_status" column "status" is not one of the asset's`)

	asset.Columns = append(asset.Columns, pipeline.Column{Name: "status", Type: "VARCHAR(16)"})
	got, err := NewMaterializer(false).Render(asset, "SELECT 1 AS id, 'a' AS status")
	require.NoError(t, err)
	assert.Contains(t, got, "INDEX `idx_status` (`status`) USING BITMAP")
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
