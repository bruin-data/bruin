package snowflake

import (
	"fmt"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializer_Render(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		task        *pipeline.Asset
		query       string
		want        string
		wantErr     bool
		fullRefresh bool
	}{
		{
			name:  "no materialization, return raw query",
			task:  &pipeline.Asset{},
			query: "SELECT 1",
			want:  "SELECT 1",
		},
		{
			name: "materialize to a view",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeView,
				},
			},
			query: "SELECT 1",
			want:  "^CREATE OR REPLACE VIEW my\\.asset AS\nSELECT 1$",
		},
		{
			name: "materialize to a table, no partition or cluster, default to create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset  AS\nSELECT 1",
		},
		{
			name: "materialize to a table, full refresh defaults to create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			fullRefresh: true,
			query:       "SELECT 1",
			want:        "CREATE OR REPLACE TABLE my.asset  AS\nSELECT 1",
		},
		{
			name: "materialize to a table with cluster, single field to cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyCreateReplace,
					ClusterBy: []string{"event_type"},
				},
			},
			query: "SELECT 1",
			want:  "^CREATE OR REPLACE TABLE my\\.asset CLUSTER BY \\(event_type\\) AS\nSELECT 1$",
		},
		{
			name: "materialize to a table with cluster, multiple fields to cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyCreateReplace,
					ClusterBy: []string{"event_type", "event_name"},
				},
			},
			query: "SELECT 1",
			want:  "^CREATE OR REPLACE TABLE my\\.asset CLUSTER BY \\(event_type, event_name\\) AS\nSELECT 1$",
		},
		{
			name: "materialize to a table with append",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query: "SELECT 1",
			want:  "INSERT INTO my.asset SELECT 1",
		},
		{
			name: "incremental strategies require the incremental_key to be set",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "incremental strategies require the incremental_key to be set",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "delete+insert builds a proper transaction",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "delete+insert adds the incremental predicate to the delete",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "batch_id",
					IncrementalPredicate: "target.dt >= '2026-07-01'",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my\\.asset AS target WHERE batch_id in \\(SELECT DISTINCT batch_id FROM __bruin_tmp_.+\\) AND \\(target\\.dt >= '2026-07-01'\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "merge without columns",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{},
			},
			query:   "SELECT 1 as id",
			wantErr: true,
		},
		{
			name: "merge without primary keys",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int"},
				},
			},
			query:   "SELECT 1 as id",
			wantErr: true,
		},
		{
			name: "merge with primary keys",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "name", Type: "varchar", PrimaryKey: false, UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 'abc' as name",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 'abc' as name\\) source ON target\\.id = source.id\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.name = source\\.name\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, name\\) VALUES\\(id, name\\);$",
		},
		{
			name: "merge with merge_sql custom expressions",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "col_a", Type: "int", MergeSQL: "GREATEST(target.col_a, source.col_a)"},
					{Name: "col_b", Type: "int", MergeSQL: "target.col_b + source.col_b"},
					{Name: "col_c", Type: "varchar", UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 15 as col_a, 50 as col_b, 'updated' as col_c",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 15 as col_a, 50 as col_b, 'updated' as col_c\\) source ON target\\.id = source.id\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.col_a = GREATEST\\(target\\.col_a, source\\.col_a\\), target\\.col_b = target\\.col_b \\+ source\\.col_b, target\\.col_c = source\\.col_c\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, col_a, col_b, col_c\\) VALUES\\(id, col_a, col_b, col_c\\);$",
		},
		{
			name: "merge with only merge_sql no update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "col_a", Type: "int", MergeSQL: "LEAST(target.col_a, source.col_a)"},
				},
			},
			query: "SELECT 1 as id, 15 as col_a",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 15 as col_a\\) source ON target\\.id = source.id\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.col_a = LEAST\\(target\\.col_a, source\\.col_a\\)\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, col_a\\) VALUES\\(id, col_a\\);$",
		},
		{
			name: "merge with both merge_sql and update_on_merge prioritizes merge_sql",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "col_a", Type: "int", MergeSQL: "COALESCE(source.col_a, target.col_a)", UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 15 as col_a",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 15 as col_a\\) source ON target\\.id = source.id\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.col_a = COALESCE\\(source\\.col_a, target\\.col_a\\)\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, col_a\\) VALUES\\(id, col_a\\);$",
		},
		{
			name: "time_interval_no_incremental_key",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},

		{
			name: "time_interval_timestampgranularity",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
					IncrementalKey:  "ts",
				},
			},
			query: "SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}'",
			want: "^BEGIN TRANSACTION;\n" +
				"DELETE FROM my\\.asset WHERE ts BETWEEN '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"INSERT INTO my\\.asset SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"COMMIT;$",
		},
		{
			name: "time_interval_date",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
					IncrementalKey:  "dt",
				},
			},
			query: "SELECT dt, event_name from source_table where dt between '{{start_date}}' and '{{end_date}}'",
			want: "^BEGIN TRANSACTION;\n" +
				"DELETE FROM my\\.asset WHERE dt BETWEEN '{{start_date}}' AND '{{end_date}}';\n" +
				"INSERT INTO my\\.asset SELECT dt, event_name from source_table where dt between '{{start_date}}' and '{{end_date}}';\n" +
				"COMMIT;$",
		},
		{
			name: "empty table",
			task: &pipeline.Asset{
				Name: "empty_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{},
			},
			want: "CREATE TABLE IF NOT EXISTS empty_table \\(\n" +
				"\n" +
				"\\)",
		},
		{
			name: "table with one column",
			task: &pipeline.Asset{
				Name: "one_col_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS one_col_table \\(\n" +
				"id INT64\n" +
				"\\)",
		},
		{
			name: "table with two columns",
			task: &pipeline.Asset{
				Name: "two_col_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "name", Type: "STRING", Description: "The name of the person"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS two_col_table \\(\n" +
				"id INT64,\n" +
				"name STRING COMMENT 'The name of the person'\n" +
				"\\)",
		},
		{
			name: "table with clustering",
			task: &pipeline.Asset{
				Name: "my_clustered_table",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyDDL,
					ClusterBy: []string{"category"},
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "category", Type: "STRING", Description: "Category of the item"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_clustered_table CLUSTER BY \\(category\\) \\(\n" +
				"id INT64,\n" +
				"category STRING COMMENT 'Category of the item'\n" +
				"\\)",
		},
		{
			name: "table with primary key",
			task: &pipeline.Asset{
				Name: "my_primary_key_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "category", Type: "STRING", Description: "Category of the item", PrimaryKey: false},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_primary_key_table \\(\n" +
				"id INT64,\n" +
				"category STRING COMMENT 'Category of the item',\n" +
				"primary key \\(id\\)\n" +
				"\\)",
		},
		{
			name: "table with composite primary key",
			task: &pipeline.Asset{
				Name: "my_composite_primary_key_table",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "category", Type: "STRING", Description: "Category of the item", PrimaryKey: true},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_composite_primary_key_table \\(\n" +
				"id INT64,\n" +
				"category STRING COMMENT 'Category of the item',\n" +
				"primary key \\(id, category\\)\n" +
				"\\)",
		},
		{
			name: "table with type detail, default, collation and foreign key",
			task: &pipeline.Asset{
				Name: "orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "amount", Type: "NUMBER", Precision: intp(10), Scale: intp(2), Default: "0"},
					{Name: "name", Type: "STRING", Collation: "en_US"},
					{Name: "customer_id", Type: "INT64", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
				},
			},
			want: `CREATE TABLE IF NOT EXISTS orders \(\s*amount NUMBER\(10, 2\) DEFAULT 0,\s*name STRING COLLATE 'en_US',\s*customer_id INT64,\s*foreign key \(customer_id\) references customers \(id\)\s*\)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m := NewMaterializer(tt.fullRefresh)
			render, err := m.Render(tt.task, tt.query)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				if !assert.Regexp(t, tt.want, render) {
					t.Logf("\nWant (regex): %s\nGot: %s", tt.want, render)
				}
			}
		})
	}
}

func TestBuildSCD2ByColumnQuery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		asset       *pipeline.Asset
		query       string
		want        string
		wantErr     bool
		fullRefresh bool
	}{
		{
			name: "scd2_no_primary_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id"},
					{Name: "event_name"},
					{Name: "ts", Type: "date"},
				},
			},
			query:   "SELECT id, event_name, ts from source_table",
			wantErr: true,
		},
		{
			name: "scd2_reserved_column_name_is_current",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "_is_current"},
				},
			},
			query:   "SELECT id, _is_current from source_table",
			wantErr: true,
		},
		{
			name: "scd2_reserved_column_name_valid_from",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "_valid_from"},
				},
			},
			query:   "SELECT id, _valid_from from source_table",
			wantErr: true,
		},
		{
			name: "scd2_reserved_column_name_valid_until",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "_valid_until"},
				},
			},
			query:   "SELECT id, _valid_until from source_table",
			wantErr: true,
		},
		{
			name: "scd2_basic_column_change_detection",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "col1"},
					{Name: "col2"},
					{Name: "col3"},
					{Name: "col4"},
				},
			},
			query: "SELECT id, col1, col2, col3, col4 from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nBEGIN TRANSACTION;\n\n" +
				"-- Capture timestamp once for consistency across all operations\n" +
				"SET current_scd2_ts = CURRENT_TIMESTAMP();\n\n" +
				"-- Step 1: Update expired records that are no longer in source\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND NOT EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, col1, col2, col3, col4 from source_table) AS source \n" +
				"    WHERE target.id = source.id\n" +
				"  );\n\n" +
				"-- Step 2: Update existing records that have changes\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, col1, col2, col3, col4 from source_table) AS source\n" +
				"    WHERE target.id = source.id AND (target.col1 IS DISTINCT FROM source.col1 OR target.col2 IS DISTINCT FROM source.col2 OR target.col3 IS DISTINCT FROM source.col3 OR target.col4 IS DISTINCT FROM source.col4)\n" +
				"  );\n\n" +
				"-- Step 3: Insert new records and new versions of changed records\n" +
				"INSERT INTO my.asset (id, col1, col2, col3, col4, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.col1, source.col2, source.col3, source.col4, $current_scd2_ts, TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'), TRUE\n" +
				"FROM (SELECT id, col1, col2, col3, col4 from source_table) AS source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1 FROM my.asset AS target \n" +
				"  WHERE target.id = source.id AND target._is_current = TRUE\n" +
				")\n" +
				"OR EXISTS (\n" +
				"  SELECT 1 FROM my.asset AS target\n" +
				"  WHERE target.id = source.id AND target._is_current = FALSE AND target._valid_until = $current_scd2_ts\n" +
				");\n\n" +
				"COMMIT;",
		},
		{
			name: "scd2_multiple_primary_keys",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "category", PrimaryKey: true},
					{Name: "name"},
					{Name: "price"},
				},
			},
			query: "SELECT id, category, name, price from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nBEGIN TRANSACTION;\n\n" +
				"-- Capture timestamp once for consistency across all operations\n" +
				"SET current_scd2_ts = CURRENT_TIMESTAMP();\n\n" +
				"-- Step 1: Update expired records that are no longer in source\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND NOT EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, category, name, price from source_table) AS source \n" +
				"    WHERE target.id = source.id AND target.category = source.category\n" +
				"  );\n\n" +
				"-- Step 2: Update existing records that have changes\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, category, name, price from source_table) AS source\n" +
				"    WHERE target.id = source.id AND target.category = source.category AND (target.name IS DISTINCT FROM source.name OR target.price IS DISTINCT FROM source.price)\n" +
				"  );\n\n" +
				"-- Step 3: Insert new records and new versions of changed records\n" +
				"INSERT INTO my.asset (id, category, name, price, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.category, source.name, source.price, $current_scd2_ts, TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'), TRUE\n" +
				"FROM (SELECT id, category, name, price from source_table) AS source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1 FROM my.asset AS target \n" +
				"  WHERE target.id = source.id AND target.category = source.category AND target._is_current = TRUE\n" +
				")\n" +
				"OR EXISTS (\n" +
				"  SELECT 1 FROM my.asset AS target\n" +
				"  WHERE target.id = source.id AND target.category = source.category AND target._is_current = FALSE AND target._valid_until = $current_scd2_ts\n" +
				");\n\n" +
				"COMMIT;",
		},
		{
			name: "scd2_full_refresh_by_column",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, price from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nCREATE OR REPLACE TABLE my.asset CLUSTER BY (_is_current, id) AS\n" +
				"SELECT\n" +
				"  CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_TZ) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, price from source_table\n" +
				") AS src",
		},
		{
			name: "scd2_full_refresh_with_custom_clustering",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategySCD2ByColumn,
					ClusterBy: []string{"category", "id"},
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, price from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nCREATE OR REPLACE TABLE my.asset CLUSTER BY (category, id) AS\n" +
				"SELECT\n" +
				"  CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_TZ) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, price from source_table\n" +
				") AS src",
		},
		{
			name: "scd2_by_column_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "col1"},
					{Name: "col2"},
					{Name: "updated_at", Type: "timestamp"},
				},
			},
			query: "SELECT id, col1, col2, updated_at from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nBEGIN TRANSACTION;\n\n" +
				"-- Step 1: Update expired records that are no longer in source\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = CURRENT_TIMESTAMP(), _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND NOT EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, col1, col2, updated_at from source_table) AS source \n" +
				"    WHERE target.id = source.id\n" +
				"  );\n\n" +
				"-- Step 2: Update existing records that have changes\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = (SELECT CAST(source.updated_at AS TIMESTAMP_TZ) FROM (SELECT id, col1, col2, updated_at from source_table) AS source WHERE target.id = source.id LIMIT 1), _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, col1, col2, updated_at from source_table) AS source\n" +
				"    WHERE target.id = source.id AND (target.col1 IS DISTINCT FROM source.col1 OR target.col2 IS DISTINCT FROM source.col2 OR target.updated_at IS DISTINCT FROM source.updated_at)\n" +
				"  );\n\n" +
				"-- Step 3: Insert new records and new versions of changed records\n" +
				"INSERT INTO my.asset (id, col1, col2, updated_at, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.col1, source.col2, source.updated_at, CAST(source.updated_at AS TIMESTAMP_TZ), TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'), TRUE\n" +
				"FROM (SELECT id, col1, col2, updated_at from source_table) AS source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1 FROM my.asset AS target \n" +
				"  WHERE target.id = source.id AND target._is_current = TRUE\n" +
				");\n\n" +
				"COMMIT;",
		},
		{
			name: "scd2_full_refresh_by_column_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
					{Name: "updated_at", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, price, updated_at from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nCREATE OR REPLACE TABLE my.asset CLUSTER BY (_is_current, id) AS\n" +
				"SELECT\n" +
				"  CAST(updated_at AS TIMESTAMP_TZ) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, price, updated_at from source_table\n" +
				") AS src",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(tt.fullRefresh)
			render, err := m.Render(tt.asset, tt.query)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, strings.TrimSpace(tt.want), render)
			}
		})
	}
}

func TestBuildSCD2QueryByTime(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		asset       *pipeline.Asset
		query       string
		want        string
		wantErr     bool
		fullRefresh bool
	}{
		{
			name: "scd2_no_primary_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, event_name, ts from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_no_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByTime,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
				},
			},
			query:       "SELECT id, event_name from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_reserved_column_name_is_current",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "_is_current", Type: "BOOLEAN"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, _is_current from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_reserved_column_name_valid_from",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "_valid_from", Type: "TIMESTAMP"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, _valid_from from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_reserved_column_name_valid_until",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "_valid_until", Type: "TIMESTAMP"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, _valid_until from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_invalid_incremental_key_type",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "VARCHAR"},
				},
			},
			query:       "SELECT id, event_name, ts from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_table_exists_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "DATE"},
				},
			},
			query: "SELECT id, event_name, ts from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nBEGIN TRANSACTION;\n\n" +
				"-- Capture timestamp once for consistency across all operations\n" +
				"SET current_scd2_ts = CURRENT_TIMESTAMP();\n\n" +
				"-- Step 1: Update expired records that are no longer in source\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND NOT EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, event_name, ts from source_table) AS source \n" +
				"    WHERE target.id = source.id\n" +
				"  );\n\n" +
				"-- Step 2: Handle new and changed records\n" +
				"MERGE INTO my.asset AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, event_name, ts from source_table\n" +
				"  )\n" +
				"  SELECT s1.*, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM s1\n" +
				"  JOIN   my.asset AS t1 USING (id)\n" +
				"  WHERE  t1._valid_from < CAST(s1.ts AS TIMESTAMP_TZ) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target._is_current AND source._is_current\n\n" +
				"WHEN MATCHED AND (\n" +
				"  target._valid_from < CAST(source.ts AS TIMESTAMP_TZ)\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CAST(source.ts AS TIMESTAMP_TZ),\n" +
				"    target._is_current  = FALSE\n\n" +
				"WHEN NOT MATCHED THEN\n" +
				"  INSERT (id, event_name, ts, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.event_name, source.ts, CAST(source.ts AS TIMESTAMP_TZ), TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'), TRUE);\n\n" +
				"COMMIT;",
		},
		{
			name: "scd2_multiple_primary_keys_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_type", PrimaryKey: true, Type: "VARCHAR"},
					{Name: "col1", Type: "VARCHAR"},
					{Name: "col2", Type: "VARCHAR"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query: "SELECT id, event_type, col1, col2, ts from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nBEGIN TRANSACTION;\n\n" +
				"-- Capture timestamp once for consistency across all operations\n" +
				"SET current_scd2_ts = CURRENT_TIMESTAMP();\n\n" +
				"-- Step 1: Update expired records that are no longer in source\n" +
				"UPDATE my.asset AS target\n" +
				"SET _valid_until = $current_scd2_ts, _is_current = FALSE\n" +
				"WHERE target._is_current = TRUE\n" +
				"  AND NOT EXISTS (\n" +
				"    SELECT 1 FROM (SELECT id, event_type, col1, col2, ts from source_table) AS source \n" +
				"    WHERE target.id = source.id AND target.event_type = source.event_type\n" +
				"  );\n\n" +
				"-- Step 2: Handle new and changed records\n" +
				"MERGE INTO my.asset AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, event_type, col1, col2, ts from source_table\n" +
				"  )\n" +
				"  SELECT s1.*, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM s1\n" +
				"  JOIN   my.asset AS t1 USING (id, event_type)\n" +
				"  WHERE  t1._valid_from < CAST(s1.ts AS TIMESTAMP_TZ) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target.event_type = source.event_type AND target._is_current AND source._is_current\n\n" +
				"WHEN MATCHED AND (\n" +
				"  target._valid_from < CAST(source.ts AS TIMESTAMP_TZ)\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CAST(source.ts AS TIMESTAMP_TZ),\n" +
				"    target._is_current  = FALSE\n\n" +
				"WHEN NOT MATCHED THEN\n" +
				"  INSERT (id, event_type, col1, col2, ts, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.event_type, source.col1, source.col2, source.ts, CAST(source.ts AS TIMESTAMP_TZ), TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'), TRUE);\n\n" +
				"COMMIT;",
		},
		{
			name: "scd2_full_refresh_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "DATE"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nCREATE OR REPLACE TABLE my.asset CLUSTER BY (_is_current, id) AS\n" +
				"SELECT\n" +
				"  CAST(ts AS TIMESTAMP_TZ) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, event_name, ts from source_table\n" +
				") AS src",
		},
		{
			name: "scd2_full_refresh_with_custom_clustering",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
					ClusterBy:      []string{"event_type", "id"},
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Type: "INTEGER"},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "DATE"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			want: "ALTER SESSION SET TIMEZONE = 'UTC';\nCREATE OR REPLACE TABLE my.asset CLUSTER BY (event_type, id) AS\n" +
				"SELECT\n" +
				"  CAST(ts AS TIMESTAMP_TZ) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, event_name, ts from source_table\n" +
				") AS src",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(tt.fullRefresh)
			render, err := m.Render(tt.asset, tt.query)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, strings.TrimSpace(tt.want), render)
			}
		})
	}
}

func TestSCD2ByColumnWithIncrementalKeyInsertSkipsOnlyKeysWithCurrentVersion(t *testing.T) {
	t.Parallel()

	// The final INSERT must check current versions only. Also matching a closed
	// version whose _valid_until equals the source's incremental_key re-inserted
	// every changed record as a second current row on each later run (#2770).
	asset := &pipeline.Asset{
		Name: "my.asset",
		Type: pipeline.AssetTypeSnowflakeQuery,
		Materialization: pipeline.Materialization{
			Type:           pipeline.MaterializationTypeTable,
			Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
			IncrementalKey: "ts",
		},
		Columns: []pipeline.Column{
			{Name: "id", PrimaryKey: true, Type: "INTEGER"},
			{Name: "name", Type: "VARCHAR"},
			{Name: "ts", Type: "TIMESTAMP"},
		},
	}

	render, err := NewMaterializer(false).Render(asset, "SELECT id, name, ts from source_table")
	require.NoError(t, err)

	_, insert, found := strings.Cut(render, "INSERT INTO")
	require.True(t, found, "no INSERT in:\n%s", render)
	assert.Contains(t, insert, "target._is_current = TRUE")
	assert.NotContains(t, insert, "target._is_current = FALSE")
}

func TestMaterializer_RenderIceberg(t *testing.T) {
	t.Parallel()

	icebergAsset := func(strategy pipeline.MaterializationStrategy, settings pipeline.SnowflakeConfig) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "my.asset",
			Type: pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    strategy,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			Snowflake: settings,
			Columns: []pipeline.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true},
				{Name: "name", Type: "VARCHAR"},
			},
		}
	}

	tests := []struct {
		name        string
		asset       *pipeline.Asset
		fullRefresh bool
		want        string
	}{
		{
			name:  "create+replace without volume uses the Snowflake default volume",
			asset: icebergAsset(pipeline.MaterializationStrategyCreateReplace, pipeline.SnowflakeConfig{}),
			want:  "CREATE OR REPLACE ICEBERG TABLE my.asset  CATALOG = 'SNOWFLAKE' AS\nSELECT 1",
		},
		{
			name: "create+replace with volume, base location and cluster by",
			asset: func() *pipeline.Asset {
				a := icebergAsset(pipeline.MaterializationStrategyCreateReplace, pipeline.SnowflakeConfig{
					ExternalVolume: "my_vol",
					BaseLocation:   "analytics/it's",
				})
				a.Materialization.ClusterBy = []string{"id"}
				return a
			}(),
			want: "CREATE OR REPLACE ICEBERG TABLE my.asset CLUSTER BY (id) CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'my_vol' BASE_LOCATION = 'analytics/it''s' AS\nSELECT 1",
		},
		{
			name:        "full refresh of an incremental strategy creates an Iceberg table",
			asset:       icebergAsset(pipeline.MaterializationStrategyMerge, pipeline.SnowflakeConfig{ExternalVolume: "my_vol"}),
			fullRefresh: true,
			want:        "CREATE OR REPLACE ICEBERG TABLE my.asset  CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'my_vol' AS\nSELECT 1",
		},
		{
			name:  "merge writes into the existing table unchanged",
			asset: icebergAsset(pipeline.MaterializationStrategyMerge, pipeline.SnowflakeConfig{}),
			want: "MERGE INTO my.asset target\nUSING (SELECT 1) source ON target.id = source.id\n\n" +
				"WHEN NOT MATCHED THEN INSERT(id, name) VALUES(id, name);",
		},
		{
			name:  "ddl creates an Iceberg table",
			asset: icebergAsset(pipeline.MaterializationStrategyDDL, pipeline.SnowflakeConfig{ExternalVolume: "my_vol"}),
			want:  "CREATE ICEBERG TABLE IF NOT EXISTS my.asset (\nid INTEGER,\nname VARCHAR,\nprimary key (id)\n) CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'my_vol'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			render, err := NewMaterializer(tt.fullRefresh).Render(tt.asset, "SELECT 1")
			require.NoError(t, err)
			assert.Equal(t, tt.want, render)
		})
	}
}

func TestMaterializer_RenderIcebergSCD2UsesLocalTimestamps(t *testing.T) {
	t.Parallel()

	for _, strategy := range []pipeline.MaterializationStrategy{pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime} {
		for _, fullRefresh := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/full_refresh=%t", strategy, fullRefresh), func(t *testing.T) {
				t.Parallel()
				asset := &pipeline.Asset{
					Name: "my.asset",
					Type: pipeline.AssetTypeSnowflakeQuery,
					Materialization: pipeline.Materialization{
						Type:           pipeline.MaterializationTypeTable,
						Strategy:       strategy,
						IncrementalKey: "ts",
						TableFormat:    pipeline.MaterializationTableFormatIceberg,
					},
					Snowflake: pipeline.SnowflakeConfig{ExternalVolume: "my_vol"},
					Columns: []pipeline.Column{
						{Name: "id", Type: "INTEGER", PrimaryKey: true},
						{Name: "ts", Type: "TIMESTAMP"},
					},
				}

				render, err := NewMaterializer(fullRefresh).Render(asset, "SELECT id, ts FROM source_table")
				require.NoError(t, err)

				// Iceberg tables reject TIMESTAMP_TZ and timestamps above microsecond precision.
				assert.NotContains(t, render, "TIMESTAMP_TZ")
				assert.Contains(t, render, "CAST('9999-12-31 23:59:59' AS TIMESTAMP_LTZ(6))")
				assert.Contains(t, render, "AS TIMESTAMP_LTZ(6))")
				if fullRefresh {
					assert.Contains(t, render, "CREATE OR REPLACE ICEBERG TABLE my.asset CLUSTER BY (_is_current, id) CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'my_vol' AS")
				}
			})
		}
	}
}

func intp(i int) *int { return &i }

func TestMergeAndSCD2WriteTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		a := &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeSnowflakeQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "TS", SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
			Columns: []pipeline.Column{
				{Name: "ID", PrimaryKey: true},
				{Name: "NAME", UpdateOnMerge: true},
				{Name: "TS", Type: "TIMESTAMP"},
			},
		}
		return a
	}
	query := "SELECT ID, NAME, TS, SIGNUP_DATE FROM raw.src"
	names := []string{"ID", "NAME", "TS", "SIGNUP_DATE", "_VALID_FROM"}

	merge, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge).WithInsertColumns(names[:4]), query)
	require.NoError(t, err)
	assert.Contains(t, merge, "WHEN MATCHED THEN UPDATE SET target.NAME = source.NAME\n", "only update_on_merge columns are updated, as before")
	assert.Contains(t, merge, `WHEN NOT MATCHED THEN INSERT("ID", "NAME", "TS", "SIGNUP_DATE") VALUES("ID", "NAME", "TS", "SIGNUP_DATE")`)
	before, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge), query)
	require.NoError(t, err)
	assert.Contains(t, before, "WHEN NOT MATCHED THEN INSERT(ID, NAME, TS) VALUES(ID, NAME, TS)", "without the check's names: the declared columns")

	for name, build := range map[string]func(*pipeline.Asset, string) (string, error){
		"by column": buildSCD2ByColumnQuery,
		"by time":   buildSCD2ByTimeQuery,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			strategy := pipeline.MaterializationStrategySCD2ByColumn
			if name == "by time" {
				strategy = pipeline.MaterializationStrategySCD2ByTime
			}
			// the query's _VALID_FROM is left out: SCD2 writes its own, once
			got, err := build(asset(strategy).WithInsertColumns(names), query)
			require.NoError(t, err)
			assert.Contains(t, got, `("ID", "NAME", "TS", "SIGNUP_DATE", _valid_from, _valid_until, _is_current)`)
			assert.NotContains(t, got, "SIGNUP_DATE !=", "a new column isn't a change until it's declared")
			before, err := build(asset(strategy), query)
			require.NoError(t, err)
			assert.Contains(t, before, "(ID, NAME, TS, _valid_from, _valid_until, _is_current)", "without the check's names: the declared columns")
		})
	}
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	cols := []sqlparser.Column{{Name: "SIGNUP_DATE", Type: "DATE"}, {Name: "MyId", Type: "NUMBER(38,0)"}}
	got, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "TESTING.TARGET"}, cols)
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER TABLE TESTING.TARGET ADD COLUMN IF NOT EXISTS "SIGNUP_DATE" DATE, "MyId" NUMBER(38,0)`}, got,
		"one ALTER for all, a quoted name keeps its case")

	iceberg := &pipeline.Asset{Name: "TESTING.TARGET", Materialization: pipeline.Materialization{TableFormat: pipeline.MaterializationTableFormatIceberg}}
	ice, err := (&DB{}).AddColumnsSQL(iceberg, cols[:1])
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER ICEBERG TABLE TESTING.TARGET ADD COLUMN IF NOT EXISTS "SIGNUP_DATE" DATE`}, ice, "Iceberg tables reject plain ALTER TABLE")

	sized := []sqlparser.Column{
		{Name: "A", Type: "VARCHAR(16777216)"},
		{Name: "B", Type: "varchar (20)"},
		{Name: "C", Type: "CHAR(5)"},
		{Name: "D", Type: "STRING(20)"},
		{Name: "E", Type: "BINARY(10)"},
		{Name: "F", Type: "NUMBER(10,2)"},
		{Name: "G", Type: "TIMESTAMP_NTZ(6)"},
	}
	widened, err := (&DB{}).AddColumnsSQL(iceberg, sized)
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER ICEBERG TABLE TESTING.TARGET ADD COLUMN IF NOT EXISTS "A" VARCHAR, "B" VARCHAR, "C" VARCHAR, "D" VARCHAR, ` +
		`"E" BINARY, "F" NUMBER(10,2), "G" TIMESTAMP_NTZ(6)`}, widened, "Iceberg takes strings and binaries at their maximum length only")

	native, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "TESTING.TARGET"}, sized[:1])
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER TABLE TESTING.TARGET ADD COLUMN IF NOT EXISTS "A" VARCHAR(16777216)`}, native, "native tables keep the length")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	got, err := (&DB{}).DropNotNullSQL(&pipeline.Asset{Name: "TESTING.TARGET"}, []sqlparser.Column{{Name: "NAME"}, {Name: "MyId"}})
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER TABLE TESTING.TARGET ALTER COLUMN "NAME" DROP NOT NULL`, `ALTER TABLE TESTING.TARGET ALTER COLUMN "MyId" DROP NOT NULL`}, got)

	iceberg := &pipeline.Asset{Name: "TESTING.TARGET", Materialization: pipeline.Materialization{TableFormat: pipeline.MaterializationTableFormatIceberg}}
	ice, err := (&DB{}).DropNotNullSQL(iceberg, []sqlparser.Column{{Name: "NAME"}})
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER ICEBERG TABLE TESTING.TARGET ALTER COLUMN "NAME" DROP NOT NULL`}, ice)
}
