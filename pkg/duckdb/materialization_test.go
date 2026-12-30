package duck

import (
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
			want:  "CREATE OR REPLACE VIEW my.asset AS\nSELECT 1",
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
			want: `BEGIN TRANSACTION;
DROP TABLE IF EXISTS my.asset; 
CREATE TABLE my.asset AS SELECT 1;
COMMIT;`,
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
			want: `BEGIN TRANSACTION;
DROP TABLE IF EXISTS my.asset; 
CREATE TABLE my.asset AS SELECT 1;
COMMIT;`,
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
				"DELETE FROM my.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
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
					IncrementalPredicate: " target.region = 'eu' AND period = 1086 ",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my.asset AS target WHERE batch_id in \\(SELECT DISTINCT batch_id FROM __bruin_tmp_.+\\) AND \\(target.region = 'eu' AND period = 1086\\);\n" +
				"INSERT INTO my.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "delete+insert ignores a blank incremental predicate",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "dt",
					IncrementalPredicate: "   ",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},

		{
			name: "delete+insert semicolon comment out ",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
			},
			query: "SELECT 1 --this is a comment",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1 --this is a comment;\n" +
				"DELETE FROM my.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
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
			name: "merge with primary keys but no update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "name", Type: "varchar", PrimaryKey: false},
				},
			},
			query: "SELECT 1 as id, 'abc' as name",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 'abc' as name;\n" +
				"INSERT INTO my\\.asset \\(id, name\\) SELECT id, name FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "merge with update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "name", Type: "varchar", UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 'abc' as name",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 'abc' as name;\n" +
				"UPDATE my\\.asset AS target SET name = source\\.name FROM __bruin_merge_tmp_.+ AS source WHERE target\\.id IS NOT DISTINCT FROM source\\.id;\n" +
				"INSERT INTO my\\.asset \\(id, name\\) SELECT id, name FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "merge with merge_sql custom logic",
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
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 15 as col_a, 50 as col_b, 'updated' as col_c;\n" +
				"UPDATE my\\.asset AS target SET col_a = GREATEST\\(target\\.col_a, source\\.col_a\\), col_b = target\\.col_b \\+ source\\.col_b, col_c = source\\.col_c FROM __bruin_merge_tmp_.+ AS source WHERE target\\.id IS NOT DISTINCT FROM source\\.id;\n" +
				"INSERT INTO my\\.asset \\(id, col_a, col_b, col_c\\) SELECT id, col_a, col_b, col_c FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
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
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 15 as col_a;\n" +
				"UPDATE my\\.asset AS target SET col_a = LEAST\\(target\\.col_a, source\\.col_a\\) FROM __bruin_merge_tmp_.+ AS source WHERE target\\.id IS NOT DISTINCT FROM source\\.id;\n" +
				"INSERT INTO my\\.asset \\(id, col_a\\) SELECT id, col_a FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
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
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 15 as col_a;\n" +
				"UPDATE my\\.asset AS target SET col_a = COALESCE\\(source\\.col_a, target\\.col_a\\) FROM __bruin_merge_tmp_.+ AS source WHERE target\\.id IS NOT DISTINCT FROM source\\.id;\n" +
				"INSERT INTO my\\.asset \\(id, col_a\\) SELECT id, col_a FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "merge with composite primary keys and update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "category", Type: "varchar", PrimaryKey: true},
					{Name: "name", Type: "varchar", UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 'A' as category, 'abc' as name",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_tmp_.+ AS SELECT 1 as id, 'A' as category, 'abc' as name;\n" +
				"UPDATE my\\.asset AS target SET name = source\\.name FROM __bruin_merge_tmp_.+ AS source WHERE target\\.id IS NOT DISTINCT FROM source\\.id AND target\\.category IS NOT DISTINCT FROM source\\.category;\n" +
				"INSERT INTO my\\.asset \\(id, category, name\\) SELECT id, category, name FROM __bruin_merge_tmp_.+ AS source WHERE NOT EXISTS \\(SELECT 1 FROM my\\.asset AS target WHERE target\\.id IS NOT DISTINCT FROM source\\.id AND target\\.category IS NOT DISTINCT FROM source\\.category\\);\n" +
				"DROP TABLE __bruin_merge_tmp_.+;\n" +
				"COMMIT;$",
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
			}

			assert.Regexp(t, tt.want, render)
		})
	}
}

func TestBuildDDLQuery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    string
		wantErr bool
	}{
		{
			name: "basic table creation",
			asset: &pipeline.Asset{
				Name: "my_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "name", Type: "STRING"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table (\n  id INT64,\n  name STRING\n)",
		},
		{
			name: "table with primary key",
			asset: &pipeline.Asset{
				Name: "my_table_with_pk",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "name", Type: "STRING"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table_with_pk (\n  id INT64,\n  name STRING,\n  PRIMARY KEY (id)\n)",
		},
		{
			name: "table with multiple primary keys",
			asset: &pipeline.Asset{
				Name: "my_table_with_multiple_pks",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "category", Type: "STRING", PrimaryKey: true},
					{Name: "name", Type: "STRING"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table_with_multiple_pks (\n  id INT64,\n  category STRING,\n  name STRING,\n  PRIMARY KEY (id, category)\n)",
		},
		{
			name: "table with column comments",
			asset: &pipeline.Asset{
				Name: "my_table_with_comments",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", Description: "Identifier for the record"},
					{Name: "name", Type: "STRING", Description: "Name of the person"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table_with_comments (\n  id INT64,\n  name STRING\n);\n" +
				"COMMENT ON COLUMN my_table_with_comments.id IS 'Identifier for the record';\n" +
				"COMMENT ON COLUMN my_table_with_comments.name IS 'Name of the person';",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := buildDDLQuery(tt.asset, "")
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestDataVaultMaterializations(t *testing.T) {
	t.Parallel()

	t.Run("hub creates table and inserts only new hash keys", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.hub_customer",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultHub,
			},
			Columns: []pipeline.Column{
				{Name: "customer_hk", Type: "VARCHAR", PrimaryKey: true},
				{Name: "customer_bk", Type: "VARCHAR"},
				{Name: "load_dts", Type: "TIMESTAMP"},
				{Name: "record_source", Type: "VARCHAR"},
			},
		}

		got, err := NewMaterializer(false).Render(asset, "select customer_hk, customer_bk, load_dts, record_source from stg.crm_customer_hashed")
		require.NoError(t, err)

		assert.Contains(t, got, "CREATE SCHEMA IF NOT EXISTS rdv")
		assert.Contains(t, got, "CREATE TABLE IF NOT EXISTS rdv.hub_customer")
		assert.Contains(t, got, "PRIMARY KEY (customer_hk)")
		assert.Contains(t, got, "ROW_NUMBER() OVER (PARTITION BY source.customer_hk ORDER BY source.load_dts ASC) AS __bruin_row_number")
		assert.Contains(t, got, "WHERE target.customer_hk = source.customer_hk")
		assert.NotContains(t, got, "ON CONFLICT")
	})

	t.Run("link dedupes by link hash key", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.link_customer_order",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultLink,
			},
			Columns: []pipeline.Column{
				{Name: "customer_order_hk", Type: "VARCHAR", PrimaryKey: true},
				{Name: "customer_hk", Type: "VARCHAR"},
				{Name: "order_hk", Type: "VARCHAR"},
				{Name: "load_dts", Type: "TIMESTAMP"},
				{Name: "record_source", Type: "VARCHAR"},
			},
		}

		got, err := NewMaterializer(false).Render(asset, "select customer_order_hk, customer_hk, order_hk, load_dts, record_source from stg.customer_orders")
		require.NoError(t, err)

		assert.Contains(t, got, "PRIMARY KEY (customer_order_hk)")
		assert.Contains(t, got, "ROW_NUMBER() OVER (PARTITION BY source.customer_order_hk ORDER BY source.load_dts ASC) AS __bruin_row_number")
		assert.Contains(t, got, "source.customer_hk IS NOT NULL")
		assert.Contains(t, got, "source.order_hk IS NOT NULL")
		assert.Contains(t, got, "WHERE target.customer_order_hk = source.customer_order_hk")
	})

	t.Run("satellite inserts only changed hashdiff rows", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.sat_customer_details",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
			},
			Columns: []pipeline.Column{
				{Name: "customer_hk", Type: "VARCHAR", PrimaryKey: true},
				{Name: "hashdiff", Type: "VARCHAR"},
				{Name: "load_dts", Type: "TIMESTAMP"},
				{Name: "record_source", Type: "VARCHAR"},
				{Name: "customer_name", Type: "VARCHAR"},
			},
		}

		got, err := NewMaterializer(false).Render(asset, "select customer_hk, hashdiff, load_dts, record_source, customer_name from stg.crm_customer_hashed")
		require.NoError(t, err)

		assert.Contains(t, got, "PRIMARY KEY (customer_hk, load_dts)")
		assert.Contains(t, got, "LAG(dedup.hashdiff) OVER (PARTITION BY dedup.customer_hk ORDER BY dedup.load_dts, dedup.hashdiff) AS __bruin_previous_hashdiff")
		assert.Contains(t, got, "latest.hashdiff IS DISTINCT FROM source.hashdiff")
		assert.Contains(t, got, "source.__bruin_previous_hashdiff IS DISTINCT FROM source.hashdiff")
		assert.Contains(t, got, "target.customer_hk = source.customer_hk AND target.load_dts = source.load_dts")
	})

	t.Run("full refresh keeps Data Vault DDL and load semantics", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.hub_customer",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultHub,
			},
			Columns: []pipeline.Column{
				{Name: "customer_hk", Type: "VARCHAR", PrimaryKey: true},
				{Name: "customer_bk", Type: "VARCHAR"},
				{Name: "load_dts", Type: "TIMESTAMP"},
				{Name: "record_source", Type: "VARCHAR"},
			},
		}

		got, err := NewMaterializer(true).Render(asset, "select customer_hk, customer_bk, load_dts, record_source from stg.crm_customer_hashed")
		require.NoError(t, err)

		assert.Contains(t, got, "DROP TABLE IF EXISTS rdv.hub_customer;")
		assert.Contains(t, got, "CREATE TABLE IF NOT EXISTS rdv.hub_customer")
		assert.NotContains(t, got, "CREATE TABLE rdv.hub_customer AS")
	})

	t.Run("refuses to guess the hash key when several columns are primary keys", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.sat_customer_details",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
			},
			Columns: []pipeline.Column{
				{Name: "load_dts", Type: "TIMESTAMP", PrimaryKey: true},
				{Name: "customer_hk", Type: "VARCHAR", PrimaryKey: true},
				{Name: "hashdiff", Type: "VARCHAR"},
				{Name: "record_source", Type: "VARCHAR"},
			},
		}

		_, err := NewMaterializer(false).Render(asset, "select customer_hk, hashdiff, load_dts, record_source from stg.crm_customer_hashed")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "mark it with datavault_role: parent_hash_key")
	})

	t.Run("an explicit role resolves the hash key even with several primary keys", func(t *testing.T) {
		t.Parallel()

		asset := &pipeline.Asset{
			Name: "rdv.sat_customer_details",
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
			},
			Columns: []pipeline.Column{
				{Name: "load_dts", Type: "TIMESTAMP", PrimaryKey: true},
				{Name: "customer_hk", Type: "VARCHAR", PrimaryKey: true, Meta: map[string]string{"datavault_role": "parent_hash_key"}},
				{Name: "hashdiff", Type: "VARCHAR"},
				{Name: "record_source", Type: "VARCHAR"},
			},
		}

		got, err := NewMaterializer(false).Render(asset, "select customer_hk, hashdiff, load_dts, record_source from stg.crm_customer_hashed")
		require.NoError(t, err)

		assert.Contains(t, got, "customer_hk VARCHAR NOT NULL")
		assert.Contains(t, got, "PRIMARY KEY (load_dts, customer_hk)")
	})
}

func TestDuckDBTimestampWithTimeZone(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "CAST(s.updated_at AS TIMESTAMP) AT TIME ZONE 'UTC'", duckDBTimestampWithTimeZone("s.updated_at", "TIMESTAMP"))
	assert.Equal(t, "CAST(s.updated_at AS TIMESTAMP) AT TIME ZONE 'UTC'", duckDBTimestampWithTimeZone("s.updated_at", "DATE"))
	assert.Equal(t, "CAST(s.updated_at AS TIMESTAMPTZ)", duckDBTimestampWithTimeZone("s.updated_at", "TIMESTAMP WITH TIME ZONE"))
	assert.Equal(t, "CAST(s.updated_at AS TIMESTAMPTZ)", duckDBTimestampWithTimeZone("s.updated_at", "TIMESTAMPTZ"))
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
			name: "scd2_invalid_incremental_key_type",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "updated_at", Type: "VARCHAR"},
				},
			},
			query:   "SELECT id, updated_at from source_table",
			wantErr: true,
		},
		{
			name: "scd2_basic_column_change_detection and partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategySCD2ByColumn,
					PartitionBy: "id",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "col1"},
					{Name: "col2"},
				},
			},
			query: "SELECT id, col1, col2 from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"WITH\n" +
				"time_now AS (\n" +
				"\tSELECT CURRENT_TIMESTAMP AS now\n" +
				"),\n" +
				"source AS (\n" +
				"\tSELECT id, col1, col2,\n" +
				"\tTRUE as _matched_by_source\n" +
				"\tFROM (SELECT id, col1, col2 from source_table\n" +
				"\t)\n" +
				"),\n" +
				"target AS (\n" +
				"\tSELECT id, col1, col2, _valid_from, _valid_until, _is_current,\n" +
				"\tTRUE as _matched_by_target FROM my.asset\n" +
				"),\n" +
				"current_data AS (\n" +
				"\tSELECT id, col1, col2, _valid_from, _valid_until, _is_current, _matched_by_target\n" +
				"\tFROM target as t\n" +
				"\tWHERE _is_current = TRUE\n" +
				"),\n" +
				"--current or updated (expired) existing rows from target\n" +
				"to_keep AS (\n" +
				"\tSELECT t.id, t.col1, t.col2,\n" +
				"\tt._valid_from,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.col1 IS DISTINCT FROM s.col1 OR t.col2 IS DISTINCT FROM s.col2) THEN (SELECT now FROM time_now)\n" +
				"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)\n" +
				"\t\t\tELSE t._valid_until\n" +
				"\t\tEND AS _valid_until,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.col1 IS DISTINCT FROM s.col1 OR t.col2 IS DISTINCT FROM s.col2) THEN FALSE\n" +
				"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE\n" +
				"\t\t\tELSE t._is_current\n" +
				"\t\tEND AS _is_current\n" +
				"\tFROM target t\n" +
				"\tLEFT JOIN source s ON (t.id = s.id) AND t._is_current = TRUE\n" +
				"),\n" +
				"--new/updated rows from source\n" +
				"to_insert AS (\n" +
				"\tSELECT s.id AS id, s.col1 AS col1, s.col2 AS col2,\n" +
				"\t(SELECT now FROM time_now) AS _valid_from,\n" +
				"\tTIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"\tTRUE AS _is_current\n" +
				"\tFROM source s\n" +
				"\tLEFT JOIN current_data t ON (t.id = s.id)\n" +
				"\tWHERE (_matched_by_target IS NULL) OR (t.col1 IS DISTINCT FROM s.col1 OR t.col2 IS DISTINCT FROM s.col2)\n" +
				")\n" +
				"SELECT id, col1, col2, _valid_from, _valid_until, _is_current FROM to_keep\n" +
				"UNION ALL\n" +
				"SELECT id, col1, col2, _valid_from, _valid_until, _is_current FROM to_insert;",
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
				},
			},
			query: "SELECT id, category, name from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"WITH\n" +
				"time_now AS (\n" +
				"\tSELECT CURRENT_TIMESTAMP AS now\n" +
				"),\n" +
				"source AS (\n" +
				"\tSELECT id, category, name,\n" +
				"\tTRUE as _matched_by_source\n" +
				"\tFROM (SELECT id, category, name from source_table\n" +
				"\t)\n" +
				"),\n" +
				"target AS (\n" +
				"\tSELECT id, category, name, _valid_from, _valid_until, _is_current,\n" +
				"\tTRUE as _matched_by_target FROM my.asset\n" +
				"),\n" +
				"current_data AS (\n" +
				"\tSELECT id, category, name, _valid_from, _valid_until, _is_current, _matched_by_target\n" +
				"\tFROM target as t\n" +
				"\tWHERE _is_current = TRUE\n" +
				"),\n" +
				"--current or updated (expired) existing rows from target\n" +
				"to_keep AS (\n" +
				"\tSELECT t.id, t.category, t.name,\n" +
				"\tt._valid_from,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.name IS DISTINCT FROM s.name) THEN (SELECT now FROM time_now)\n" +
				"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)\n" +
				"\t\t\tELSE t._valid_until\n" +
				"\t\tEND AS _valid_until,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.name IS DISTINCT FROM s.name) THEN FALSE\n" +
				"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE\n" +
				"\t\t\tELSE t._is_current\n" +
				"\t\tEND AS _is_current\n" +
				"\tFROM target t\n" +
				"\tLEFT JOIN source s ON (t.id = s.id AND t.category = s.category) AND t._is_current = TRUE\n" +
				"),\n" +
				"--new/updated rows from source\n" +
				"to_insert AS (\n" +
				"\tSELECT s.id AS id, s.category AS category, s.name AS name,\n" +
				"\t(SELECT now FROM time_now) AS _valid_from,\n" +
				"\tTIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"\tTRUE AS _is_current\n" +
				"\tFROM source s\n" +
				"\tLEFT JOIN current_data t ON (t.id = s.id AND t.category = s.category)\n" +
				"\tWHERE (_matched_by_target IS NULL) OR (t.name IS DISTINCT FROM s.name)\n" +
				")\n" +
				"SELECT id, category, name, _valid_from, _valid_until, _is_current FROM to_keep\n" +
				"UNION ALL\n" +
				"SELECT id, category, name, _valid_from, _valid_until, _is_current FROM to_insert;",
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
					{Name: "updated_at", Type: "timestamp"},
				},
			},
			query: "SELECT id, col1, updated_at from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"WITH\n" +
				"time_now AS (\n" +
				"\tSELECT CURRENT_TIMESTAMP AS now\n" +
				"),\n" +
				"source AS (\n" +
				"\tSELECT id, col1, updated_at,\n" +
				"\tTRUE as _matched_by_source\n" +
				"\tFROM (SELECT id, col1, updated_at from source_table\n" +
				"\t)\n" +
				"),\n" +
				"target AS (\n" +
				"\tSELECT id, col1, updated_at, _valid_from, _valid_until, _is_current,\n" +
				"\tTRUE as _matched_by_target FROM my.asset\n" +
				"),\n" +
				"current_data AS (\n" +
				"\tSELECT id, col1, updated_at, _valid_from, _valid_until, _is_current, _matched_by_target\n" +
				"\tFROM target as t\n" +
				"\tWHERE _is_current = TRUE\n" +
				"),\n" +
				"--current or updated (expired) existing rows from target\n" +
				"to_keep AS (\n" +
				"\tSELECT t.id, t.col1, t.updated_at,\n" +
				"\tt._valid_from,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.col1 IS DISTINCT FROM s.col1 OR t.updated_at IS DISTINCT FROM s.updated_at) THEN CAST(s.updated_at AS TIMESTAMP) AT TIME ZONE 'UTC'\n" +
				"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)\n" +
				"\t\t\tELSE t._valid_until\n" +
				"\t\tEND AS _valid_until,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (t.col1 IS DISTINCT FROM s.col1 OR t.updated_at IS DISTINCT FROM s.updated_at) THEN FALSE\n" +
				"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE\n" +
				"\t\t\tELSE t._is_current\n" +
				"\t\tEND AS _is_current\n" +
				"\tFROM target t\n" +
				"\tLEFT JOIN source s ON (t.id = s.id) AND t._is_current = TRUE\n" +
				"),\n" +
				"--new/updated rows from source\n" +
				"to_insert AS (\n" +
				"\tSELECT s.id AS id, s.col1 AS col1, s.updated_at AS updated_at,\n" +
				"\tCAST(s.updated_at AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"\tTIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"\tTRUE AS _is_current\n" +
				"\tFROM source s\n" +
				"\tLEFT JOIN current_data t ON (t.id = s.id)\n" +
				"\tWHERE (_matched_by_target IS NULL) OR (t.col1 IS DISTINCT FROM s.col1 OR t.updated_at IS DISTINCT FROM s.updated_at)\n" +
				")\n" +
				"SELECT id, col1, updated_at, _valid_from, _valid_until, _is_current FROM to_keep\n" +
				"UNION ALL\n" +
				"SELECT id, col1, updated_at, _valid_from, _valid_until, _is_current FROM to_insert;",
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
				assert.Equal(t, tt.want, render)
			}
		})
	}
}

func TestBuildSCD2ByColumnFullRefreshQuery(t *testing.T) {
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
			name: "scd2_full_refresh_by_column_with_no_primary_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER"},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, price from source_table",
			wantErr:     true,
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
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.name, src.price,\n" +
				"CURRENT_TIMESTAMP AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, name, price from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_full_refresh_by_column_with_multiple_primary_keys",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "category", Type: "VARCHAR", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, category, name, price from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.category, src.name, src.price,\n" +
				"CURRENT_TIMESTAMP AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, category, name, price from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_full_refresh_with_custom_partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategySCD2ByColumn,
					PartitionBy: "category, id",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR"},
					{Name: "price", Type: "FLOAT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, price from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.name, src.price,\n" +
				"CURRENT_TIMESTAMP AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, name, price from source_table\n" +
				") AS src;",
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
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.name, src.price, src.updated_at,\n" +
				"CAST(src.updated_at AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, name, price, updated_at from source_table\n" +
				") AS src;",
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
				assert.Equal(t, tt.want, render)
			}
		})
	}
}

func TestBuildSCD2ByTimeQuery(t *testing.T) {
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
			query:   "SELECT id, event_name from source_table",
			wantErr: true,
		},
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
			query:   "SELECT id, event_name, ts from source_table",
			wantErr: true,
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
			query:   "SELECT id, _is_current from source_table",
			wantErr: true,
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
			query:   "SELECT id, _valid_from from source_table",
			wantErr: true,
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
			query:   "SELECT id, _valid_until from source_table",
			wantErr: true,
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
			query:   "SELECT id, event_name, ts from source_table",
			wantErr: true,
		},
		{
			name: "scd2_basic_time and partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_name"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query: "SELECT id, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"WITH\n" +
				"time_now AS (\n" +
				"\tSELECT CURRENT_TIMESTAMP AS now\n" +
				"),\n" +
				"source AS (\n" +
				"\tSELECT id, event_name, ts,\n" +
				"\tTRUE as _matched_by_source\n" +
				"\tFROM (SELECT id, event_name, ts from source_table\n" +
				"\t)\n" +
				"),\n" +
				"target AS (\n" +
				"\tSELECT id, event_name, ts, _valid_from, _valid_until, _is_current,\n" +
				"\tTRUE as _matched_by_target FROM my.asset\n" +
				"),\n" +
				"current_data AS (\n" +
				"\tSELECT id, event_name, ts, _valid_from, _valid_until, _is_current, _matched_by_target\n" +
				"\tFROM target as t\n" +
				"\tWHERE _is_current = TRUE\n" +
				"),\n" +
				"--current or updated (expired) existing rows from target\n" +
				"to_keep AS (\n" +
				"\tSELECT t.id, t.event_name, t.ts,\n" +
				"\tt._valid_from,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from) THEN CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC'\n" +
				"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)\n" +
				"\t\t\tELSE t._valid_until\n" +
				"\t\tEND AS _valid_until,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from) THEN FALSE\n" +
				"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE\n" +
				"\t\t\tELSE t._is_current\n" +
				"\t\tEND AS _is_current\n" +
				"\tFROM target t\n" +
				"\tLEFT JOIN source s ON (t.id = s.id) AND t._is_current = TRUE\n" +
				"),\n" +
				"--new/updated rows from source\n" +
				"to_insert AS (\n" +
				"\tSELECT s.id AS id, s.event_name AS event_name, s.ts AS ts,\n" +
				"\tCAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"\tTIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"\tTRUE AS _is_current\n" +
				"\tFROM source s\n" +
				"\tLEFT JOIN current_data t ON (t.id = s.id)\n" +
				"\tWHERE (_matched_by_target IS NULL) OR (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from)\n" +
				")\n" +
				"SELECT id, event_name, ts, _valid_from, _valid_until, _is_current FROM to_keep\n" +
				"UNION ALL\n" +
				"SELECT id, event_name, ts, _valid_from, _valid_until, _is_current FROM to_insert;",
		},
		{
			name: "scd2_multiple_primary_keys",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_name", PrimaryKey: true},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query: "SELECT id, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"WITH\n" +
				"time_now AS (\n" +
				"\tSELECT CURRENT_TIMESTAMP AS now\n" +
				"),\n" +
				"source AS (\n" +
				"\tSELECT id, event_name, ts,\n" +
				"\tTRUE as _matched_by_source\n" +
				"\tFROM (SELECT id, event_name, ts from source_table\n" +
				"\t)\n" +
				"),\n" +
				"target AS (\n" +
				"\tSELECT id, event_name, ts, _valid_from, _valid_until, _is_current,\n" +
				"\tTRUE as _matched_by_target FROM my.asset\n" +
				"),\n" +
				"current_data AS (\n" +
				"\tSELECT id, event_name, ts, _valid_from, _valid_until, _is_current, _matched_by_target\n" +
				"\tFROM target as t\n" +
				"\tWHERE _is_current = TRUE\n" +
				"),\n" +
				"--current or updated (expired) existing rows from target\n" +
				"to_keep AS (\n" +
				"\tSELECT t.id, t.event_name, t.ts,\n" +
				"\tt._valid_from,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from) THEN CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC'\n" +
				"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)\n" +
				"\t\t\tELSE t._valid_until\n" +
				"\t\tEND AS _valid_until,\n" +
				"\t\tCASE\n" +
				"\t\t\tWHEN _matched_by_source IS NOT NULL AND (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from) THEN FALSE\n" +
				"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE\n" +
				"\t\t\tELSE t._is_current\n" +
				"\t\tEND AS _is_current\n" +
				"\tFROM target t\n" +
				"\tLEFT JOIN source s ON (t.id = s.id AND t.event_name = s.event_name) AND t._is_current = TRUE\n" +
				"),\n" +
				"--new/updated rows from source\n" +
				"to_insert AS (\n" +
				"\tSELECT s.id AS id, s.event_name AS event_name, s.ts AS ts,\n" +
				"\tCAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"\tTIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"\tTRUE AS _is_current\n" +
				"\tFROM source s\n" +
				"\tLEFT JOIN current_data t ON (t.id = s.id AND t.event_name = s.event_name)\n" +
				"\tWHERE (_matched_by_target IS NULL) OR (CAST(s.ts AS TIMESTAMP) AT TIME ZONE 'UTC' > t._valid_from)\n" +
				")\n" +
				"SELECT id, event_name, ts, _valid_from, _valid_until, _is_current FROM to_keep\n" +
				"UNION ALL\n" +
				"SELECT id, event_name, ts, _valid_from, _valid_until, _is_current FROM to_insert;",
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
				assert.Equal(t, tt.want, render)
			}
		})
	}
}

func TestBuildSCD2ByTimeFullRefreshQuery(t *testing.T) {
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
			name: "scd2_full_refresh_by_time_with_no_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByTime,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "event_name", Type: "VARCHAR"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			wantErr:     true,
		},
		{
			name: "scd2_full_refresh_by_time_with_no_primary_key",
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
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			wantErr:     true,
		},

		{
			name: "scd2_full_refresh_by_time with incremental key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.event_name, src.ts,\n" +
				"CAST(src.ts AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, event_name, ts from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_full_refresh_by_time_with_multiple_primary_keys",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "category", Type: "VARCHAR", PrimaryKey: true},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, category, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.category, src.event_name, src.ts,\n" +
				"CAST(src.ts AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, category, event_name, ts from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_full_refresh_with_custom_partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
					PartitionBy:    "category, id",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INTEGER", PrimaryKey: true},
					{Name: "event_name", Type: "VARCHAR"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE my.asset AS\n" +
				"SELECT src.id, src.event_name, src.ts,\n" +
				"CAST(src.ts AS TIMESTAMP) AT TIME ZONE 'UTC' AS _valid_from,\n" +
				"TIMESTAMPTZ '9999-12-31 23:59:59+00' AS _valid_until,\n" +
				"TRUE AS _is_current\n" +
				"FROM (SELECT id, event_name, ts from source_table\n" +
				") AS src;",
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
				assert.Equal(t, tt.want, render)
			}
		})
	}
}

func intp(i int) *int { return &i }

func TestColumnMetadataDDL(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "orders",
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns: []pipeline.Column{
			{Name: "amount", Type: "numeric", Precision: intp(10), Scale: intp(2), Default: "0"},
			{Name: "name", Type: "varchar", Length: intp(255), Collation: "en_US"},
			{Name: "customer_id", Type: "integer", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
		},
	}
	render, err := NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Contains(t, render, "numeric(10, 2)")
	assert.Contains(t, render, "varchar(255)")
	assert.Contains(t, render, "DEFAULT 0")
	assert.Contains(t, render, "COLLATE")
	assert.Contains(t, render, "REFERENCES")
}

func TestMergeWritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		Columns: []pipeline.Column{
			{Name: "id", PrimaryKey: true},
			{Name: "name", UpdateOnMerge: true},
		},
	}
	got, err := buildMergeQuery(asset.WithInsertColumns([]string{"id", "name", "signup_date"}), "SELECT id, name, signup_date FROM raw.src")
	require.NoError(t, err)
	assert.Contains(t, got, `INSERT INTO ds.t ("id", "name", "signup_date") SELECT "id", "name", "signup_date" FROM`)
	assert.Contains(t, got, "SET name = source.name", "only update_on_merge columns are updated, as before")
}

func TestSCD2WritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	for _, strategy := range []pipeline.MaterializationStrategy{pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime} {
		t.Run(string(strategy), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name:            "ds.t",
				Type:            pipeline.AssetTypeDuckDBQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "ts", SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
				Columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "name"}, {Name: "ts", Type: "timestamp"}},
			}
			build := buildSCD2ByColumnQuery
			if strategy == pipeline.MaterializationStrategySCD2ByTime {
				build = buildSCD2ByTimeQuery
			}
			got, err := build(asset.WithInsertColumns([]string{"id", "name", "ts", "signup_date"}), "SELECT id, name, ts, signup_date FROM raw.src")
			require.NoError(t, err)
			assert.Contains(t, got, `SELECT "id", "name", "ts", "signup_date", _valid_from, _valid_until, _is_current FROM to_insert;`)
			assert.NotContains(t, got, `"signup_date" != `, "a new column isn't a change until it's declared")

			// a query over another SCD2 table returns its history columns too; SCD2 writes its own, once
			history, err := build(asset.WithInsertColumns([]string{"id", "name", "ts", "_valid_from", "_VALID_UNTIL", "_is_current"}), "SELECT * FROM raw.scd")
			require.NoError(t, err)
			assert.Contains(t, history, `SELECT "id", "name", "ts", _valid_from, _valid_until, _is_current FROM to_insert;`)
		})
	}
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	c := &Client{}
	got, err := c.AddColumnsSQL(&pipeline.Asset{Name: "ds.target"}, []sqlparser.Column{{Name: "Total", Type: "DECIMAL(38, 2)"}, {Name: "note", Type: "VARCHAR"}})
	require.NoError(t, err)
	assert.Equal(t, []string{
		`ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS "Total" DECIMAL(38, 2)`,
		`ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS "note" VARCHAR`,
	}, got, "one change per ALTER, the table named as the insert names it")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	c := &Client{}
	got, err := c.DropNotNullSQL(&pipeline.Asset{Name: "ds.target"}, []sqlparser.Column{{Name: "Total"}, {Name: "note"}})
	require.NoError(t, err)
	assert.Equal(t, []string{
		`ALTER TABLE ds.target ALTER COLUMN "Total" DROP NOT NULL`,
		`ALTER TABLE ds.target ALTER COLUMN "note" DROP NOT NULL`,
	}, got, "one change per ALTER")
}
