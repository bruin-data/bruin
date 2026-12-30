package bigquery

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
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
		exactMatch  bool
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
			want:  "CREATE OR REPLACE TABLE my.asset   AS\nSELECT 1",
		},
		{
			name: "materialize to a table, no partition or cluster, full refresh results in create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			fullRefresh: true,
			query:       "SELECT 1",
			want:        "CREATE OR REPLACE TABLE my.asset   AS\nSELECT 1",
		},
		{
			name: "materialize to a table with partition, no cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyCreateReplace,
					PartitionBy: "dt",
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset PARTITION BY dt  AS\nSELECT 1",
		},
		{
			name: "materialize to a table with partition and cluster, single field to cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyCreateReplace,
					PartitionBy: "dt",
					ClusterBy:   []string{"event_type"},
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset PARTITION BY dt CLUSTER BY event_type AS\nSELECT 1",
		},
		{
			name: "materialize to a table with partition and cluster, multiple fields to cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyCreateReplace,
					PartitionBy: "dt",
					ClusterBy:   []string{"event_type", "event_name"},
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset PARTITION BY dt CLUSTER BY event_type, event_name AS\nSELECT 1",
		},
		{
			name: "materialize to a table with BigQuery partition options",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyCreateReplace,
					PartitionBy: "dt",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter:  boolp(true),
					PartitionExpirationDays: floatp(7.5),
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset PARTITION BY dt  OPTIONS \\(require_partition_filter = TRUE, partition_expiration_days = 7.5\\) AS\nSELECT 1",
		},
		{
			name: "require partition filter requires a partitioned table",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "zero partition expiration disables an inherited value for an unpartitioned table",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(0),
				},
			},
			query: "SELECT 1",
			want:  "CREATE OR REPLACE TABLE my.asset   AS\nSELECT 1",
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
			name: "truncate+insert wraps truncate and insert in a transaction",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyTruncateInsert,
				},
			},
			query: "SELECT 1 as id, 'test' as name",
			want: `BEGIN TRANSACTION;
TRUNCATE TABLE my.asset;
INSERT INTO my.asset SELECT 1 as id, 'test' as name;
COMMIT TRANSACTION;`,
			exactMatch: true,
		},
		{
			name: "append rejects require partition filter without a partitioned table",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "truncate+insert rejects require partition filter without a partitioned table",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyTruncateInsert,
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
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
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert with empty column type",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
				Columns: []pipeline.Column{
					{Name: "somekey", Type: ""},
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert with UNKNOWN column type",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
				Columns: []pipeline.Column{
					{Name: "somekey", Type: "UNKNOWN"},
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert builds a proper transaction where columns are defined",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "somekey",
					PartitionBy:    "somekey",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
				Columns: []pipeline.Column{
					{Name: "somekey", Type: "date"},
				},
			},
			query: "SELECT 1",
			want: "^DECLARE distinct_keys.+ array<date>;\n" +
				"BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"SET distinct_keys_.+ = \\(SELECT array_agg\\(distinct somekey\\) FROM __bruin_tmp_.+\\);\n" +
				"DELETE FROM my\\.asset WHERE somekey in unnest\\(distinct_keys.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert adds the incremental predicate to the delete",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "batch_id",
					IncrementalPredicate: " target.dt >= '2026-07-01' ",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"DELETE FROM my\\.asset AS target WHERE batch_id in \\(SELECT DISTINCT batch_id FROM __bruin_tmp_.+\\) AND \\(target\\.dt >= '2026-07-01'\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert with a typed key adds the incremental predicate to the delete",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "batch_id",
					IncrementalPredicate: "target.dt >= '2026-07-01'",
				},
				Columns: []pipeline.Column{
					{Name: "batch_id", Type: "string"},
				},
			},
			query: "SELECT 1",
			want: "^DECLARE distinct_keys.+ array<string>;\n" +
				"BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1;\n" +
				"SET distinct_keys_.+ = \\(SELECT array_agg\\(distinct batch_id\\) FROM __bruin_tmp_.+\\);\n" +
				"DELETE FROM my\\.asset AS target WHERE batch_id in unnest\\(distinct_keys.+\\) AND \\(target\\.dt >= '2026-07-01'\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "delete+insert required partition filter must use the incremental key",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "updated_at",
					PartitionBy:    "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
				Columns: []pipeline.Column{
					{Name: "event_date", Type: "DATE"},
					{Name: "updated_at", Type: "TIMESTAMP"},
				},
			},
			query:   "SELECT event_date, updated_at FROM source_table",
			wantErr: true,
		},
		{
			name: "delete+insert comment out",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
			},
			query: "SELECT 1\n -- This is a comment",
			want: "^BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_tmp_.+ AS SELECT 1\n -- This is a comment;\n" +
				"DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp.+;\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "merge with no columns defined fails",
			task: &pipeline.Asset{
				Name:    "my.asset",
				Columns: []pipeline.Column{},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "merge with no primary key fails",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "dt"},
					{Name: "event_type"},
					{Name: "value"},
					{Name: "value2"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "merge with no columns to update",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "dt", PrimaryKey: true},
					{Name: "event_type", PrimaryKey: true},
					{Name: "value"},
					{Name: "value2"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query: "SELECT 1",
			want: "MERGE my\\.asset target\n" +
				"USING \\(SELECT 1\\) source\n" +
				"ON \\(\\(source\\.dt = target\\.dt OR \\(source\\.dt IS NULL and target\\.dt IS NULL\\)\\) AND \\(source\\.event_type = target\\.event_type OR \\(source\\.event_type IS NULL and target\\.event_type IS NULL\\)\\)\\)\n" +
				"\n" +
				"WHEN NOT MATCHED THEN INSERT\\(dt, event_type, value, value2\\) VALUES\\(dt, event_type, value, value2\\);",
		},
		{
			name: "merge with some columns to update",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "dt", PrimaryKey: true},
					{Name: "event_type", PrimaryKey: true},
					{Name: "value", UpdateOnMerge: true},
					{Name: "value2"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query: "SELECT 1;",
			want: "MERGE my\\.asset target\n" +
				"USING \\(SELECT 1\\) source\n" +
				"ON \\(\\(source\\.dt = target\\.dt OR \\(source\\.dt IS NULL and target\\.dt IS NULL\\)\\) AND \\(source\\.event_type = target\\.event_type OR \\(source\\.event_type IS NULL and target\\.event_type IS NULL\\)\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.value = source\\.value\n" +
				"WHEN NOT MATCHED THEN INSERT\\(dt, event_type, value, value2\\) VALUES\\(dt, event_type, value, value2\\);",
		},
		{
			name: "merge with incremental predicate",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date"},
					{Name: "value", UpdateOnMerge: true},
				},
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					PartitionBy:          "event_date",
					IncrementalPredicate: "target.event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)",
				},
			},
			query: "SELECT id, event_date, value FROM source_table",
			want: "MERGE my.asset target\n" +
				"USING (SELECT id, event_date, value FROM source_table) source\n" +
				"ON ((source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (target.event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)))\n" +
				"WHEN MATCHED THEN UPDATE SET target.value = source.value\n" +
				"WHEN NOT MATCHED THEN INSERT(id, event_date, value) VALUES(id, event_date, value);",
			exactMatch: true,
		},
		{
			name: "merge with a required partition filter skips the update when no columns merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date", Type: "DATE", PrimaryKey: true},
					{Name: "value"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query: "SELECT id, event_date, value FROM source_table",
			want: "DECLARE bruin_merge_partitions_abcefghi ARRAY<DATE>;\n" +
				"BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_source_abcefghi AS SELECT id, event_date, value FROM source_table;\n" +
				"SET bruin_merge_partitions_abcefghi = ARRAY(SELECT DISTINCT source.event_date FROM __bruin_merge_source_abcefghi source WHERE source.event_date IS NOT NULL);\n" +
				"ASSERT NOT EXISTS (SELECT 1 FROM __bruin_merge_source_abcefghi source WHERE source.event_date IS NULL) AS 'partition-scoped merge requires non-null partition values';\n" +
				"INSERT INTO my.asset(id, event_date, value)\n" +
				"SELECT source.id, source.event_date, source.value\n" +
				"FROM __bruin_merge_source_abcefghi source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1\n" +
				"  FROM my.asset target\n" +
				"  WHERE target.event_date IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (source.event_date = target.event_date OR (source.event_date IS NULL and target.event_date IS NULL))\n" +
				");\n" +
				"COMMIT TRANSACTION;",
			exactMatch: true,
		},
		{
			name: "merge with a required partition filter on a truncated timestamp partition",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "created_at", Type: "TIMESTAMP"},
					{Name: "value", UpdateOnMerge: true},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "TIMESTAMP_TRUNC(created_at, HOUR)",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
					PartitionKeyImmutable:  boolp(true),
				},
			},
			query: "SELECT id, created_at, value FROM source_table",
			want: "DECLARE bruin_merge_partitions_abcefghi ARRAY<TIMESTAMP>;\n" +
				"BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_source_abcefghi AS SELECT id, created_at, value FROM source_table;\n" +
				"SET bruin_merge_partitions_abcefghi = ARRAY(SELECT DISTINCT TIMESTAMP_TRUNC(source.created_at, HOUR) FROM __bruin_merge_source_abcefghi source WHERE TIMESTAMP_TRUNC(source.created_at, HOUR) IS NOT NULL);\n" +
				"ASSERT NOT EXISTS (SELECT 1 FROM __bruin_merge_source_abcefghi source WHERE TIMESTAMP_TRUNC(source.created_at, HOUR) IS NULL) AS 'partition-scoped merge requires non-null partition values';\n" +
				"CREATE TEMP TABLE __bruin_merge_new_abcefghi AS\n" +
				"SELECT source.* FROM __bruin_merge_source_abcefghi source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1\n" +
				"  FROM my.asset target\n" +
				"  WHERE TIMESTAMP_TRUNC(target.created_at, HOUR) IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL))\n" +
				");\n" +
				"MERGE my.asset target\n" +
				"USING __bruin_merge_source_abcefghi source\n" +
				"ON (TIMESTAMP_TRUNC(target.created_at, HOUR) IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)))\n" +
				"WHEN MATCHED THEN UPDATE SET target.value = source.value;\n" +
				"INSERT INTO my.asset(id, created_at, value)\n" +
				"SELECT source.id, source.created_at, source.value\n" +
				"FROM __bruin_merge_new_abcefghi source;\n" +
				"COMMIT TRANSACTION;",
			exactMatch: true,
		},
		{
			name: "merge with a required partition filter on a monthly date partition",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date", Type: "DATE", PrimaryKey: true},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "DATE_TRUNC(event_date, MONTH)",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query: "SELECT id, event_date FROM source_table",
			want: "DECLARE bruin_merge_partitions_abcefghi ARRAY<DATE>;\n" +
				"BEGIN TRANSACTION;\n" +
				"CREATE TEMP TABLE __bruin_merge_source_abcefghi AS SELECT id, event_date FROM source_table;\n" +
				"SET bruin_merge_partitions_abcefghi = ARRAY(SELECT DISTINCT DATE_TRUNC(source.event_date, MONTH) FROM __bruin_merge_source_abcefghi source WHERE DATE_TRUNC(source.event_date, MONTH) IS NOT NULL);\n" +
				"ASSERT NOT EXISTS (SELECT 1 FROM __bruin_merge_source_abcefghi source WHERE DATE_TRUNC(source.event_date, MONTH) IS NULL) AS 'partition-scoped merge requires non-null partition values';\n" +
				"INSERT INTO my.asset(id, event_date)\n" +
				"SELECT source.id, source.event_date\n" +
				"FROM __bruin_merge_source_abcefghi source\n" +
				"WHERE NOT EXISTS (\n" +
				"  SELECT 1\n" +
				"  FROM my.asset target\n" +
				"  WHERE DATE_TRUNC(target.event_date, MONTH) IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (source.event_date = target.event_date OR (source.event_date IS NULL and target.event_date IS NULL))\n" +
				");\n" +
				"COMMIT TRANSACTION;",
			exactMatch: true,
		},
		{
			name: "merge with a required partition filter rejects a non-temporal partition column",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "bucket", Type: "INT64", PrimaryKey: true},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "bucket",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query:   "SELECT id, bucket FROM source_table",
			wantErr: true,
		},
		{
			name: "merge with a required partition filter rejects updating the partition column on merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date", Type: "DATE", UpdateOnMerge: true},
					{Name: "value", UpdateOnMerge: true},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
					PartitionKeyImmutable:  boolp(true),
				},
			},
			query:   "SELECT id, event_date, value FROM source_table",
			wantErr: true,
		},
		{
			name: "merge with a required partition filter rejects merge_sql on the partition column",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date", Type: "DATE", MergeSQL: "GREATEST(target.event_date, source.event_date)"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
					PartitionKeyImmutable:  boolp(true),
				},
			},
			query:   "SELECT id, event_date FROM source_table",
			wantErr: true,
		},
		{
			name: "merge with a required partition filter rejects a partition key that may move",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_date", Type: "DATE"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyMerge,
					PartitionBy: "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query:   "SELECT id, event_date FROM source_table",
			wantErr: true,
		},
		{
			name: "merge with merge_sql custom expressions",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "pk", PrimaryKey: true},
					{Name: "col1", MergeSQL: "min(target.col1, source.col1)"},
					{Name: "col2", MergeSQL: "target.col1 - source.col1"},
					{Name: "col3", UpdateOnMerge: true},
					{Name: "col4"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query: "SELECT pk, col1, col2, col3, col4 from input_table",
			want: "MERGE my.asset target\n" +
				"USING (SELECT pk, col1, col2, col3, col4 from input_table) source\n" +
				"ON ((source.pk = target.pk OR (source.pk IS NULL and target.pk IS NULL)))\n" +
				"WHEN MATCHED THEN UPDATE SET target.col1 = min(target.col1, source.col1), target.col2 = target.col1 - source.col1, target.col3 = source.col3\n" +
				"WHEN NOT MATCHED THEN INSERT(pk, col1, col2, col3, col4) VALUES(pk, col1, col2, col3, col4);",
			exactMatch: true,
		},
		{
			name: "merge with only merge_sql no update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "value", MergeSQL: "GREATEST(target.value, source.value)"},
					{Name: "count", MergeSQL: "target.count + source.count"},
					{Name: "status"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query: "SELECT id, value, count, status FROM source",
			want: "MERGE my.asset target\n" +
				"USING (SELECT id, value, count, status FROM source) source\n" +
				"ON ((source.id = target.id OR (source.id IS NULL and target.id IS NULL)))\n" +
				"WHEN MATCHED THEN UPDATE SET target.value = GREATEST(target.value, source.value), target.count = target.count + source.count\n" +
				"WHEN NOT MATCHED THEN INSERT(id, value, count, status) VALUES(id, value, count, status);",
			exactMatch: true,
		},
		{
			name: "merge with both merge_sql and update_on_merge prioritizes merge_sql",
			task: &pipeline.Asset{
				Name: "my.asset",
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "col1", MergeSQL: "COALESCE(source.col1, target.col1)", UpdateOnMerge: true},
					{Name: "col2", UpdateOnMerge: true},
					{Name: "col3"},
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query: "SELECT id, col1, col2, col3 FROM source",
			want: "MERGE my.asset target\n" +
				"USING (SELECT id, col1, col2, col3 FROM source) source\n" +
				"ON ((source.id = target.id OR (source.id IS NULL and target.id IS NULL)))\n" +
				"WHEN MATCHED THEN UPDATE SET target.col1 = COALESCE(source.col1, target.col1), target.col2 = source.col2\n" +
				"WHEN NOT MATCHED THEN INSERT(id, col1, col2, col3) VALUES(id, col1, col2, col3);",
			exactMatch: true,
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
					PartitionBy:     "TIMESTAMP_TRUNC(ts, DAY)",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query: "SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}'",
			want: "^BEGIN TRANSACTION;\n" +
				"DELETE FROM my\\.asset WHERE ts BETWEEN '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"INSERT INTO my\\.asset SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"COMMIT TRANSACTION;$",
		},
		{
			name: "time_interval required partition filter must use the incremental key",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
					IncrementalKey:  "updated_at",
					PartitionBy:     "event_date",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
			},
			query:   "SELECT event_date, updated_at FROM source_table",
			wantErr: true,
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
				"COMMIT TRANSACTION;$",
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

			if tt.exactMatch {
				assert.Equal(t, tt.want, render)
			} else {
				assert.Regexp(t, tt.want, render)
			}
		})
	}
}

func TestMaterializer_RenderIceberg(t *testing.T) {
	t.Parallel()

	icebergOptions := `WITH CONNECTION DEFAULT OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri = "gs://bucket/my/asset")`
	icebergAsset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name:    "my.asset",
			Columns: []pipeline.Column{{Name: "id", Type: "INT64", PrimaryKey: true}},
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    strategy,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			BigQuery: pipeline.BigQueryConfig{StorageURI: "gs://bucket/my/asset"},
		}
	}

	tests := []struct {
		name        string
		task        *pipeline.Asset
		fullRefresh bool
		want        string
	}{
		{
			name: "create+replace",
			task: icebergAsset(pipeline.MaterializationStrategyCreateReplace),
			want: "CREATE OR REPLACE TABLE my.asset   " + icebergOptions + " AS\nSELECT 1",
		},
		{
			name: "create+replace with partition, cluster and table options",
			task: func() *pipeline.Asset {
				a := icebergAsset(pipeline.MaterializationStrategyCreateReplace)
				a.Materialization.PartitionBy = "DATE(ts)"
				a.Materialization.ClusterBy = []string{"id"}
				a.BigQuery.RequirePartitionFilter = boolp(true)
				return a
			}(),
			want: "CREATE OR REPLACE TABLE my.asset PARTITION BY DATE(ts) CLUSTER BY id WITH CONNECTION DEFAULT " +
				`OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri = "gs://bucket/my/asset", require_partition_filter = TRUE) AS` + "\nSELECT 1",
		},
		{
			name: "create+replace with a named cloud resource connection",
			task: func() *pipeline.Asset {
				a := icebergAsset(pipeline.MaterializationStrategyCreateReplace)
				a.BigQuery.CloudResourceConnection = "proj.eu.conn"
				return a
			}(),
			want: "CREATE OR REPLACE TABLE my.asset   WITH CONNECTION `proj.eu.conn` " +
				`OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri = "gs://bucket/my/asset") AS` + "\nSELECT 1",
		},
		{
			name:        "full refresh recreates the Iceberg table",
			task:        icebergAsset(pipeline.MaterializationStrategyMerge),
			fullRefresh: true,
			want:        "CREATE OR REPLACE TABLE my.asset   " + icebergOptions + " AS\nSELECT 1",
		},
		{
			name: "truncate+insert deletes instead of truncating",
			task: icebergAsset(pipeline.MaterializationStrategyTruncateInsert),
			want: "BEGIN TRANSACTION;\nDELETE FROM my.asset WHERE TRUE;\nINSERT INTO my.asset SELECT 1;\nCOMMIT TRANSACTION;",
		},
		{
			name: "truncate+insert on a partitioned table filters on the partition column",
			task: func() *pipeline.Asset {
				a := icebergAsset(pipeline.MaterializationStrategyTruncateInsert)
				a.Materialization.PartitionBy = "TIMESTAMP_TRUNC(ts, MONTH)"
				requireFilter := true
				a.BigQuery.RequirePartitionFilter = &requireFilter
				return a
			}(),
			want: "BEGIN TRANSACTION;\nDELETE FROM my.asset WHERE `ts` IS NULL OR `ts` IS NOT NULL;\nINSERT INTO my.asset SELECT 1;\nCOMMIT TRANSACTION;",
		},
		{
			name: "ddl",
			task: icebergAsset(pipeline.MaterializationStrategyDDL),
			want: "CREATE TABLE IF NOT EXISTS my.asset (\n  id INT64,\n  PRIMARY KEY (id) NOT ENFORCED\n)\n" + icebergOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			render, err := NewMaterializer(tt.fullRefresh).Render(tt.task, "SELECT 1")
			require.NoError(t, err)
			assert.Equal(t, tt.want, render)
		})
	}
}

func TestMergeRequiredPartitionFilterGeneratedSQL(t *testing.T) {
	t.Parallel()

	assetQuery := `SELECT
  id,
  event_date,
  payload
FROM staging.events
WHERE event_date >= DATE '2026-07-01';`

	asset := &pipeline.Asset{
		Name: "analytics.events",
		Columns: []pipeline.Column{
			{Name: "id", Type: "INT64", PrimaryKey: true},
			{Name: "event_date", Type: "DATE"},
			{Name: "payload", Type: "STRING", UpdateOnMerge: true},
		},
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyMerge,
			PartitionBy:          "event_date",
			IncrementalPredicate: "target.event_date >= DATE '2026-07-01'",
		},
		BigQuery: pipeline.BigQueryConfig{
			RequirePartitionFilter: boolp(true),
			PartitionKeyImmutable:  boolp(true),
		},
	}

	expectedFullSQL := `DECLARE bruin_merge_partitions_abcefghi ARRAY<DATE>;
BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_merge_source_abcefghi AS SELECT
  id,
  event_date,
  payload
FROM staging.events
WHERE event_date >= DATE '2026-07-01';
SET bruin_merge_partitions_abcefghi = ARRAY(SELECT DISTINCT source.event_date FROM __bruin_merge_source_abcefghi source WHERE source.event_date IS NOT NULL);
ASSERT NOT EXISTS (SELECT 1 FROM __bruin_merge_source_abcefghi source WHERE source.event_date IS NULL) AS 'partition-scoped merge requires non-null partition values';
CREATE TEMP TABLE __bruin_merge_new_abcefghi AS
SELECT source.* FROM __bruin_merge_source_abcefghi source
WHERE NOT EXISTS (
  SELECT 1
  FROM analytics.events target
  WHERE target.event_date IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (target.event_date >= DATE '2026-07-01')
);
MERGE analytics.events target
USING __bruin_merge_source_abcefghi source
ON (target.event_date IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (target.event_date >= DATE '2026-07-01'))
WHEN MATCHED THEN UPDATE SET target.payload = source.payload;
INSERT INTO analytics.events(id, event_date, payload)
SELECT source.id, source.event_date, source.payload
FROM __bruin_merge_new_abcefghi source;
COMMIT TRANSACTION;`

	generatedFullSQL, err := NewMaterializer(false).Render(asset, assetQuery)
	require.NoError(t, err)
	t.Logf("asset query:\n%s\n\ngenerated full SQL:\n%s", assetQuery, generatedFullSQL)
	assert.Equal(t, expectedFullSQL, generatedFullSQL)
}

func TestMergeRequiredPartitionFilterExpressionGeneratedSQL(t *testing.T) {
	t.Parallel()

	assetQuery := `SELECT
  id,
  created_at,
  payload
FROM staging.raw_events
WHERE DATE(created_at) = DATE '2026-07-27';`

	asset := &pipeline.Asset{
		Name: "analytics.events_by_day",
		Columns: []pipeline.Column{
			{Name: "id", Type: "INT64", PrimaryKey: true},
			{Name: "created_at", Type: "TIMESTAMP", PrimaryKey: true},
			{Name: "payload", Type: "STRING", UpdateOnMerge: true},
		},
		Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			Strategy:    pipeline.MaterializationStrategyMerge,
			PartitionBy: "DATE(created_at)",
		},
		BigQuery: pipeline.BigQueryConfig{
			RequirePartitionFilter: boolp(true),
		},
	}

	expectedFullSQL := `DECLARE bruin_merge_partitions_abcefghi ARRAY<DATE>;
BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_merge_source_abcefghi AS SELECT
  id,
  created_at,
  payload
FROM staging.raw_events
WHERE DATE(created_at) = DATE '2026-07-27';
SET bruin_merge_partitions_abcefghi = ARRAY(SELECT DISTINCT DATE(source.created_at) FROM __bruin_merge_source_abcefghi source WHERE DATE(source.created_at) IS NOT NULL);
ASSERT NOT EXISTS (SELECT 1 FROM __bruin_merge_source_abcefghi source WHERE DATE(source.created_at) IS NULL) AS 'partition-scoped merge requires non-null partition values';
CREATE TEMP TABLE __bruin_merge_new_abcefghi AS
SELECT source.* FROM __bruin_merge_source_abcefghi source
WHERE NOT EXISTS (
  SELECT 1
  FROM analytics.events_by_day target
  WHERE DATE(target.created_at) IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (source.created_at = target.created_at OR (source.created_at IS NULL and target.created_at IS NULL))
);
MERGE analytics.events_by_day target
USING __bruin_merge_source_abcefghi source
ON (DATE(target.created_at) IN UNNEST(bruin_merge_partitions_abcefghi) AND (source.id = target.id OR (source.id IS NULL and target.id IS NULL)) AND (source.created_at = target.created_at OR (source.created_at IS NULL and target.created_at IS NULL)))
WHEN MATCHED THEN UPDATE SET target.payload = source.payload;
INSERT INTO analytics.events_by_day(id, created_at, payload)
SELECT source.id, source.created_at, source.payload
FROM __bruin_merge_new_abcefghi source;
COMMIT TRANSACTION;`

	generatedFullSQL, err := NewMaterializer(false).Render(asset, assetQuery)
	require.NoError(t, err)
	t.Logf("asset query:\n%s\n\ngenerated full SQL:\n%s", assetQuery, generatedFullSQL)
	assert.Equal(t, expectedFullSQL, generatedFullSQL)
}

func TestMergeRequiredPartitionFilterRejectsUnsupportedPartitionExpression(t *testing.T) {
	t.Parallel()

	_, err := mergeMaterializer(
		&pipeline.Asset{
			Name: "dataset.events",
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyMerge,
				PartitionBy: "RANGE_BUCKET(id, GENERATE_ARRAY(0, 100, 10))",
			},
			BigQuery: pipeline.BigQueryConfig{
				RequirePartitionFilter: boolp(true),
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "INT64", PrimaryKey: true},
			},
		},
		"SELECT id FROM source",
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "partition-scoped BigQuery merge does not support")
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
					{Name: "name", Type: "STRING", Description: "The name of the person"},
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table (\n  id INT64,\n  name STRING OPTIONS(description=\"The name of the person\")\n)",
		},
		{
			name: "table with partitioning",
			asset: &pipeline.Asset{
				Name: "my_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "timestamp", Type: "TIMESTAMP", Description: "Event timestamp"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "timestamp",
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_partitioned_table (\n  id INT64,\n  timestamp TIMESTAMP OPTIONS(description=\"Event timestamp\")\n)\nPARTITION BY timestamp",
		},
		{
			name: "table with clustering",
			asset: &pipeline.Asset{
				Name: "my_clustered_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "category", Type: "STRING", Description: "Category of the item"},
				},
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					ClusterBy: []string{"category"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_clustered_table (\n  id INT64,\n  category STRING OPTIONS(description=\"Category of the item\")\n)\nCLUSTER BY category",
		},
		{
			name: "table with partitioning and clustering",
			asset: &pipeline.Asset{
				Name: "my_partitioned_clustered_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "timestamp", Type: "TIMESTAMP", Description: "Event timestamp"},
					{Name: "category", Type: "STRING", Description: "Category of the item"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "timestamp",
					ClusterBy:   []string{"category"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_partitioned_clustered_table (\n  id INT64,\n  timestamp TIMESTAMP OPTIONS(description=\"Event timestamp\"),\n  category STRING OPTIONS(description=\"Category of the item\")\n)\nPARTITION BY timestamp\nCLUSTER BY category",
		},
		{
			name: "table with BigQuery partition options",
			asset: &pipeline.Asset{
				Name: "my_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
					{Name: "dt", Type: "DATE"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "dt",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter:  boolp(true),
					PartitionExpirationDays: floatp(30),
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_partitioned_table (\n  id INT64,\n  dt DATE\n)\nPARTITION BY dt\nOPTIONS (require_partition_filter = TRUE, partition_expiration_days = 30)",
		},
		{
			name: "partition expiration requires a partitioned table",
			asset: &pipeline.Asset{
				Name: "my_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(30),
				},
			},
			wantErr: true,
		},
		{
			name: "negative partition expiration is rejected",
			asset: &pipeline.Asset{
				Name: "my_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "dt", Type: "DATE"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "dt",
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(-30),
				},
			},
			wantErr: true,
		},
		{
			name: "partition expiration is unsupported for integer-range partitions",
			asset: &pipeline.Asset{
				Name: "my_integer_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "RANGE_BUCKET(id, GENERATE_ARRAY(0, 100, 10))",
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(30),
				},
			},
			wantErr: true,
		},
		{
			name: "zero partition expiration omits the time-partitioned table option",
			asset: &pipeline.Asset{
				Name: "my_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "dt", Type: "DATE"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "dt",
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(0),
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_partitioned_table (\n  dt DATE\n)\nPARTITION BY dt",
		},
		{
			name: "zero partition expiration disables an inherited value for integer-range partitions",
			asset: &pipeline.Asset{
				Name: "my_integer_partitioned_table",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64"},
				},
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					PartitionBy: "RANGE_BUCKET(id, GENERATE_ARRAY(0, 100, 10))",
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(0),
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_integer_partitioned_table (\n  id INT64\n)\nPARTITION BY RANGE_BUCKET(id, GENERATE_ARRAY(0, 100, 10))",
		},
		{
			name: "table with primary key",
			asset: &pipeline.Asset{
				Name: "my_table_with_pk",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "name", Type: "STRING", Description: "The name of the person"},
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table_with_pk (\n  id INT64,\n  name STRING OPTIONS(description=\"The name of the person\"),\n  PRIMARY KEY (id) NOT ENFORCED\n)",
		},
		{
			name: "table with multiple primary keys",
			asset: &pipeline.Asset{
				Name: "my_table_with_multiple_pks",
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT64", PrimaryKey: true},
					{Name: "category", Type: "STRING", PrimaryKey: true},
					{Name: "name", Type: "STRING", Description: "The name of the person"},
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			want: "CREATE TABLE IF NOT EXISTS my_table_with_multiple_pks (\n  id INT64,\n  category STRING,\n  name STRING OPTIONS(description=\"The name of the person\"),\n  PRIMARY KEY (id, category) NOT ENFORCED\n)",
		},
		{
			name: "table with type detail, default, collation and foreign key",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "amount", Type: "NUMERIC", Precision: intp(10), Scale: intp(2), Default: "0"},
					{Name: "name", Type: "STRING", Collation: "und:ci"},
					{Name: "customer_id", Type: "INT64", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			want: "CREATE TABLE IF NOT EXISTS orders (\n  amount NUMERIC(10, 2) DEFAULT 0,\n  name STRING COLLATE \"und:ci\",\n  customer_id INT64,\n  FOREIGN KEY (customer_id) REFERENCES customers(id) NOT ENFORCED\n)",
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

func TestPartitionExpressionReferencesColumn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		expression string
		column     string
		want       bool
	}{
		{name: "direct column", expression: "event_date", column: "event_date", want: true},
		{name: "wrapped timestamp column", expression: "TIMESTAMP_TRUNC(updated_at, DAY)", column: "updated_at", want: true},
		{name: "nested expression", expression: "DATE(DATETIME_TRUNC(updated_at, DAY))", column: "updated_at", want: true},
		{name: "backticked flexible column", expression: "DATE(`event-date`)", column: "event-date", want: true},
		{name: "different column", expression: "DATE(updated_at)", column: "event_date", want: false},
		{name: "function name is not a column", expression: "DATE(updated_at)", column: "date", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, partitionExpressionReferencesColumn(tt.expression, tt.column))
		})
	}
}

func TestBuildSCD2Query(t *testing.T) {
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
					{Name: "id"},
					{Name: "event_name"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, event_name, ts from source_table",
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
					{Name: "id", PrimaryKey: true},
					{Name: "_is_current"},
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
					{Name: "id", PrimaryKey: true},
					{Name: "_valid_from"},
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
					{Name: "id", PrimaryKey: true},
					{Name: "_valid_until"},
					{Name: "ts", Type: "TIMESTAMP"},
				},
			},
			query:       "SELECT id, _valid_until from source_table",
			wantErr:     true,
			fullRefresh: false,
		},
		{
			name: "scd2_table_exists_with_incremental_key", // dim_input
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
					{Name: "ts", Type: "Date"},
				},
			},
			query: "SELECT id, event_name, ts from source_table",
			want: "MERGE INTO `my.asset` AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, event_name, ts from source_table\n" +
				"  )\n" +
				"  SELECT s1.*, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM s1\n" +
				"  JOIN   `my.asset` AS t1 USING (id)\n" +
				"  WHERE  t1._valid_from < CAST (s1.ts AS TIMESTAMP) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target._is_current AND source._is_current\n" +
				"\n" +
				"WHEN MATCHED AND (\n" +
				"  target._valid_from < CAST (source.ts AS TIMESTAMP)\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CAST (source.ts AS TIMESTAMP),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN\n" +
				"  UPDATE SET \n" +
				"    target._valid_until = CURRENT_TIMESTAMP(),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY TARGET THEN\n" +
				"  INSERT (id, event_name, ts, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.event_name, source.ts, CAST(source.ts AS TIMESTAMP), TIMESTAMP('9999-12-31'), TRUE);",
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
					{Name: "id", PrimaryKey: true},
					{Name: "event_type", PrimaryKey: true},
					{Name: "col1"},
					{Name: "col2"},
					{Name: "ts", Type: "DATE"},
				},
			},
			query: "SELECT id, event_type, col1, col2, ts from source_table",
			want: "MERGE INTO `my.asset` AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, event_type, col1, col2, ts from source_table\n" +
				"  )\n" +
				"  SELECT s1.*, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM s1\n" +
				"  JOIN   `my.asset` AS t1 USING (id, event_type)\n" +
				"  WHERE  t1._valid_from < CAST (s1.ts AS TIMESTAMP) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target.event_type = source.event_type AND target._is_current AND source._is_current\n" +
				"\n" +
				"WHEN MATCHED AND (\n" +
				"  target._valid_from < CAST (source.ts AS TIMESTAMP)\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CAST (source.ts AS TIMESTAMP),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN\n" +
				"  UPDATE SET \n" +
				"    target._valid_until = CURRENT_TIMESTAMP(),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY TARGET THEN\n" +
				"  INSERT (id, event_type, col1, col2, ts, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.event_type, source.col1, source.col2, source.ts, CAST(source.ts AS TIMESTAMP), TIMESTAMP('9999-12-31'), TRUE);",
		},
		{
			name: "scd2_full_refresh_with_incremental_key", // dim_input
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
					{Name: "ts", Type: "DATE"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts from source_table",
			want: "CREATE OR REPLACE TABLE `my.asset`\n" +
				"PARTITION BY DATE(_valid_from)\n" +
				"CLUSTER BY _is_current, id AS\n" +
				"SELECT\n" +
				"  CAST (ts AS TIMESTAMP) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TIMESTAMP('9999-12-31') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, event_name, ts from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_by_time_full_refresh_with_custom_partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
					PartitionBy:    "DATE(created_at)",
					ClusterBy:      []string{"id", "event_type"},
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "event_name"},
					{Name: "ts", Type: "DATE"},
					{Name: "created_at", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, event_name, ts, created_at from source_table",
			want: "CREATE OR REPLACE TABLE `my.asset`\n" +
				"PARTITION BY DATE(created_at)\n" +
				"CLUSTER BY id, event_type AS\n" +
				"SELECT\n" +
				"  CAST (ts AS TIMESTAMP) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TIMESTAMP('9999-12-31') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, event_name, ts, created_at from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2 full refresh with BigQuery partition options",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				BigQuery: pipeline.BigQueryConfig{
					PartitionExpirationDays: floatp(14),
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "ts", Type: "DATE"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, ts from source_table",
			want: "CREATE OR REPLACE TABLE `my.asset`\n" +
				"PARTITION BY DATE(_valid_from)\n" +
				"CLUSTER BY _is_current, id\n" +
				"OPTIONS (partition_expiration_days = 14) AS\n" +
				"SELECT\n" +
				"  CAST (ts AS TIMESTAMP) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TIMESTAMP('9999-12-31') AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, ts from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2 rejects required partition filters",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "ts",
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter: boolp(true),
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "ts", Type: "DATE"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, ts from source_table",
			wantErr:     true,
		},
		{
			name: "scd2_by_column_full_refresh_with_custom_partitioning",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategySCD2ByColumn,
					PartitionBy: "DATE(created_at)",
					ClusterBy:   []string{"id", "status"},
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "name"},
					{Name: "status"},
					{Name: "created_at", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, status, created_at from source_table",
			want: "CREATE OR REPLACE TABLE `my.asset`\n" +
				"PARTITION BY DATE(created_at)\n" +
				"CLUSTER BY id, status AS\n" +
				"SELECT\n" +
				"  CURRENT_TIMESTAMP() AS _valid_from,\n" +
				"  src.*,\n" +
				"  TIMESTAMP('9999-12-31') AS _valid_until,\n" +
				"  TRUE                    AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, status, created_at from source_table\n" +
				") AS src;",
		},
		{
			name: "scd2_by_column_full_refresh_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "name"},
					{Name: "updated_at", Type: "TIMESTAMP"},
				},
			},
			fullRefresh: true,
			query:       "SELECT id, name, updated_at from source_table",
			want: "CREATE OR REPLACE TABLE `my.asset`\n" +
				"PARTITION BY DATE(_valid_from)\n" +
				"CLUSTER BY _is_current, id AS\n" +
				"SELECT\n" +
				"  CAST (updated_at AS TIMESTAMP) AS _valid_from,\n" +
				"  src.*,\n" +
				"  TIMESTAMP('9999-12-31') AS _valid_until,\n" +
				"  TRUE                    AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, updated_at from source_table\n" +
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
				assert.Equal(t, strings.TrimSpace(tt.want), render)
			}
		})
	}
}

func TestBuildSCD2ByColumnQuery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		asset   *pipeline.Asset
		query   string
		want    string
		wantErr bool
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
			name: "scd2_no_incremental_key",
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
			want: "MERGE INTO `my.asset` AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, col1, col2, col3, col4 from source_table\n" +
				"  )\n" +
				"  SELECT *, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM   s1\n" +
				"  JOIN   `my.asset` AS t1 USING (id)\n" +
				"  WHERE  (t1.col1 != s1.col1 OR t1.col2 != s1.col2 OR t1.col3 != s1.col3 OR t1.col4 != s1.col4) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target._is_current AND source._is_current\n" +
				"\n" +
				"WHEN MATCHED AND (\n" +
				"    target.col1 != source.col1 OR target.col2 != source.col2 OR target.col3 != source.col3 OR target.col4 != source.col4\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CURRENT_TIMESTAMP(),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN\n" +
				"  UPDATE SET \n" +
				"    target._valid_until = CURRENT_TIMESTAMP(),\n" +
				"    target._is_current  = FALSE\n" +
				"\n\n" +
				"WHEN NOT MATCHED BY TARGET THEN\n" +
				"  INSERT (id, col1, col2, col3, col4, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.col1, source.col2, source.col3, source.col4, CURRENT_TIMESTAMP(), TIMESTAMP('9999-12-31'), TRUE);",
		},
		{
			name: "scd2_with_incremental_key",
			asset: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "name"},
					{Name: "updated_at", Type: "TIMESTAMP"},
				},
			},
			query: "SELECT id, name, updated_at from source_table",
			want: "MERGE INTO `my.asset` AS target\n" +
				"USING (\n" +
				"  WITH s1 AS (\n" +
				"    SELECT id, name, updated_at from source_table\n" +
				"  )\n" +
				"  SELECT *, TRUE AS _is_current\n" +
				"  FROM   s1\n" +
				"  UNION ALL\n" +
				"  SELECT s1.*, FALSE AS _is_current\n" +
				"  FROM   s1\n" +
				"  JOIN   `my.asset` AS t1 USING (id)\n" +
				"  WHERE  (t1.name != s1.name OR t1.updated_at != s1.updated_at) AND t1._is_current\n" +
				") AS source\n" +
				"ON  target.id = source.id AND target._is_current AND source._is_current\n" +
				"\n" +
				"WHEN MATCHED AND (\n" +
				"    target.name != source.name OR target.updated_at != source.updated_at\n" +
				") THEN\n" +
				"  UPDATE SET\n" +
				"    target._valid_until = CAST(source.updated_at AS TIMESTAMP),\n" +
				"    target._is_current  = FALSE\n" +
				"\n" +
				"WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN\n" +
				"  UPDATE SET \n" +
				"    target._valid_until = CURRENT_TIMESTAMP(),\n" +
				"    target._is_current  = FALSE\n" +
				"\n\n" +
				"WHEN NOT MATCHED BY TARGET THEN\n" +
				"  INSERT (id, name, updated_at, _valid_from, _valid_until, _is_current)\n" +
				"  VALUES (source.id, source.name, source.updated_at, CAST(source.updated_at AS TIMESTAMP), TIMESTAMP('9999-12-31'), TRUE);",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := buildSCD2ByColumnQuery(tt.asset, tt.query)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, strings.TrimSpace(tt.want), got)
			}
		})
	}
}

func intp(i int) *int { return &i }

func boolp(value bool) *bool { return &value }

func floatp(value float64) *float64 { return &value }

func TestMergeWritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		Columns: []pipeline.Column{
			{Name: "id", PrimaryKey: true},
			{Name: "name", UpdateOnMerge: true},
		},
	}
	got, err := mergeMaterializer(asset.WithInsertColumns([]string{"id", "name", "signup_date"}), "SELECT id, name, signup_date FROM raw.src")
	require.NoError(t, err)
	assert.Contains(t, got, "WHEN MATCHED THEN UPDATE SET target.name = source.name\n", "only update_on_merge columns are updated, as before")
	assert.Contains(t, got, "WHEN NOT MATCHED THEN INSERT(`id`, `name`, `signup_date`) VALUES(`id`, `name`, `signup_date`)")

	before, err := mergeMaterializer(asset, "SELECT id, name, signup_date FROM raw.src")
	require.NoError(t, err)
	assert.Contains(t, before, "WHEN NOT MATCHED THEN INSERT(id, name) VALUES(id, name)", "without the check's names: the declared columns")
}

func TestSCD2WritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	for _, strategy := range []pipeline.MaterializationStrategy{pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime} {
		t.Run(string(strategy), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name:            "ds.t",
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "ts", SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
				Columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "name"}, {Name: "ts", Type: "timestamp"}},
			}
			build := buildSCD2ByColumnQuery
			if strategy == pipeline.MaterializationStrategySCD2ByTime {
				build = buildSCD2QueryByTime
			}
			got, err := build(asset.WithInsertColumns([]string{"id", "name", "ts", "signup_date"}), "SELECT id, name, ts, signup_date FROM raw.src")
			require.NoError(t, err)
			assert.Contains(t, got, "INSERT (`id`, `name`, `ts`, `signup_date`, _valid_from, _valid_until, _is_current)")
			assert.Contains(t, got, "VALUES (source.`id`, source.`name`, source.`ts`, source.`signup_date`, ")
			assert.NotContains(t, got, "signup_date != ", "a new column isn't a change until it's declared")

			before, err := build(asset, "SELECT id, name, ts, signup_date FROM raw.src")
			require.NoError(t, err)
			assert.Contains(t, before, "INSERT (id, name, ts, _valid_from, _valid_until, _is_current)", "without the check's names: the declared columns")

			// a query over another SCD2 table returns its history columns too; SCD2 writes its own, once
			history, err := build(asset.WithInsertColumns([]string{"id", "name", "ts", "_valid_from", "_VALID_UNTIL", "_is_current"}), "SELECT * FROM raw.scd")
			require.NoError(t, err)
			assert.Contains(t, history, "INSERT (`id`, `name`, `ts`, _valid_from, _valid_until, _is_current)")
		})
	}
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	d := &Client{}
	got, err := d.AddColumnsSQL(&pipeline.Asset{Name: "ds.target"}, []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "event.name", Type: "STRING"}, {Name: "select", Type: "STRUCT<`lat` FLOAT64>"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS `signup_date` DATE, ADD COLUMN IF NOT EXISTS `event.name` STRING, " +
		"ADD COLUMN IF NOT EXISTS `select` STRUCT<`lat` FLOAT64>"}, got, "one ALTER for all, each name quoted as the insert quotes it")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	d := &Client{}
	got, err := d.DropNotNullSQL(&pipeline.Asset{Name: "ds.target"}, []sqlparser.Column{{Name: "name", Type: "STRING"}, {Name: "event.name", Type: "STRING"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.target ALTER COLUMN `name` DROP NOT NULL, ALTER COLUMN `event.name` DROP NOT NULL"}, got,
		"one ALTER for all, apart from ADD COLUMN, which BigQuery doesn't mix with it")
}

func TestWidenColumnsSQL(t *testing.T) {
	t.Parallel()
	var _ byname.ColumnWidener = (*Client)(nil)
	d := &Client{}
	asset := &pipeline.Asset{Name: "ds.target"}
	got, err := d.WidenColumnsSQL(asset, []byname.TypeChange{
		{Column: "amount", From: "INT64", To: "NUMERIC"},
		{Column: "event.name", From: "STRING(10)", To: "STRING"},
		{Column: "price", From: "NUMERIC(10, 2)", To: "NUMERIC(12, 4)"},
		{Column: "ratio", From: "NUMERIC", To: "FLOAT64", Lossy: true},
		{Column: "big", From: "INT64", To: "BIGNUMERIC"},
		{Column: "tags", From: "ARRAY<STRING(5)>", To: "ARRAY<STRING>"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.target ALTER COLUMN `amount` SET DATA TYPE NUMERIC, ALTER COLUMN `event.name` SET DATA TYPE STRING, " +
		"ALTER COLUMN `price` SET DATA TYPE NUMERIC(12, 4), ALTER COLUMN `ratio` SET DATA TYPE FLOAT64, ALTER COLUMN `big` SET DATA TYPE BIGNUMERIC, ALTER COLUMN `tags` SET DATA TYPE ARRAY<STRING>"}, got,
		"one ALTER for all, each name quoted as the insert quotes it")

	for _, ch := range []byname.TypeChange{
		{Column: "signup", From: "DATE", To: "DATETIME"},
		{Column: "id", From: "INT64", To: "STRING", Lossy: true},
		{Column: "at", From: "DATETIME", To: "TIMESTAMP", Lossy: true},
		{Column: "ids", From: "ARRAY<INT64>", To: "ARRAY<NUMERIC>"},
		{Column: "ids", From: "ARRAY<INT64>", To: "JSON", Lossy: true},
	} {
		_, err := d.WidenColumnsSQL(asset, []byname.TypeChange{ch})
		require.ErrorContains(t, err, "BigQuery can't change the column "+ch.Column+" from "+ch.From+" to "+ch.To, "ALTER COLUMN SET DATA TYPE can't")
	}
}
