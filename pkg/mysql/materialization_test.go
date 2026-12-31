package mysql

import (
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializer_Render(t *testing.T) {
	t.Parallel()

	falsePtr := func() *bool {
		v := false
		return &v
	}()

	tests := []struct {
		name         string
		asset        *pipeline.Asset
		query        string
		fullRefresh  bool
		wantErr      bool
		expectedErr  string
		wantExact    string
		wantTemplate string
		wantRegex    *regexp.Regexp
	}{
		{
			name: "returns raw query when materialization disabled",
			asset: &pipeline.Asset{
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeNone},
			},
			query:     "SELECT 1",
			wantExact: "SELECT 1",
		},
		{
			name: "renders view",
			asset: &pipeline.Asset{
				Name:            "analytics.daily_orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			},
			query:     "SELECT 1",
			wantExact: "CREATE OR REPLACE VIEW analytics.daily_orders AS\nSELECT 1",
		},
		{
			name: "table defaults to create replace",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			},
			query: "SELECT * FROM source",
			wantExact: "DROP TABLE IF EXISTS analytics.orders;\n" +
				"CREATE TABLE analytics.orders AS\n" +
				"SELECT * FROM source;",
		},
		{
			name: "full refresh overrides strategy",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query:       "SELECT * FROM source",
			fullRefresh: true,
			wantExact: "DROP TABLE IF EXISTS analytics.orders;\n" +
				"CREATE TABLE analytics.orders AS\n" +
				"SELECT * FROM source;",
		},
		{
			name: "append emits insert",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query:     "SELECT * FROM staging",
			wantExact: "INSERT INTO analytics.orders SELECT * FROM staging",
		},
		{
			name: "incremental requires key",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:       "SELECT id FROM source",
			wantErr:     true,
			expectedErr: "requires the `incremental_key` field to be set",
		},
		{
			name: "incremental builds transaction",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "id",
				},
			},
			query: "SELECT id, value FROM source",
			wantRegex: regexp.MustCompile(
				`(?s)^START TRANSACTION;
DROP TEMPORARY TABLE IF EXISTS __bruin_tmp_[^;\n]+;
CREATE TEMPORARY TABLE __bruin_tmp_[^;\n]+ AS SELECT id, value FROM source;
DELETE FROM analytics\.orders WHERE id IN \(SELECT DISTINCT id FROM __bruin_tmp_[^;\n]+\);
INSERT INTO analytics\.orders SELECT \* FROM __bruin_tmp_[^;\n]+;
DROP TEMPORARY TABLE IF EXISTS __bruin_tmp_[^;\n]+;
COMMIT;$`,
			),
		},
		{
			name: "delete+insert adds the incremental predicate to the delete",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "id",
					IncrementalPredicate: "target.dt >= '2026-07-01'",
				},
			},
			query: "SELECT id, value FROM source",
			wantRegex: regexp.MustCompile(
				`(?s)^START TRANSACTION;
DROP TEMPORARY TABLE IF EXISTS __bruin_tmp_[^;\n]+;
CREATE TEMPORARY TABLE __bruin_tmp_[^;\n]+ AS SELECT id, value FROM source;
DELETE target FROM analytics\.orders AS target WHERE id IN \(SELECT DISTINCT id FROM __bruin_tmp_[^;\n]+\) AND \(target\.dt >= '2026-07-01'\);
INSERT INTO analytics\.orders SELECT \* FROM __bruin_tmp_[^;\n]+;
DROP TEMPORARY TABLE IF EXISTS __bruin_tmp_[^;\n]+;
COMMIT;$`,
			),
		},
		{
			name: "merge upserts with default updates",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "value", UpdateOnMerge: true},
				},
			},
			query: "SELECT id, value FROM source",
			wantRegex: regexp.MustCompile(
				`(?s)^START TRANSACTION;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
CREATE TEMPORARY TABLE __bruin_merge_tmp_[^;\n]+ AS
SELECT id, value FROM source;
UPDATE __bruin_merge_tmp_[^;\n]+ AS source JOIN analytics\.orders AS target ON target\.id <=> source\.id SET source\.value = source\.value;
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id <=> source\.id;
INSERT INTO analytics\.orders \(id, value\)
SELECT source\.id, source\.value
FROM __bruin_merge_tmp_[^;\n]+ AS source;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
COMMIT;$`,
			),
		},
		{
			name: "merge with custom expression",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "value", MergeSQL: "GREATEST(target.value, source.value)"},
				},
			},
			query: "SELECT id, value FROM source",
			wantRegex: regexp.MustCompile(
				`(?s)^START TRANSACTION;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
CREATE TEMPORARY TABLE __bruin_merge_tmp_[^;\n]+ AS
SELECT id, value FROM source;
UPDATE __bruin_merge_tmp_[^;\n]+ AS source JOIN analytics\.orders AS target ON target\.id <=> source\.id SET source\.value = GREATEST\(target\.value, source\.value\);
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id <=> source\.id;
INSERT INTO analytics\.orders \(id, value\)
SELECT source\.id, source\.value
FROM __bruin_merge_tmp_[^;\n]+ AS source;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
COMMIT;$`,
			),
		},
		{
			name: "merge inserts without updates",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "value"},
				},
			},
			query: "SELECT id, value FROM source",
			wantRegex: regexp.MustCompile(
				`(?s)^START TRANSACTION;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
CREATE TEMPORARY TABLE __bruin_merge_tmp_[^;\n]+ AS
SELECT id, value FROM source;
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id <=> source\.id;
INSERT INTO analytics\.orders \(id, value\)
SELECT source\.id, source\.value
FROM __bruin_merge_tmp_[^;\n]+ AS source;
DROP TEMPORARY TABLE IF EXISTS __bruin_merge_tmp_[^;\n]+;
COMMIT;$`,
			),
		},
		{
			name: "merge requires columns",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query:       "SELECT id FROM source",
			wantErr:     true,
			expectedErr: "requires the `columns` field to be set",
		},
		{
			name: "merge requires primary key",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id"},
				},
			},
			query:       "SELECT id FROM source",
			wantErr:     true,
			expectedErr: "requires the `primary_key` field to be set",
		},
		{
			name: "time interval",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					IncrementalKey:  "event_time",
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
				},
			},
			query: "SELECT * FROM staging",
			wantExact: "START TRANSACTION;\n" +
				"DELETE FROM analytics.orders WHERE event_time BETWEEN '{{ start_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}' AND '{{ end_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}';\n" +
				"INSERT INTO analytics.orders SELECT * FROM staging;\n" +
				"COMMIT;",
		},
		{
			name: "ddl builds create table",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: falsePtr}},
					{Name: "description", Type: "VARCHAR(255)", Description: "product info"},
				},
			},
			wantExact: "CREATE TABLE IF NOT EXISTS analytics.orders (\n" +
				"id INT NOT NULL,\n" +
				"description VARCHAR(255) COMMENT 'product info',\n" +
				"PRIMARY KEY (id)\n" +
				");",
		},
		{
			name: "scd2 by time requires incremental key",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByTime,
				},
			},
			query:       "SELECT 1",
			wantErr:     true,
			expectedErr: "incremental_key is required for SCD2_by_time strategy",
		},
		{
			name: "scd2 by time unsupported",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByTime,
				},
			},
			query:       "SELECT 1",
			wantErr:     true,
			expectedErr: "incremental_key is required for SCD2_by_time strategy",
		},
		{
			name: "scd2 by time incremental",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "event_time",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "event_time", Type: "TIMESTAMP"},
					{Name: "country", Type: "VARCHAR(16)"},
				},
			},
			query: "SELECT id, event_time, country FROM source",
			wantTemplate: "START TRANSACTION;\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"CREATE TEMPORARY TABLE %[1]s AS SELECT id, event_time, country FROM source;\n" +
				"UPDATE analytics.history AS target JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = CAST(source.event_time AS DATETIME), target._is_current = FALSE WHERE target._is_current = TRUE AND target._valid_from < CAST(source.event_time AS DATETIME);\n" +
				"UPDATE analytics.history AS target LEFT JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = CURRENT_TIMESTAMP, target._is_current = FALSE WHERE target._is_current = TRUE AND source.id IS NULL;\n" +
				"INSERT INTO analytics.history (id, event_time, country, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.event_time, source.country, CAST(source.event_time AS DATETIME), CAST('9999-12-31 23:59:59' AS DATETIME), TRUE\n" +
				"FROM %[1]s AS source\n" +
				"LEFT JOIN analytics.history AS current ON current.id = source.id AND current._is_current = TRUE\n" +
				"WHERE current.id IS NULL OR current._valid_from < CAST(source.event_time AS DATETIME);\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"COMMIT;",
		},
		{
			name: "scd2 by time full refresh",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByTime,
					IncrementalKey: "event_time",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "event_time", Type: "DATETIME"},
					{Name: "country", Type: "VARCHAR(16)"},
				},
			},
			query:       "SELECT id, event_time, country FROM source",
			fullRefresh: true,
			wantExact: "DROP TABLE IF EXISTS analytics.history;\n" +
				"CREATE TABLE analytics.history AS\n" +
				"SELECT\n" +
				"  src.id,\n" +
				"  src.event_time,\n" +
				"  src.country,\n" +
				"  CAST(src.event_time AS DATETIME) AS _valid_from,\n" +
				"  CAST('9999-12-31 23:59:59' AS DATETIME) AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, event_time, country FROM source\n" +
				") AS src;",
		},
		{
			name: "scd2 by column requires primary key",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "name", Type: "VARCHAR(50)"},
				},
			},
			query:       "SELECT name FROM source",
			wantErr:     true,
			expectedErr: "requires the `primary_key` field to be set",
		},
		{
			name: "scd2 by column requires non-primary-key columns",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
				},
			},
			query:       "SELECT id FROM source",
			wantErr:     true,
			expectedErr: "requires at least one non-primary-key column",
		},
		{
			name: "scd2 by column incremental",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR(50)"},
					{Name: "country", Type: "VARCHAR(16)"},
				},
			},
			query: "SELECT id, name, country FROM source",
			wantTemplate: "START TRANSACTION;\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"CREATE TEMPORARY TABLE %[1]s AS SELECT id, name, country FROM source;\n" +
				"SET @current_scd2_ts = CURRENT_TIMESTAMP;\n" +
				"UPDATE analytics.history AS target LEFT JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = @current_scd2_ts, target._is_current = FALSE WHERE target._is_current = TRUE AND source.id IS NULL;\n" +
				"UPDATE analytics.history AS target JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = @current_scd2_ts, target._is_current = FALSE WHERE target._is_current = TRUE AND (NOT (target.name <=> source.name) OR NOT (target.country <=> source.country));\n" +
				"INSERT INTO analytics.history (id, name, country, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.name, source.country, @current_scd2_ts, CAST('9999-12-31 23:59:59' AS DATETIME), TRUE\n" +
				"FROM %[1]s AS source\n" +
				"LEFT JOIN analytics.history AS current ON current.id = source.id AND current._is_current = TRUE\n" +
				"WHERE current.id IS NULL OR (NOT (current.name <=> source.name) OR NOT (current.country <=> source.country));\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"COMMIT;",
		},
		{
			name: "scd2 by column full refresh",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR(50)"},
					{Name: "country", Type: "VARCHAR(16)"},
				},
			},
			query:       "SELECT id, name, country FROM source",
			fullRefresh: true,
			wantExact: "DROP TABLE IF EXISTS analytics.history;\n" +
				"CREATE TABLE analytics.history AS\n" +
				"SELECT\n" +
				"  src.id,\n" +
				"  src.name,\n" +
				"  src.country,\n" +
				"  CURRENT_TIMESTAMP AS _valid_from,\n" +
				"  CAST('9999-12-31 23:59:59' AS DATETIME) AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, country FROM source\n" +
				") AS src;",
		},
		{
			name: "scd2 by column incremental with incremental_key",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR(50)"},
					{Name: "updated_at", Type: "DATETIME"},
				},
			},
			query: "SELECT id, name, updated_at FROM source",
			wantTemplate: "START TRANSACTION;\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"CREATE TEMPORARY TABLE %[1]s AS SELECT id, name, updated_at FROM source;\n" +
				"SET @current_scd2_ts = CURRENT_TIMESTAMP;\n" +
				"UPDATE analytics.history AS target LEFT JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = @current_scd2_ts, target._is_current = FALSE WHERE target._is_current = TRUE AND source.id IS NULL;\n" +
				"UPDATE analytics.history AS target JOIN %[1]s AS source ON target.id = source.id SET target._valid_until = CAST(source.updated_at AS DATETIME), target._is_current = FALSE WHERE target._is_current = TRUE AND (NOT (target.name <=> source.name) OR NOT (target.updated_at <=> source.updated_at));\n" +
				"INSERT INTO analytics.history (id, name, updated_at, _valid_from, _valid_until, _is_current)\n" +
				"SELECT source.id, source.name, source.updated_at, CAST(source.updated_at AS DATETIME), CAST('9999-12-31 23:59:59' AS DATETIME), TRUE\n" +
				"FROM %[1]s AS source\n" +
				"LEFT JOIN analytics.history AS current ON current.id = source.id AND current._is_current = TRUE\n" +
				"WHERE current.id IS NULL OR (NOT (current.name <=> source.name) OR NOT (current.updated_at <=> source.updated_at));\n" +
				"DROP TEMPORARY TABLE IF EXISTS %[1]s;\n" +
				"COMMIT;",
		},
		{
			name: "scd2 by column full refresh with incremental_key",
			asset: &pipeline.Asset{
				Name: "analytics.history",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategySCD2ByColumn,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR(50)"},
					{Name: "updated_at", Type: "DATETIME"},
				},
			},
			query:       "SELECT id, name, updated_at FROM source",
			fullRefresh: true,
			wantExact: "DROP TABLE IF EXISTS analytics.history;\n" +
				"CREATE TABLE analytics.history AS\n" +
				"SELECT\n" +
				"  src.id,\n" +
				"  src.name,\n" +
				"  src.updated_at,\n" +
				"  CAST(src.updated_at AS DATETIME) AS _valid_from,\n" +
				"  CAST('9999-12-31 23:59:59' AS DATETIME) AS _valid_until,\n" +
				"  TRUE AS _is_current\n" +
				"FROM (\n" +
				"SELECT id, name, updated_at FROM source\n" +
				") AS src;",
		},
		{
			name: "unsupported view strategy",
			asset: &pipeline.Asset{
				Name: "analytics.daily_orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeView,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			query:       "SELECT 1",
			wantErr:     true,
			expectedErr: "materialization strategy merge is not supported",
		},
		{
			name: "truncate insert builds transaction",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyTruncateInsert,
					IncrementalKey: "ignored",
				},
			},
			query: "SELECT * FROM staging",
			wantExact: "START TRANSACTION;\n" +
				"TRUNCATE TABLE analytics.orders;\n" +
				"INSERT INTO analytics.orders SELECT * FROM staging;\n" +
				"COMMIT;",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mat := NewMaterializer(tt.fullRefresh)
			got, err := mat.Render(tt.asset, tt.query)

			if tt.wantErr {
				require.Error(t, err)
				if tt.expectedErr != "" {
					assert.Contains(t, err.Error(), tt.expectedErr)
				}
				return
			}

			require.NoError(t, err)
			switch {
			case tt.wantRegex != nil:
				assert.Regexp(t, tt.wantRegex, got)
			case tt.wantTemplate != "":
				re := regexp.MustCompile(`__bruin_[a-z0-9_]+_tmp_[a-z0-9]+`)
				tempName := re.FindString(got)
				if tempName == "" {
					t.Log("materialized SQL:\n" + got)
				}
				require.NotEmpty(t, tempName)
				expected := fmt.Sprintf(tt.wantTemplate, tempName)
				assert.Equal(t, expected, got)
			default:
				assert.Equal(t, tt.wantExact, got)
			}
		})
	}
}

func TestTimeIntervalRendersMySQLDatetimeBounds(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Materialization: pipeline.Materialization{
			Type:            pipeline.MaterializationTypeTable,
			Strategy:        pipeline.MaterializationStrategyTimeInterval,
			IncrementalKey:  "event_time",
			TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
		},
	}

	materialized, err := NewMaterializer(false).Render(asset, "SELECT * FROM staging")
	require.NoError(t, err)

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 1, 23, 59, 59, 999999999, time.UTC)
	rendered, err := jinja.NewRendererWithStartEndDates(&start, &end, &start, "p", "run", nil).Render(materialized)
	require.NoError(t, err)

	// MySQL rejects ISO 8601 literals with a "T" separator and a "Z" suffix in
	// strict mode: ERROR 1292 (22007): Incorrect datetime value.
	assert.Contains(t, rendered, "DELETE FROM analytics.orders WHERE event_time BETWEEN '2024-01-01 00:00:00.000000' AND '2024-01-01 23:59:59.999999';")
}

func TestMergeAndSCD2WriteTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeMySQLQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "ts", SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
			Columns: []pipeline.Column{
				{Name: "id", PrimaryKey: true},
				{Name: "name", UpdateOnMerge: true},
				{Name: "ts", Type: "TIMESTAMP"},
			},
		}
	}
	query := "SELECT id, name, ts, signup_date FROM raw.src"
	names := []string{"id", "name", "ts", "signup_date", "_valid_from"}

	merge, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge).WithInsertColumns(names[:4]), query)
	require.NoError(t, err)
	assert.Contains(t, merge, "INSERT INTO ds.t (`id`, `name`, `ts`, `signup_date`)\nSELECT source.`id`, source.`name`, source.`ts`, source.`signup_date`")
	before, err := buildMergeQuery(asset(pipeline.MaterializationStrategyMerge), query)
	require.NoError(t, err)
	assert.Contains(t, before, "INSERT INTO ds.t (id, name, ts)\n", "without the check's names: the declared columns")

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
			// the query's _valid_from is left out: SCD2 writes its own, once
			got, err := build(asset(strategy).WithInsertColumns(names), query)
			require.NoError(t, err)
			assert.Contains(t, got, "(`id`, `name`, `ts`, `signup_date`, _valid_from, _valid_until, _is_current)")
			assert.NotContains(t, got, "signup_date <=>", "a new column isn't a change until it's declared")
			before, err := build(asset(strategy), query)
			require.NoError(t, err)
			assert.Contains(t, before, "(id, name, ts, _valid_from, _valid_until, _is_current)", "without the check's names: the declared columns")
		})
	}
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	got, err := (&Client{}).AddColumnsSQL(&pipeline.Asset{Name: "ds.t"}, []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "Note", Type: "TEXT"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.t ADD COLUMN `signup_date` DATE NULL, ADD COLUMN `Note` LONGTEXT NULL"}, got, "one ALTER for all, nullable; TEXT holds 64 KB")

	bare, err := (&Client{}).AddColumnsSQL(&pipeline.Asset{Name: "ds.t"}, []sqlparser.Column{
		{Name: "b", Type: "VARBINARY"}, {Name: "c", Type: "CHAR"}, {Name: "bin", Type: "binary"}, {Name: "v", Type: "VARCHAR(5)"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.t ADD COLUMN `b` LONGBLOB NULL, ADD COLUMN `c` LONGTEXT NULL, ADD COLUMN `bin` LONGBLOB NULL, ADD COLUMN `v` VARCHAR(5) NULL"}, bare,
		"a string or binary without a length takes any length; one with a length keeps it")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	got, err := (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.t"}, []sqlparser.Column{
		{Name: "name", Definition: "varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NULL COMMENT 'not NOT NULL'"},
		{Name: "hidden", Definition: "int NULL INVISIBLE"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE se.t MODIFY COLUMN `name` varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NULL COMMENT 'not NOT NULL', MODIFY COLUMN `hidden` int NULL INVISIBLE"}, got,
		"one ALTER for all, each column restated with NULL")

	_, err = (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.t"}, []sqlparser.Column{{Name: "geo"}})
	require.ErrorContains(t, err, "can't make the column geo nullable: MySQL's MODIFY COLUMN restates the whole column, and Bruin can't restate this one")
}

func TestColumnFields(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		f    columnFields
		want sqlparser.Column
	}{
		{
			name: "string with charset, collation and a comment with quotes and a backslash",
			f: columnFields{
				name: "name", dataType: "varchar", columnType: "varchar(20)", charset: "latin1", collation: "latin1_bin",
				comment: `it's \ NOT NULL`, backslashEscapes: true,
			},
			want: sqlparser.Column{
				Name: "name", Type: "varchar(20)", Required: true,
				Definition: `varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NULL COMMENT 'it''s \\ NOT NULL'`,
			},
		},
		{
			name: "NO_BACKSLASH_ESCAPES keeps the backslash as it is",
			f:    columnFields{name: "c", dataType: "int", columnType: "int", comment: `a\b`},
			want: sqlparser.Column{Name: "c", Type: "int", Required: true, Definition: `int NULL COMMENT 'a\b'`},
		},
		{
			name: "enum with letters whose upper case has another length",
			f:    columnFields{name: "u", dataType: "enum", columnType: "enum('ı','ß')", charset: "utf8mb4", collation: "utf8mb4_0900_ai_ci", comment: "ı"},
			want: sqlparser.Column{
				Name: "u", Type: "enum('ı','ß')", Required: true,
				Definition: "enum('ı','ß') CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NULL COMMENT 'ı'",
			},
		},
		{
			name: "on update and invisible",
			f:    columnFields{name: "upd", dataType: "timestamp", columnType: "timestamp(3)", extra: "on update CURRENT_TIMESTAMP(3) INVISIBLE"},
			want: sqlparser.Column{Name: "upd", Type: "timestamp(3)", Required: true, Definition: "timestamp(3) NULL ON UPDATE CURRENT_TIMESTAMP(3) INVISIBLE", Hidden: true},
		},
		{
			name: "primary key column",
			f:    columnFields{name: "id", dataType: "int", columnType: "int unsigned", primaryKey: true},
			want: sqlparser.Column{Name: "id", Type: "int unsigned", Required: true, PrimaryKey: true, Definition: "int unsigned NULL"},
		},
		{
			name: "spatial type: SRID isn't listed, so no definition",
			f:    columnFields{name: "geo", dataType: "point", columnType: "point"},
			want: sqlparser.Column{Name: "geo", Type: "point", Required: true},
		},
		{
			name: "unknown EXTRA: no definition",
			f:    columnFields{name: "x", dataType: "int", columnType: "int", extra: "SOMETHING NEW"},
			want: sqlparser.Column{Name: "x", Type: "int", Required: true},
		},
		{name: "default", f: columnFields{name: "d", dataType: "varchar", columnType: "varchar(5)", hasDefault: true}, want: sqlparser.Column{Name: "d", Type: "varchar(5)"}},
		{name: "auto-increment", f: columnFields{name: "a", dataType: "int", columnType: "int", extra: "auto_increment"}, want: sqlparser.Column{Name: "a", Type: "int"}},
		{name: "generated", f: columnFields{name: "g", dataType: "int", columnType: "int", extra: "VIRTUAL GENERATED"}, want: sqlparser.Column{Name: "g", Type: "int"}},
		{name: "nullable", f: columnFields{name: "n", dataType: "text", columnType: "text", nullable: true}, want: sqlparser.Column{Name: "n", Type: "text"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.f.column())
		})
	}
}

func TestAddColumnChecks(t *testing.T) {
	t.Parallel()
	cols := func() []sqlparser.Column {
		return []sqlparser.Column{
			{Name: "j", Required: true, Definition: "longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL"},
			{Name: "n", Required: true, Definition: "int NULL"},
			{Name: "geo", Required: true},
			{Name: "id"},
		}
	}
	q := fmt.Sprintf(columnChecksQuery, "?")

	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery(q).WithArgs("se", "t").WillReturnRows(sqlmock.NewRows([]string{"CONSTRAINT_NAME", "CHECK_CLAUSE"}).
		AddRow("J", "json_valid(`j`)").AddRow("other", "`other` > 0"))
	got := cols()
	addColumnChecks(t.Context(), db, q, []any{"se", "t"}, got)
	assert.Equal(t, "longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL CHECK (json_valid(`j`))", got[0].Definition)
	assert.Equal(t, "int NULL", got[1].Definition, "no check")
	assert.Empty(t, got[2].Definition, "still nothing to restate")
	require.NoError(t, mock.ExpectationsWereMet())

	failing, fmock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer failing.Close()
	fmock.ExpectQuery(q).WithArgs("se", "t").WillReturnError(errors.New("unknown column LEVEL"))
	got = cols()
	addColumnChecks(t.Context(), failing, q, []any{"se", "t"}, got)
	assert.Empty(t, got[0].Definition, "checks unknown: making it nullable fails instead of dropping a check")
	assert.Empty(t, got[1].Definition)
	require.NoError(t, fmock.ExpectationsWereMet())

	unused, umock, err := sqlmock.New()
	require.NoError(t, err)
	defer unused.Close()
	addColumnChecks(t.Context(), unused, q, nil, []sqlparser.Column{{Name: "id"}, {Name: "geo", Required: true}})
	require.NoError(t, umock.ExpectationsWereMet(), "nothing to relax: no query")
}
