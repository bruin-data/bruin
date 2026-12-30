package mysql

import (
	"fmt"
	"regexp"
	"testing"
	"time"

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
UPDATE __bruin_merge_tmp_[^;\n]+ AS source JOIN analytics\.orders AS target ON target\.id = source\.id SET source\.value = source\.value;
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id = source\.id;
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
UPDATE __bruin_merge_tmp_[^;\n]+ AS source JOIN analytics\.orders AS target ON target\.id = source\.id SET source\.value = GREATEST\(target\.value, source\.value\);
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id = source\.id;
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
DELETE target FROM analytics\.orders AS target JOIN __bruin_merge_tmp_[^;\n]+ AS source ON target\.id = source\.id;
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
		{Name: "name", Definition: "varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL COMMENT 'not NOT NULL'"},
		{Name: "n", Definition: "int NOT NULL"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE se.t MODIFY COLUMN `name` varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NULL COMMENT 'not NOT NULL', MODIFY COLUMN `n` int NULL"}, got,
		"one ALTER for all, each column restated as SHOW CREATE TABLE writes it, made nullable")

	_, err = (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.t"}, []sqlparser.Column{{Name: "name"}})
	require.ErrorContains(t, err, "MySQL needs the column name's definition")
}

func TestCreateTableColumns(t *testing.T) {
	t.Parallel()
	create := "CREATE TABLE `t` (\n" +
		"  `id` int NOT NULL AUTO_INCREMENT,\n" +
		"  `k2` int unsigned NOT NULL,\n" +
		"  `name` varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL COMMENT 'it''s \\\\ NOT NULL',\n" +
		"  `kind` enum('a NOT NULL','b') NOT NULL,\n" +
		"  `upd` timestamp NOT NULL ON UPDATE CURRENT_TIMESTAMP,\n" +
		"  `created` varchar(5) NOT NULL DEFAULT 'x',\n" +
		"  `note` text,\n" +
		"  `gen` int GENERATED ALWAYS AS ((`k2` + 1)) VIRTUAL NOT NULL,\n" +
		"  `geo` point NOT NULL /*!80003 SRID 4326 */,\n" +
		"  `hidden` int NOT NULL /*!80023 INVISIBLE */,\n" +
		"  `a`` b` int NOT NULL,\n" +
		"  `c` int NOT NULL COMMENT 'requires /*!80003 SRID 4326 */',\n" +
		"  PRIMARY KEY (`id`,`k2`),\n" +
		"  KEY `ix` (`name`)\n" +
		") ENGINE=InnoDB"
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "int", Definition: "int NOT NULL AUTO_INCREMENT", PrimaryKey: true},
		{Name: "k2", Type: "int unsigned", Definition: "int unsigned NOT NULL", Required: true, PrimaryKey: true},
		{Name: "name", Type: "varchar(20)", Definition: `varchar(20) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL COMMENT 'it''s \\ NOT NULL'`, Required: true},
		{Name: "kind", Type: "enum('a NOT NULL','b')", Definition: "enum('a NOT NULL','b') NOT NULL", Required: true},
		{Name: "upd", Type: "timestamp", Definition: "timestamp NOT NULL ON UPDATE CURRENT_TIMESTAMP", Required: true},
		{Name: "created", Type: "varchar(5)", Definition: "varchar(5) NOT NULL DEFAULT 'x'"},
		{Name: "note", Type: "text", Definition: "text"},
		{Name: "gen", Type: "int", Definition: "int GENERATED ALWAYS AS ((`k2` + 1)) VIRTUAL NOT NULL"},
		{Name: "geo", Type: "point", Definition: "point NOT NULL SRID 4326", Required: true},
		{Name: "hidden", Type: "int", Definition: "int NOT NULL INVISIBLE", Required: true},
		{Name: "a` b", Type: "int", Definition: "int NOT NULL", Required: true},
		{Name: "c", Type: "int", Definition: "int NOT NULL COMMENT 'requires /*!80003 SRID 4326 */'", Required: true},
	}, createTableColumns(create), "table order; required is NOT NULL outside quotes, without a default, auto-increment or generation")

	ansi := "CREATE TABLE \"t\" (\n  \"id\" int NOT NULL,\n  \"say \"\"hi\"\"\" text NOT NULL,\n  PRIMARY KEY (\"id\")\n)"
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "int", Definition: "int NOT NULL", Required: true, PrimaryKey: true},
		{Name: `say "hi"`, Type: "text", Definition: "text NOT NULL", Required: true},
	}, createTableColumns(ansi), "ANSI_QUOTES")

	assert.Equal(t, []string{"a", "b,c", "d)e", "f"}, keyColumns("`a`,`b,c`(10),`d)e`,f) USING BTREE"), "names with commas and parens, prefix lengths")

	unicode := "CREATE TABLE `t` (\n  `u` enum('ı','ß') not null COMMENT 'ı',\n  `v` varchar(3) NOT NULL DEFAULT 'ı'\n)"
	assert.Equal(t, []sqlparser.Column{
		{Name: "u", Type: "enum('ı','ß')", Definition: "enum('ı','ß') not null COMMENT 'ı'", Required: true},
		{Name: "v", Type: "varchar(3)", Definition: "varchar(3) NOT NULL DEFAULT 'ı'"},
	}, createTableColumns(unicode), "letters whose upper case has another length, lower-case keywords")
	assert.Equal(t, "enum('ı','ß') NULL COMMENT 'ı'", nullableDefinition("enum('ı','ß') not null COMMENT 'ı'"))

	bare := "CREATE TABLE t (\n  id int NOT NULL,\n  name text NOT NULL,\n  PRIMARY KEY (id),\n  KEY ix (name)\n)"
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "int", Definition: "int NOT NULL", Required: true, PrimaryKey: true},
		{Name: "name", Type: "text", Definition: "text NOT NULL", Required: true},
	}, createTableColumns(bare), "sql_quote_show_create=0")
}

func TestDropNotNullSQLRefusesWhatTheDevRenameCantRead(t *testing.T) {
	t.Parallel()
	_, err := (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.t"}, []sqlparser.Column{{Name: "geo", Definition: "point NOT NULL SRID 4326"}})
	require.ErrorContains(t, err, "the dev environment can't find the table in the ALTER that makes geo nullable (point NULL SRID 4326)")

	got, err := (&Client{}).DropNotNullSQL(&pipeline.Asset{Name: "se.t"}, []sqlparser.Column{{Name: "hidden", Definition: "int NOT NULL INVISIBLE"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE se.t MODIFY COLUMN `hidden` int NULL INVISIBLE"}, got)
}
