package starrocks

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(strategy pipeline.MaterializationStrategy, typed bool) *pipeline.Asset {
		a := &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
			},
		}
		if typed {
			a.Columns = []pipeline.Column{{Name: "id", Type: "BIGINT"}, {Name: "City", Type: "VARCHAR(10)"}}
			a.StarRocks.Keys = []string{"id"}
		}
		return a
	}
	const source = "SELECT 'b' AS City, 2 AS id"
	names := []string{"City", "id"}
	const wrapped = "(`City`, `id`) SELECT `City`, `id` FROM (\n" + source + "\n) AS q"
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		typed    bool
		want     []string
	}{
		{"append", pipeline.MaterializationStrategyAppend, false, []string{"INSERT INTO `ds`.`t` " + wrapped + ";"}},
		{"append, typed table: the query's names, not the declared list", pipeline.MaterializationStrategyAppend, true, []string{"INSERT INTO `ds`.`t` " + wrapped + ";"}},
		{"truncate+insert", pipeline.MaterializationStrategyTruncateInsert, false, []string{"INSERT OVERWRITE `ds`.`t` " + wrapped + ";"}},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, false, []string{"DELETE FROM `ds`.`t`", "INSERT INTO `ds`.`t` " + wrapped + ";"}},
		{"merge: the query's names, not the declared list", pipeline.MaterializationStrategyMerge, true, []string{"INSERT INTO `ds`.`t` (`City`, `id`)\nSELECT `City`, `id` FROM (\n" + source + "\n) AS q;"}},
		{"delete+insert: kept rows copied, new rows by name", pipeline.MaterializationStrategyDeleteInsert, false, []string{
			"SELECT `target`.*\nFROM `ds`.`t` AS `target`\nLEFT ANTI JOIN",
			"(`City`, `id`) SELECT `City`, `id` FROM (\nSELECT * FROM `ds`.`__bruin_tmp_",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(false)
			positional, err := m.Render(asset(tt.strategy, tt.typed), source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy, tt.typed).WithInsertColumns(names), source)
			require.NoError(t, err)
			for _, w := range tt.want {
				assert.Contains(t, got, w)
			}
			assert.NotContains(t, got, "UNION ALL", "by name, the new rows are not a positional UNION")
		})
	}
}

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const exists = "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER('daily-events') AND LOWER(table_schema) = LOWER('analytics')"
	tests := []struct {
		name    string
		count   int64
		columns []string
		want    []string
		wantErr string
	}{
		{name: "in table order, read by the quoted name", count: 1, columns: []string{"id", "City"}, want: []string{"id", "City"}},
		{name: "missing table: the read fails, RelationExists says missing (first run)", count: 0, want: []string{}},
		{name: "existing table whose columns can't be read: an error", count: 1, columns: []string{}, wantErr: "exists but its columns could not be read"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			read := mock.ExpectQuery("SELECT * FROM `analytics`.`daily-events` WHERE 1 = 0")
			if tt.count > 0 {
				read.WillReturnRows(sqlmock.NewRows(tt.columns))
			} else {
				read.WillReturnError(errors.New("Unknown table 'daily-events'"))
			}
			if len(tt.columns) == 0 { // only a failed or empty read asks RelationExists
				mock.ExpectQuery(catalogQuery).WillReturnRows(sqlmock.NewRows([]string{"catalog"}).AddRow(defaultCatalog))
				mock.ExpectQuery(exists).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tt.count))
			}
			got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock")}).TableColumnNames(context.Background(), "analytics.daily-events")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
