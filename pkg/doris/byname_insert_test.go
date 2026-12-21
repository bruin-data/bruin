package doris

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
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeDorisQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		}
	}
	const source = "SELECT 'b' AS City, 2 AS id"
	names := []string{"City", "id"}
	const wrapped = "(`City`, `id`) SELECT `City`, `id` FROM (\n" + source + "\n) AS q"
	tests := []struct {
		name     string
		strategy pipeline.MaterializationStrategy
		want     []string
	}{
		{"append", pipeline.MaterializationStrategyAppend, []string{"INSERT INTO `ds`.`t` " + wrapped + ";"}},
		{"time_interval", pipeline.MaterializationStrategyTimeInterval, []string{"DELETE FROM `ds`.`t`", "INSERT INTO `ds`.`t` " + wrapped + ";"}},
		{"delete+insert: the replacement takes the kept rows, new rows by name", pipeline.MaterializationStrategyDeleteInsert, []string{
			"SELECT `target`.*\nFROM `ds`.`t` AS `target`\nWHERE NOT EXISTS",
			"(`City`, `id`) SELECT `City`, `id` FROM (\nSELECT * FROM `ds`.`__bruin_tmp_",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := NewMaterializer(false)
			positional, err := m.Render(asset(tt.strategy), source)
			require.NoError(t, err)
			assert.NotContains(t, positional, "AS q", "no names: positional")

			got, err := m.Render(asset(tt.strategy).WithInsertColumns(names), source)
			require.NoError(t, err)
			for _, w := range tt.want {
				assert.Contains(t, got, w)
			}
			assert.NotContains(t, got, "UNION ALL", "by name, the new rows are not a positional UNION")
		})
	}
}

// truncate+insert swaps in a table built from the query: it doesn't insert into the existing one, so it doesn't switch.
func TestTruncateInsertDoesNotSwitch(t *testing.T) {
	t.Parallel()
	on := true
	a := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeDorisQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTruncateInsert},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
	}
	got, err := NewMaterializer(false).Render(a.WithInsertColumns([]string{"City", "id"}), "SELECT 1 AS id")
	require.NoError(t, err)
	assert.NotContains(t, got, "AS q")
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
