package trino

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const lookup = `SELECT count(*) FROM "lake".information_schema.tables WHERE table_schema IN (?, ?) AND table_name IN (?, ?)`
	tests := []struct {
		name    string
		table   string
		exists  int64
		columns []string
		want    []string
		wantErr string
	}{
		{name: "existing table, in table order", table: "analytics.events", exists: 1, columns: []string{"id", "city"}, want: []string{"id", "city"}},
		{name: "missing table: no names (first run), no SELECT", table: "analytics.events", exists: 0, want: []string{}},
		{name: "existing table without columns: an error, not a first run", table: "analytics.events", exists: 1, columns: []string{}, wantErr: "exists but its columns could not be read"},
		{name: "a quoted name: main's RelationExists error", table: `analytics."events"`, wantErr: "quoted names are not supported"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			if tt.wantErr != "quoted names are not supported" {
				mock.ExpectQuery(lookup).WithArgs("analytics", "analytics", "events", "events").
					WillReturnRows(sqlmock.NewRows([]string{"_col0"}).AddRow(tt.exists))
				if tt.exists > 0 {
					mock.ExpectQuery(`SELECT * FROM "analytics"."events" LIMIT 0`).WillReturnRows(sqlmock.NewRows(tt.columns))
				}
			}
			got, err := (&Client{connection: db, config: Config{Catalog: "lake"}}).TableColumnNames(t.Context(), tt.table)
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
