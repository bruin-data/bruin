package dremio

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const probe = `SELECT 1 FROM "analytics"."events" LIMIT 0`
	const list = `SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER('analytics') AND LOWER(table_name) = LOWER('events') LIMIT 1`
	tests := []struct {
		name    string
		table   string
		missing bool
		columns []string
		want    []string
		wantErr string
	}{
		{name: "existing table, in table order", table: "analytics.events", columns: []string{"id", "City"}, want: []string{"id", "City"}},
		{name: "missing table: the read fails, RelationExists says missing (first run)", table: "analytics.events", missing: true, want: []string{}},
		{name: "existing table without columns: an error, not a first run", table: "analytics.events", columns: []string{}, wantErr: "exists but its columns could not be read"},
		{name: "a one-part name: main's RelationExists error", table: "events", wantErr: "folder.table"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			if tt.table == "analytics.events" {
				notFound := errors.New("VALIDATION ERROR: Object 'events' not found within 'analytics'")
				read := mock.ExpectQuery(`SELECT * FROM "analytics"."events" LIMIT 0`)
				switch {
				case tt.missing:
					read.WillReturnError(notFound)
					mock.ExpectQuery(probe).WillReturnError(notFound)
					mock.ExpectQuery(list).WillReturnRows(sqlmock.NewRows([]string{"1"}))
				case len(tt.columns) == 0:
					read.WillReturnRows(sqlmock.NewRows(tt.columns))
					mock.ExpectQuery(probe).WillReturnRows(sqlmock.NewRows([]string{"1"}))
				default:
					read.WillReturnRows(sqlmock.NewRows(tt.columns))
				}
			}
			got, err := (&Client{connection: db}).TableColumnNames(t.Context(), tt.table)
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
