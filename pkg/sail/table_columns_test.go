package sail

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		table   string
		expect  func(sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name:  "existing table: its columns in table order, no rows read",
			table: "ds.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM `ds`.`events` LIMIT 0").WillReturnRows(sqlmock.NewRows([]string{"id", "City"}))
			},
			want: []string{"id", "City"},
		},
		{
			name:  "missing table: the read fails, RelationExists says missing (first run)",
			table: "ds.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM `ds`.`events` LIMIT 0").WillReturnError(errors.New("table not found: ds.events"))
				m.ExpectQuery("SHOW TABLES IN `ds`").WillReturnRows(sqlmock.NewRows(showTablesColumns))
			},
			want: []string{},
		},
		{
			name:  "existence check fails: an error, not a first run",
			table: "ds.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SHOW TABLES IN `ds`").WillReturnError(errors.New("connection reset"))
				m.ExpectQuery("SHOW NAMESPACES").WillReturnError(errors.New("still down"))
			},
			wantErr: "connection reset",
		},
		{
			name:  "existing table whose columns can't be read: an error",
			table: "ds.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM `ds`.`events` LIMIT 0").WillReturnError(errors.New("permission denied"))
				m.ExpectQuery("SHOW TABLES IN `ds`").WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("ds", "events", false))
			},
			wantErr: "failed to read the columns of table 'ds.events'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			tt.expect(mock)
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
