package mysql

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const exists = "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER(?) AND LOWER(table_schema) = LOWER(?)"
	count := func(n int) *sqlmock.Rows { return sqlmock.NewRows([]string{"count"}).AddRow(n) }
	tests := []struct {
		name    string
		config  MySQLConfig
		table   string
		expect  func(mock sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name:  "existing table: its columns in table order, case kept",
			table: "analytics.events",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT * FROM analytics.events WHERE 1 = 0").WillReturnRows(sqlmock.NewRows([]string{"id", "City"}))
			},
			want: []string{"id", "City"},
		},
		{
			name:  "missing table: the read fails, RelationExists says missing (first run)",
			table: "analytics.events",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT * FROM analytics.events WHERE 1 = 0").WillReturnError(errors.New("Error 1146 (42S02): Table 'analytics.events' doesn't exist"))
				mock.ExpectQuery(exists).WithArgs("events", "analytics").WillReturnRows(count(0))
			},
			want: []string{},
		},
		{
			name:  "existing table whose columns can't be read: an error, not a first run",
			table: "analytics.events",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT * FROM analytics.events WHERE 1 = 0").WillReturnError(errors.New("SELECT command denied"))
				mock.ExpectQuery(exists).WithArgs("events", "analytics").WillReturnRows(count(1))
			},
			wantErr: "failed to read the columns of table 'analytics.events': SELECT command denied",
		},
		{
			name:   "Vitess reports every table as existing: a missing one is an error, not a first run",
			config: otherMySQLConfig{},
			table:  "analytics.events",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT * FROM analytics.events WHERE 1 = 0").WillReturnError(errors.New("Table 'analytics.events' doesn't exist"))
			},
			wantErr: "doesn't exist",
		},
		{name: "a quoted name: an error, not a first run", table: "`analytics`.`events`", expect: func(sqlmock.Sqlmock) {}, wantErr: "only unquoted names"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			config := tt.config
			if config == nil {
				config = Config{}
			}
			tt.expect(mock)
			got, err := (&Client{conn: sqlx.NewDb(db, "sqlmock"), config: config}).TableColumnNames(context.Background(), tt.table)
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
