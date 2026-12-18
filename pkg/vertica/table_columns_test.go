package vertica

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	const exists = `SELECT COUNT(*) FROM (
SELECT table_schema, table_name FROM v_catalog.tables
UNION ALL
SELECT table_schema, table_name FROM v_catalog.views
UNION ALL
SELECT table_schema, table_name FROM v_catalog.system_tables
) relations
WHERE LOWER(table_name) = LOWER(?) AND LOWER(table_schema) = LOWER(?)`
	tests := []struct {
		name    string
		count   int64
		columns []string
		want    []string
		wantErr string
		read    bool
	}{
		{name: "existing table, in table order, case kept", count: 1, columns: []string{"id", "MyCity"}, want: []string{"id", "MyCity"}, read: true},
		{name: "missing table: the read fails, RelationExists says missing (first run)", count: 0, want: []string{}},
		{name: "existing table whose columns can't be read: an error, not a first run", count: 1, wantErr: "exists but its columns could not be read", read: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			read := mock.ExpectQuery("SELECT * FROM analytics.events WHERE 1 = 0")
			if tt.read {
				read.WillReturnRows(sqlmock.NewRows(tt.columns))
			} else {
				read.WillReturnError(errors.New("Relation \"analytics.events\" does not exist"))
			}
			if len(tt.columns) == 0 { // only a failed or empty read asks RelationExists
				mock.ExpectQuery(exists).WithArgs([]driver.Value{"events", "analytics"}...).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tt.count))
			}
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{}}
			got, err := db.TableColumnNames(context.Background(), "analytics.events")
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

func TestDB_TableColumnNamesRejectsQuotedNames(t *testing.T) {
	t.Parallel()
	mockDB, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer mockDB.Close()
	db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{}}
	_, err = db.TableColumnNames(context.Background(), `analytics."events"`)
	require.ErrorContains(t, err, "only unquoted names")
	require.NoError(t, mock.ExpectationsWereMet())
}
