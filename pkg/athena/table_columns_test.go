package athena

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	exists := func(schema, table string) string {
		return "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema IN (" + schema + ") AND table_name IN (" + table + ")"
	}
	columns := func(schema, table string) string {
		return "FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = '" + table + "'"
	}
	count := func(n int64) *sqlmock.Rows { return sqlmock.NewRows([]string{"_col0"}).AddRow(n) }
	columnRows := func(names ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable"})
		for _, n := range names {
			rows.AddRow(n, "varchar", "YES")
		}
		return rows
	}
	tests := []struct {
		name    string
		table   string
		expect  func(sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name:  "database.table, in table order",
			table: "staging.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(1))
				m.ExpectQuery(regexp.QuoteMeta(columns("staging", "events"))).WillReturnRows(columnRows("id", "city"))
			},
			want: []string{"id", "city"},
		},
		{
			name:  "a one-part name is in the connection's database; Glue stores names in lower case",
			table: "Events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(exists("'analytics', 'analytics'", "'Events', 'events'"))).WillReturnRows(count(1))
				m.ExpectQuery(regexp.QuoteMeta(columns("analytics", "events"))).WillReturnRows(columnRows("id"))
			},
			want: []string{"id"},
		},
		{
			name:  "missing table: no names (first run), no column read",
			table: "staging.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(0))
			},
			want: []string{},
		},
		{
			name:  "existing table whose columns can't be read: an error, not a first run",
			table: "staging.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(1))
				m.ExpectQuery(regexp.QuoteMeta(columns("staging", "events"))).WillReturnRows(columnRows())
			},
			wantErr: "exists but its columns could not be read",
		},
		{
			name:  "a table in another catalog: an error",
			table: "other.staging.events",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(`SELECT COUNT(*) FROM "other".information_schema.tables`)).WillReturnRows(count(1))
			},
			wantErr: "tables in another catalog are not supported",
		},
		{name: "a quoted name: RelationExists' error", table: `"my-db".events`, expect: func(sqlmock.Sqlmock) {}, wantErr: "quoted names are not supported"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer mockDB.Close()
			tt.expect(mock)
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{Database: "analytics"}}
			got, err := db.TableColumnNames(context.Background(), tt.table)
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
