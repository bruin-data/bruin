package snowflake

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func describeRows(names ...string) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"name", "type", "kind", "null?"})
	for _, n := range names {
		rows.AddRow(n, "VARCHAR", "COLUMN", "Y")
	}
	return rows
}

func TestTableColumnNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		table   string
		expect  func(mock sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			// the lower-case config schema case: the table is found through the session, as the INSERT finds it
			name:  "one-part name in the session's schema",
			table: "orders",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`DESCRIBE TABLE orders`).WillReturnRows(describeRows("ID", "MyId"))
			},
			want: []string{"ID", "MyId"},
		},
		{
			name:  "database.schema.table",
			table: "other_db.analytics.orders",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`DESCRIBE TABLE other_db.analytics.orders`).WillReturnRows(describeRows("ID"))
			},
			want: []string{"ID"},
		},
		{
			name:  "missing table: the read fails, RelationExists says missing (first run)",
			table: "analytics.orders",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`DESCRIBE TABLE analytics.orders`).WillReturnError(errors.New("002003 (42S02): SQL compilation error: Table 'ANALYTICS.ORDERS' does not exist or not authorized."))
				mock.ExpectQuery(`SHOW TERSE OBJECTS LIKE 'orders' IN SCHEMA analytics`).WillReturnRows(showObjectsRows())
				mock.ExpectQuery(`SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'ANALYTICS' AND TABLE_NAME = 'ORDERS'`).
					WillReturnRows(countRows("0"))
			},
			want: []string{},
		},
		{
			name:  "missing database: no names (first run), as the run creates it",
			table: "new_db.ds.orders",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`SHOW TERSE OBJECTS LIKE 'orders' IN SCHEMA new_db.ds`).
					WillReturnError(errors.New("002003 (02000): SQL compilation error:\nDatabase 'NEW_DB' does not exist or not authorized."))
			},
			want: []string{},
		},
		{
			name:  "existing table whose columns can't be read: an error, not a first run",
			table: "analytics.orders",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(`DESCRIBE TABLE analytics.orders`).WillReturnRows(describeRows())
				mock.ExpectQuery(`SHOW TERSE OBJECTS LIKE 'orders' IN SCHEMA analytics`).WillReturnRows(showObjectsRows("ORDERS"))
			},
			wantErr: "exists but its columns could not be read",
		},
		{
			name:    "a quoted name: main's RelationExists takes unquoted names only, so an error, never another table",
			table:   `analytics."orders"`,
			expect:  func(sqlmock.Sqlmock) {},
			wantErr: "not an unquoted Snowflake identifier",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock := newRelationTestDB(t, sqlmock.QueryMatcherEqual)
			tt.expect(mock)
			got, err := db.TableColumnNames(t.Context(), tt.table)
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

func TestTableColumns(t *testing.T) {
	t.Parallel()
	db, mock := newRelationTestDB(t, sqlmock.QueryMatcherEqual)
	mock.ExpectQuery(`DESCRIBE TABLE ds.orders`).WillReturnRows(sqlmock.NewRows([]string{"name", "type", "kind", "null?"}).
		AddRow("ID", "NUMBER(38,0)", "COLUMN", "N").
		AddRow("MyId", "VARCHAR(16777216)", "COLUMN", "Y"))
	got, err := db.TableColumns(t.Context(), "ds.orders")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "ID", Type: "NUMBER(38,0)"}, {Name: "MyId", Type: "VARCHAR(16777216)"}}, got, "types from the same DESCRIBE")
	require.NoError(t, mock.ExpectationsWereMet())
}
