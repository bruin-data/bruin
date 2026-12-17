package databricks

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func describeRows(names ...string) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"col_name", "data_type", "comment"})
	for _, n := range names {
		rows.AddRow(n, "string", nil)
	}
	return rows
}

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		table   string
		schema  string
		setup   func(mock sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name:  "schema.table, in table order",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").WillReturnRows(describeRows("id", "City"))
			},
			want: []string{"id", "City"},
		},
		{
			name:  "catalog.schema.table",
			table: "main.sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `main`.`sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE main.sales.orders").WillReturnRows(describeRows("id"))
			},
			want: []string{"id"},
		},
		{
			name:  "partition columns listed again after the columns are read once",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").
					WillReturnRows(describeRows("id", "dt", "", "# Partition Information", "# col_name", "dt"))
			},
			want: []string{"id", "dt"},
		},
		{
			name:  "missing table: no names (first run), no DESCRIBE",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").WillReturnRows(sqlmock.NewRows(showTablesColumns))
			},
			want: []string{},
		},
		{
			name:  "existing table whose columns can't be read: an error, not a first run",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").WillReturnRows(describeRows())
			},
			wantErr: "exists but its columns could not be read",
		},
		{name: "a one-part name without a connection schema: main's RelationExists error, nothing read", table: "orders", wantErr: "orders"},
		{
			name:   "a one-part name is read in the connection's schema",
			table:  "orders",
			schema: "sales",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE `sales`.orders").WillReturnRows(describeRows("id"))
			},
			want: []string{"id"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
			db.config.Schema = tt.schema
			if tt.setup != nil {
				tt.setup(mock)
			}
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
