package mssql

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	const exists = "SELECT CASE WHEN OBJECT_ID(N'dbo.orders') IS NULL AND OBJECT_ID(N'[dbo].[orders]') IS NULL THEN 0 ELSE 1 END"
	tests := []struct {
		name    string
		expect  func(mock sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name: "columns in table order, case kept, read with each part bracketed",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[orders]").WillReturnRows(sqlmock.NewRows([]string{"id", "City"}))
			},
			want: []string{"id", "City"},
		},
		{
			name: "missing table: the read fails, RelationExists says missing (first run)",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[orders]").WillReturnError(errors.New("mssql: Invalid object name 'dbo.orders'."))
				mock.ExpectQuery(exists).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(0))
			},
			want: []string{},
		},
		{
			name: "the existence check fails: an error, not a first run",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(exists).WillReturnError(errors.New("login failed"))
			},
			wantErr: "login failed",
		},
		{
			name: "existing table whose columns can't be read: an error, not a first run",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[orders]").WillReturnError(errors.New("permission denied"))
				mock.ExpectQuery(exists).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
			},
			wantErr: "failed to read the columns of table 'dbo.orders'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
			tt.expect(mock)
			got, err := db.TableColumnNames(t.Context(), "dbo.orders")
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

// Lineage gives a bracketed source such as dbo.[Order Details] without its brackets: the read brackets each part.
func TestDB_TableColumnNamesBracketsEachPart(t *testing.T) {
	t.Parallel()
	db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
	mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[Order Details]").WillReturnRows(sqlmock.NewRows([]string{"OrderID", "Quantity"}))
	got, err := db.TableColumnNames(t.Context(), "dbo.Order Details")
	require.NoError(t, err)
	assert.Equal(t, []string{"OrderID", "Quantity"}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDB_QueryColumns(t *testing.T) {
	t.Parallel()
	db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
	mock.ExpectQuery("EXEC sp_describe_first_result_set @tsql = N'SELECT 1 AS id, ''a'' AS note'").WillReturnRows(
		sqlmock.NewRows([]string{"is_hidden", "column_ordinal", "name", "system_type_name"}).
			AddRow(false, 1, "id", "int").
			AddRow(false, 2, "note", "varchar(1)").
			AddRow(true, 3, "hidden_key", "int"),
	)
	got, err := db.QueryColumns(t.Context(), "SELECT 1 AS id, 'a' AS note")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "int"}, {Name: "note", Type: "varchar(1)"}}, got, "hidden columns are left out")
	require.NoError(t, mock.ExpectationsWereMet())

	failing, mock2 := newMockDB(t, sqlmock.QueryMatcherEqual)
	mock2.ExpectQuery("EXEC sp_describe_first_result_set @tsql = N'SELECT x FROM t'").WillReturnError(errors.New("Invalid column name 'x'"))
	_, err = failing.QueryColumns(t.Context(), "SELECT x FROM t")
	require.ErrorContains(t, err, "failed to describe the query's columns: Invalid column name 'x'")
}
