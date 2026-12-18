package mssql

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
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
				mock.ExpectQuery(exists).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
				mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[orders]").WillReturnRows(sqlmock.NewRows([]string{"id", "City"}))
			},
			want: []string{"id", "City"},
		},
		{
			name: "missing table: no names (first run), no column read",
			expect: func(mock sqlmock.Sqlmock) {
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
				mock.ExpectQuery(exists).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
				mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[orders]").WillReturnError(errors.New("permission denied"))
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
	mock.ExpectQuery("SELECT CASE WHEN OBJECT_ID(N'dbo.Order Details') IS NULL AND OBJECT_ID(N'[dbo].[Order Details]') IS NULL THEN 0 ELSE 1 END").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
	mock.ExpectQuery("SELECT TOP 0 * FROM [dbo].[Order Details]").WillReturnRows(sqlmock.NewRows([]string{"OrderID", "Quantity"}))
	got, err := db.TableColumnNames(t.Context(), "dbo.Order Details")
	require.NoError(t, err)
	assert.Equal(t, []string{"OrderID", "Quantity"}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}
