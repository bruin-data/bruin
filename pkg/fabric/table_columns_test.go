package fabric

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
			name: "columns in table order, read by the quoted name, as Fabric's INSERT writes it",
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
			db, mock := newAutoCreateMockDB(t, sqlmock.QueryMatcherEqual)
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

func TestDB_QueryColumns(t *testing.T) {
	t.Parallel()
	db, mock := newAutoCreateMockDB(t, sqlmock.QueryMatcherEqual)
	mock.ExpectQuery("EXEC sp_describe_first_result_set @tsql = N'SELECT 1 AS id'").WillReturnRows(
		sqlmock.NewRows([]string{"is_hidden", "name", "system_type_name"}).AddRow(false, "id", "int"),
	)
	got, err := db.QueryColumns(t.Context(), "SELECT 1 AS id")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "int"}}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}
