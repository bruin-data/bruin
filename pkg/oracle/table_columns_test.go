package oracle

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const exists = "SELECT COUNT(*) FROM all_objects WHERE object_name = UPPER(:1) AND owner = UPPER(:2) " +
		"AND object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW', 'SYNONYM')"
	existsArgs := []driver.Value{"cities", "analytics"}

	tests := []struct {
		name    string
		mock    func(sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name: "columns in table order, as the database stores them",
			mock: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM analytics.cities WHERE 1 = 0").WillReturnRows(sqlmock.NewRows([]string{"ID", "CITY", "MyCol"}))
			},
			want: []string{"ID", "CITY", "MyCol"},
		},
		{
			name: "missing table: the read fails, RelationExists says missing (first run)",
			mock: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM analytics.cities WHERE 1 = 0").WillReturnError(errors.New("ORA-00942: table or view does not exist"))
				m.ExpectQuery(exists).WithArgs(existsArgs...).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
			},
			want: []string{},
		},
		{
			name: "the existence check fails: an error, not a first run",
			mock: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(exists).WithArgs(existsArgs...).WillReturnError(errors.New("ORA-01031"))
			},
			wantErr: "ORA-01031",
		},
		{
			name: "an existing table that can't be read: an error, not a first run",
			mock: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT * FROM analytics.cities WHERE 1 = 0").WillReturnError(errors.New("ORA-00942"))
				m.ExpectQuery(exists).WithArgs(existsArgs...).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
			},
			wantErr: "failed to read the columns of table 'analytics.cities'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			tt.mock(mock)

			got, err := (&Client{conn: mockDB}).TableColumnNames(context.Background(), "analytics.cities")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestClient_TableColumnNamesRejectsQuotedNames(t *testing.T) {
	t.Parallel()
	mockDB, _, err := sqlmock.New()
	require.NoError(t, err)
	defer mockDB.Close()

	_, err = (&Client{conn: mockDB}).TableColumnNames(context.Background(), `analytics."Cities"`)
	require.ErrorContains(t, err, "only unquoted table or schema.table names are supported", "a name RelationExists can't check is an error")
}
