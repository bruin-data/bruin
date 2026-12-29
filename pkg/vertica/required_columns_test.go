package vertica

import (
	"database/sql/driver"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequiredColumns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		table  string
		schema string
		args   []driver.Value
	}{
		{"ds.t", "?", []driver.Value{"t", "ds"}},
		{"t", "CURRENT_SCHEMA()", []driver.Value{"t"}},
	}
	for _, tt := range tests {
		t.Run(tt.table, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			mock.ExpectQuery(fmt.Sprintf(requiredColumnsQuery, tt.schema)).WithArgs(tt.args...).
				WillReturnRows(sqlmock.NewRows([]string{"column_name", "pk"}).AddRow("id", true).AddRow("name", false))
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{}}
			got, err := db.RequiredColumns(t.Context(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, []sqlparser.Column{{Name: "id", Required: true, PrimaryKey: true}, {Name: "name", Required: true}}, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
