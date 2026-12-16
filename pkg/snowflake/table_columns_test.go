package snowflake

import (
	"database/sql/driver"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableColumnNames(t *testing.T) {
	t.Parallel()
	cols := []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale"}
	tests := []struct {
		name  string
		table string
		from  string
		where string
		rows  [][]any
		want  []string
	}{
		{
			name: "schema.table uses the connection's database", table: "ds.orders", from: "ANALYTICS.INFORMATION_SCHEMA.COLUMNS", where: "table_schema = 'DS' AND table_name = 'ORDERS'",
			rows: [][]any{{"ID", "NUMBER", "YES", nil, nil, nil, nil}, {"MyId", "TEXT", "YES", nil, nil, nil, nil}}, want: []string{"ID", "MyId"},
		},
		{
			name: "database.schema.table", table: "other.ds.orders", from: "other.INFORMATION_SCHEMA.COLUMNS", where: "table_schema = 'DS' AND table_name = 'ORDERS'",
			rows: [][]any{{"ID", "NUMBER", "YES", nil, nil, nil, nil}}, want: []string{"ID"},
		},
		{name: "missing table gives no names", table: "ds.nope", from: "ANALYTICS.INFORMATION_SCHEMA.COLUMNS", where: "table_schema = 'DS' AND table_name = 'NOPE'", want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			rows := sqlmock.NewRows(cols)
			for _, r := range tt.rows {
				vals := make([]driver.Value, len(r))
				for i, v := range r {
					vals[i] = v
				}
				rows.AddRow(vals...)
			}
			mock.ExpectQuery(regexp.QuoteMeta("FROM "+tt.from) + `\s+` + regexp.QuoteMeta("WHERE "+tt.where)).WillReturnRows(rows)
			db := DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{Database: "ANALYTICS"}}

			got, err := db.TableColumnNames(t.Context(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
