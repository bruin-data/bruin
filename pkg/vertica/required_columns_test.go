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
		filter string
		args   []driver.Value
		rows   [][]driver.Value
		want   []sqlparser.Column
		err    string
	}{
		{
			table: "ds.t", filter: " AND LOWER(c.table_schema) = LOWER(?)", args: []driver.Value{"t", "ds"},
			rows: [][]driver.Value{{"id", true, true, "ds"}, {"name", true, false, "ds"}, {"note", false, false, "ds"}},
			want: []sqlparser.Column{{Name: "id", Required: true, PrimaryKey: true}, {Name: "name", Required: true}},
		},
		{
			table: "t", args: []driver.Value{"t"},
			rows: [][]driver.Value{{"name", true, false, "public"}},
			want: []sqlparser.Column{{Name: "name", Required: true}},
		},
		{
			table: "t", args: []driver.Value{"t"},
			rows: [][]driver.Value{{"name", true, false, "public"}, {"note", false, false, "staging"}}, // staging has no required one
			err:  "table 't' is in more than one schema; name it with its schema",
		},
	}
	for _, tt := range tests {
		t.Run(tt.table+tt.err, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer mockDB.Close()
			rows := sqlmock.NewRows([]string{"column_name", "required", "pk", "table_schema"})
			for _, r := range tt.rows {
				rows.AddRow(r...)
			}
			mock.ExpectQuery(fmt.Sprintf(requiredColumnsQuery, tt.filter)).WithArgs(tt.args...).WillReturnRows(rows)
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{}}
			got, err := db.RequiredColumns(t.Context(), tt.table)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
