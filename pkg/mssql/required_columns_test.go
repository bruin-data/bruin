package mssql

import (
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequiredColumnsSkipsColumnPropertyOnSynapse(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		edition        int
		columnProperty bool
	}{
		"sql server":       {edition: 3, columnProperty: true},
		"synapse":          {edition: synapseEdition, columnProperty: false},
		"azure sql (5)":    {edition: 5, columnProperty: true},
		"managed inst (8)": {edition: 8, columnProperty: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var got string
			matcher := sqlmock.QueryMatcherFunc(func(expected, actual string) error {
				if strings.Contains(actual, "FROM sys.columns") {
					got = actual
				}
				return sqlmock.QueryMatcherRegexp.Match(expected, actual)
			})
			db, mock := newMockDB(t, matcher)
			mock.ExpectQuery(`EngineEdition`).WillReturnRows(sqlmock.NewRows([]string{"e"}).AddRow(tt.edition))
			mock.ExpectQuery(`FROM sys.columns`).WillReturnRows(sqlmock.NewRows([]string{"name", "pk", "type", "len", "p", "s", "coll"}).
				AddRow("name", 0, "int", 4, 10, 0, ""))

			cols, err := db.RequiredColumns(t.Context(), "dbo.t")
			require.NoError(t, err)
			require.Len(t, cols, 1)
			assert.Equal(t, tt.columnProperty, strings.Contains(got, "COLUMNPROPERTY"))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
