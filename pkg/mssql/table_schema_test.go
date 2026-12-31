package mssql

import (
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	for name, synapse := range map[string]bool{"sql server": false, "synapse": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var got string
			matcher := sqlmock.QueryMatcherFunc(func(expected, actual string) error {
				got = actual
				return sqlmock.QueryMatcherRegexp.Match(expected, actual)
			})
			db, mock := newMockDB(t, matcher)
			db.config = &Config{Synapse: synapse}
			mock.ExpectQuery(`FROM \[se2\]\.sys\.columns`).WillReturnRows(sqlmock.NewRows([]string{"name", "type", "len", "p", "s", "coll", "required", "pk", "hidden"}).
				AddRow("id", "int", 4, 10, 0, "", 1, 1, 0).
				AddRow("name", "varchar", 20, 0, 0, "Latin1_General_CS_AS", 1, 0, 0).
				AddRow("ValidTo", "datetime2", 8, 27, 7, "", 0, 0, 1))

			cols, err := db.readTableSchema(t.Context(), "se2.dbo.t")
			require.NoError(t, err)
			assert.Equal(t, []sqlparser.Column{
				{Name: "id", Type: "int", Definition: "int", Required: true, PrimaryKey: true},
				{Name: "name", Type: "varchar(20)", Definition: "varchar(20) COLLATE Latin1_General_CS_AS", Required: true},
				{Name: "ValidTo", Type: "datetime2(7)", Definition: "datetime2(7)", Hidden: true}, // HIDDEN: not in SELECT *
			}, cols)
			assert.Equal(t, !synapse, strings.Contains(got, "c.generated_always_type = 0"), "read from the table's own database; none on a dedicated SQL pool")
			assert.Equal(t, !synapse, strings.Contains(got, "c.is_hidden = 1"), "no hidden columns on a dedicated SQL pool")
			assert.Equal(t, !synapse, strings.Contains(got, "FROM [se2].sys.columns s WHERE"), "the column set from the table's own database")
			assert.NotContains(t, got, "COLUMNPROPERTY", "COLUMNPROPERTY looks in the current database only")
			assert.Contains(t, got, "FROM [se2].sys.indexes i", "the primary key from the table's own database")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
