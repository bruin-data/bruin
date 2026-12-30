package spark

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SHOW CREATE TABLE `local`.`db`.`t`").WillReturnRows(sqlmock.NewRows([]string{"createtab_stmt"}).
		AddRow("CREATE TABLE local.db.t (\n  id INT,\n  select STRING NOT NULL)\nUSING iceberg\n"))
	got, err := (&Client{connection: db}).readTableSchema(t.Context(), "local.db.t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "INT"}, {Name: "select", Type: "STRING", Required: true}}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}
