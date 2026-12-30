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
	mock.ExpectQuery("SELECT * FROM `local`.`db`.`t` LIMIT 0").WillReturnRows(sqlmock.NewRowsWithColumnDefinition(
		sqlmock.NewColumn("id").Nullable(true),
		sqlmock.NewColumn("select").Nullable(false),
		sqlmock.NewColumn("a b").Nullable(false),
	))
	got, err := (&Client{connection: db}).readTableSchema(t.Context(), "local.db.t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id"}, {Name: "select", Required: true}, {Name: "a b", Required: true}}, got)
	require.NoError(t, mock.ExpectationsWereMet())

	unknown, umock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer unknown.Close()
	umock.ExpectQuery("SELECT * FROM `t` LIMIT 0").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	_, err = (&Client{connection: unknown}).readTableSchema(t.Context(), "t")
	require.ErrorContains(t, err, "nullability of id isn't reported", "no silent guess when the driver doesn't say")
}
