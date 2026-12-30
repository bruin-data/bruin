package databricks

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
	mock.ExpectQuery("SHOW CREATE TABLE `se`.`t`").WillReturnRows(sqlmock.NewRows([]string{"createtab_stmt"}).
		AddRow("CREATE TABLE workspace.se.t (\n  id BIGINT GENERATED ALWAYS AS IDENTITY,\n  name STRING NOT NULL,\n  CONSTRAINT `pk` PRIMARY KEY (`id`))\nUSING delta\n"))
	got, err := db.readTableSchema(t.Context(), "`se`.`t`")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "BIGINT", PrimaryKey: true},
		{Name: "name", Type: "STRING", Required: true},
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestReadTableSchemaManagedIceberg(t *testing.T) {
	t.Parallel()
	db, mock := newMockDB(t, sqlmock.QueryMatcherRegexp)
	mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(errors.New("[MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED] Managed Iceberg tables do not support SHOW CREATE TABLE."))
	mock.ExpectQuery(`FROM .Cat.\.information_schema\.columns c .* t\.table_schema = 'se' AND t\.table_name = 'it\\'s' .* WHERE c\.table_schema = 'se' AND c\.table_name = 'it\\'s' ORDER BY`).
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "full_data_type", "nullable", "key"}).
			AddRow("id", "int", false, true).AddRow("name", "string", false, false).AddRow("note", "string", true, false))
	got, err := db.readTableSchema(t.Context(), "`Cat`.`SE`.`it's`")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "int", Required: true, PrimaryKey: true},
		{Name: "name", Type: "string", Required: true},
		{Name: "note", Type: "string"},
	}, got, "information_schema for a table that refuses SHOW CREATE TABLE")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestReadTableSchemaOtherError(t *testing.T) {
	t.Parallel()
	db, mock := newMockDB(t, sqlmock.QueryMatcherRegexp)
	mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(errors.New("PERMISSION_DENIED"))
	_, err := db.readTableSchema(t.Context(), "se.t")
	require.ErrorContains(t, err, "PERMISSION_DENIED", "any other failure is reported, not read by name only")
}
