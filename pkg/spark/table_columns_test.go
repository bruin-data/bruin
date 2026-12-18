package spark

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	showTables := []string{"namespace", "tableName", "isTemporary"}

	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT * FROM `lake`.`ds`.`events` LIMIT 0").WillReturnRows(sqlmock.NewRows([]string{"id", "City"}))
	mock.ExpectQuery("SELECT * FROM `lake`.`ds`.`missing` LIMIT 0").WillReturnError(errors.New("TABLE_OR_VIEW_NOT_FOUND"))
	mock.ExpectQuery("SHOW TABLES IN `lake`.`ds`").WillReturnRows(sqlmock.NewRows(showTables))

	client := &Client{connection: db}
	got, err := client.TableColumnNames(t.Context(), "lake.ds.events")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "City"}, got)

	got, err = client.TableColumnNames(t.Context(), "lake.ds.missing")
	require.NoError(t, err)
	assert.Equal(t, []string{}, got, "missing table: the read fails, RelationExists says missing: first run")
	require.NoError(t, mock.ExpectationsWereMet())
}
