package oracle

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOracleType(t *testing.T) {
	t.Parallel()
	n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	none := sql.NullInt64{}
	assert.Equal(t, "NUMBER(10,2)", oracleType("NUMBER", n(10), n(2), none, sql.NullString{}))
	assert.Equal(t, "NUMBER", oracleType("NUMBER", none, none, none, sql.NullString{}), "NUMBER without a precision")
	assert.Equal(t, "VARCHAR2(20 CHAR)", oracleType("VARCHAR2", none, none, n(20), sql.NullString{String: "C", Valid: true}))
	assert.Equal(t, "VARCHAR2(20 BYTE)", oracleType("VARCHAR2", none, none, n(20), sql.NullString{String: "B", Valid: true}))
	assert.Equal(t, "NVARCHAR2(20)", oracleType("NVARCHAR2", none, none, n(20), sql.NullString{String: "C", Valid: true}))
	assert.Equal(t, "DATE", oracleType("DATE", none, none, none, sql.NullString{}))
	assert.Equal(t, "TIMESTAMP(6)", oracleType("TIMESTAMP(6)", none, n(6), none, sql.NullString{}))
}

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	mockDB, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer mockDB.Close()
	cols := []string{"column_name", "data_type", "data_precision", "data_scale", "char_length", "char_used", "required", "pk", "hidden"}
	mock.ExpectQuery(`WITH t AS \(SELECT UPPER\(:1\) AS name, UPPER\(:2\) AS owner FROM dual\)`).
		WithArgs("orders", "sales").
		WillReturnRows(sqlmock.NewRows(cols).
			AddRow("ID", "NUMBER", 10, 0, nil, nil, 1, 1, 0).
			AddRow("NOTE", "VARCHAR2", nil, nil, 20, "C", 0, 0, 0).
			AddRow("SECRET", "NUMBER", nil, nil, nil, nil, 0, 0, 1))

	got, err := (&Client{conn: mockDB}).readTableSchema(context.Background(), "sales.orders")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "ID", Type: "NUMBER(10,0)", Required: true, PrimaryKey: true},
		{Name: "NOTE", Type: "VARCHAR2(20 CHAR)"},
		{Name: "SECRET", Type: "NUMBER", Hidden: true}, // INVISIBLE: no column_id
	}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}
