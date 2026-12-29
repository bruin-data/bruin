package oracle

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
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
