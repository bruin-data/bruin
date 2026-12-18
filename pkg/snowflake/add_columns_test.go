package snowflake

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumnSQL(t *testing.T) {
	t.Parallel()
	db := &DB{}
	got, err := db.AddColumnSQL("TESTING.TARGET", sqlparser.Column{Name: "SIGNUP_DATE", Type: "DATE"})
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE TESTING.TARGET ADD COLUMN "SIGNUP_DATE" DATE`, got)

	mixed, err := db.AddColumnSQL("TESTING.TARGET", sqlparser.Column{Name: "MyId", Type: "NUMBER(38,0)"})
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE TESTING.TARGET ADD COLUMN "MyId" NUMBER(38,0)`, mixed, "a quoted name keeps its case")
}
