package postgres

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumnSQL(t *testing.T) {
	t.Parallel()
	col := sqlparser.Column{Name: "amount", Type: "numeric(10,2)"}
	got, err := (&Client{config: Config{}}).AddColumnSQL("ds.target", col)
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE "ds"."target" ADD COLUMN IF NOT EXISTS "amount" numeric(10,2)`, got, "one column per ALTER, the table quoted per part as the insert writes it")

	redshift, err := (&Client{config: RedShiftConfig{}}).AddColumnSQL("ds.target", col)
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE "ds"."target" ADD COLUMN "amount" numeric(10,2)`, redshift, "Redshift has no IF NOT EXISTS here")
}
