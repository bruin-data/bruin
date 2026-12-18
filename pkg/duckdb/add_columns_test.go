//go:build !bruin_no_duckdb

package duck

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumnSQL(t *testing.T) {
	t.Parallel()
	c := &Client{}
	got, err := c.AddColumnSQL("ds.target", sqlparser.Column{Name: "Total", Type: "DECIMAL(38, 2)"})
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE "ds"."target" ADD COLUMN IF NOT EXISTS "Total" DECIMAL(38, 2)`, got, "one change per ALTER, the table quoted per part")
}
