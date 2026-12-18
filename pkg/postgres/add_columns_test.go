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
	for name, config := range map[string]PgConfig{"postgres": Config{}, "redshift": RedShiftConfig{}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := (&Client{config: config}).AddColumnSQL("ds.target", col)
			require.NoError(t, err)
			assert.Equal(t, `ALTER TABLE "ds"."target" ADD COLUMN "amount" numeric(10,2)`, got, "one column per ALTER, the table quoted per part as the insert writes it")
		})
	}
}
