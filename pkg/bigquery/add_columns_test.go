package bigquery

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	d := &Client{}
	got, err := d.BatchAddColumnsSQL("ds.target", []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "event.name", Type: "STRING"}, {Name: "select", Type: "STRUCT<`lat` FLOAT64>"}})
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS `signup_date` DATE, ADD COLUMN IF NOT EXISTS `event.name` STRING, "+
		"ADD COLUMN IF NOT EXISTS `select` STRUCT<`lat` FLOAT64>", got, "one ALTER for all, each name quoted as the insert quotes it")

	one, err := d.AddColumnSQL("ds.target", sqlparser.Column{Name: "signup_date", Type: "DATE"})
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE ds.target ADD COLUMN IF NOT EXISTS `signup_date` DATE", one)
}
