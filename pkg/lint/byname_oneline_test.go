package lint

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOneLine(t *testing.T) {
	t.Parallel()
	assert.Equal(t,
		`the query's columns are in a different order than the table's, so today values go to the wrong columns: "city" is written into "id", "id" is written into "city". Reorder the SELECT to match the table (id, city). More info: x`,
		oneLine("the query's columns are in a different order than the table's, so today values go to the wrong columns:\n  - \"city\" is written into \"id\"\n  - \"id\" is written into \"city\"\nReorder the SELECT to match the table (id, city).\nMore info: x"))
	assert.Equal(t, "a column has no name. Add AS <name>. More info: x", oneLine("a column has no name.\nAdd AS <name>.\nMore info: x"))
}
