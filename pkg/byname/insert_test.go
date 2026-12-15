package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertInto(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(typ pipeline.AssetType, enabled bool) *pipeline.Asset {
		e := off
		if enabled {
			e = on
		}
		return &pipeline.Asset{Name: "ds.cities", Type: typ, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &e}}
	}
	duck := pipeline.AssetTypeDuckDBQuery

	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, false), "SELECT 1;"))
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, true), "SELECT 1;"), "no names: positional")
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, false).WithInsertColumns([]string{"a"}), "SELECT 1;"), "names without schema evolution")
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(pipeline.AssetTypeSnowflakeQuery, true).WithInsertColumns([]string{"a"}), "SELECT 1;"), "only DuckDB inserts by name for now")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"id\", \"city\") SELECT \"id\", \"city\" FROM (\nSELECT * FROM t\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"id", "city"}), " SELECT * FROM t; "))
	assert.Equal(t,
		"INSERT INTO ds.cities (\"id\") SELECT \"id\" FROM (\nSELECT * FROM t -- last\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"id"}), "SELECT * FROM t -- last"), "a trailing comment can't hide the closing parenthesis")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"event.name\", \"say \"\"hi\"\"\", \"Amount\") SELECT \"event.name\", \"say \"\"hi\"\"\", \"Amount\" FROM (\nSELECT 1\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"event.name", `say "hi"`, "Amount"}), "SELECT 1"), "each name is one identifier: a dot doesn't split it")
}

func insertInto(t *testing.T, a *pipeline.Asset, source string) string {
	t.Helper()
	s, err := InsertInto(a, source)
	require.NoError(t, err)
	return s
}
