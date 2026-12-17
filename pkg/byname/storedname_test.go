package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// On Snowflake, quoting changes the name: unquoted city is stored as CITY, quoted "MyId" as MyId.
func TestStoredNamesSnowflake(t *testing.T) {
	t.Parallel()

	names, err := QueryColumns(`SELECT city, "MyId", "lower", Mixed AS Alias, t."Q" FROM db.s.t`, "snowflake")
	require.NoError(t, err)
	assert.Equal(t, []string{"CITY", "MyId", "lower", "ALIAS", "Q"}, names)

	names, err = QueryColumns(`SELECT "id", id FROM db.s.t`, "snowflake")
	require.NoError(t, err, `"id" and ID are two columns`)
	assert.Equal(t, []string{"id", "ID"}, names)

	_, err = QueryColumns(`SELECT id, "ID" FROM db.s.t`, "snowflake")
	require.ErrorContains(t, err, "appears twice", `id and "ID" are the same column`)

	// DuckDB and BigQuery don't change: their names ignore case
	names, err = QueryColumns(`SELECT City, "MyId" FROM t`, "duckdb")
	require.NoError(t, err)
	assert.Equal(t, []string{"City", "MyId"}, names)

	// an upstream's names are kept as stored, not folded again
	got, err := sqlparser.ExpandColumnNames(`SELECT * FROM db.s.up`, "snowflake", []sqlparser.TableColumns{{Name: "db.s.up", Columns: []string{"CITY", "MyId", "lower"}}})
	require.NoError(t, err)
	assert.Equal(t, []string{"CITY", "MyId", "lower"}, got)

	assert.Nil(t, Compare([]string{"CITY", "MyId"}, []string{"CITY", "MyId"}, true))
	m := Compare([]string{"CITY", "lower"}, []string{"CITY", "LOWER"}, true)
	require.NotNil(t, m, `"lower" and LOWER are different Snowflake columns`)
	assert.Equal(t, []string{"lower"}, m.NotInTable)
	assert.Nil(t, Compare([]string{"city"}, []string{"CITY"}, false))
}

// Oracle folds unquoted names to upper case like Snowflake, and compares them exactly.
func TestStoredNamesOracle(t *testing.T) {
	t.Parallel()

	names, err := QueryColumns(`SELECT city, "MyId", Mixed AS Alias FROM s.t`, "oracle")
	require.NoError(t, err)
	assert.Equal(t, []string{"CITY", "MyId", "ALIAS"}, names)

	_, err = QueryColumns(`SELECT id, "ID" FROM s.t`, "oracle")
	require.ErrorContains(t, err, "appears twice", `id and "ID" are the same column`)

	names, err = QueryColumns(`SELECT "id", id FROM s.t`, "oracle")
	require.NoError(t, err, `"id" and ID are two columns`)
	assert.Equal(t, []string{"id", "ID"}, names)

	assert.True(t, exactNamesFor("oracle"))
	assert.True(t, Switches(pipeline.AssetTypeOracleQuery))
}
