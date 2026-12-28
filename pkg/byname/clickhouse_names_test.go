package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ClickHouse names are case-sensitive: kept as written, City and city are two columns.
func TestNamesClickHouse(t *testing.T) {
	t.Parallel()
	names, err := QueryColumns(`SELECT City, city, "MyId" FROM t`, "clickhouse")
	require.NoError(t, err)
	assert.Equal(t, []string{"City", "city", "MyId"}, names)

	_, err = QueryColumns(`SELECT id, id FROM t`, "clickhouse")
	require.ErrorContains(t, err, "appears twice")

	m := Compare([]string{"City", "id"}, []string{"city", "id"}, exactNamesFor("clickhouse"))
	require.NotNil(t, m, "City is not the table's city")
	assert.Equal(t, []string{"City"}, m.NotInTable)
	assert.False(t, exactNamesFor("duckdb"))
	assert.False(t, exactNamesFor("bigquery"))
	assert.True(t, exactNamesFor("snowflake"))
	// StarRocks and Doris: table names case-sensitive, column names not
	assert.False(t, exactNamesFor("starrocks"))
	assert.False(t, exactNamesFor("doris"))
	assert.Nil(t, Compare([]string{"City", "id"}, []string{"city", "id"}, exactNamesFor("starrocks")))
}

func TestInsertIntoWithSettings(t *testing.T) {
	t.Parallel()
	on := true
	a := &pipeline.Asset{Name: "ds.t", Type: pipeline.AssetTypeClickHouse, Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}}}

	got, err := InsertIntoWithSettings(a, "insert_deduplicate = 0", "SELECT 1 AS id")
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO ds.t SETTINGS insert_deduplicate = 0 SELECT 1 AS id", got, "no names: positional, as before")

	got, err = InsertIntoWithSettings(a.WithInsertColumns([]string{"id"}), "insert_deduplicate = 0", "SELECT 1 AS id;")
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO ds.t (\"id\") SETTINGS insert_deduplicate = 0 SELECT \"id\" FROM (\nSELECT 1 AS id\n) AS q", got)
}
