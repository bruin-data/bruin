package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MySQL table names can be case-sensitive, but its column names never are.
func TestNamesMySQL(t *testing.T) {
	t.Parallel()
	names, err := QueryColumns("SELECT City, `MyId` FROM t", "mysql")
	require.NoError(t, err)
	assert.Equal(t, []string{"City", "MyId"}, names)

	_, err = QueryColumns("SELECT id, ID FROM t", "mysql")
	require.ErrorContains(t, err, "appears twice")

	assert.False(t, exactNamesFor("mysql"))
	assert.Nil(t, Compare([]string{"City", "ID"}, []string{"city", "id"}, exactNamesFor("mysql")), "same columns in another case")
}
