package cmd

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/require"
)

func TestFetchLimitPreservesLock(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	const query = "SELECT * FROM t FOR UPDATE"
	got := addLimitToQuery(query, 10, nil, parser, "duckdb")
	require.Contains(t, got, query)
	require.Contains(t, got, "LIMIT 10")
	_, err = parser.AddLimit(query, 10, "duckdb")
	require.Error(t, err)
}
