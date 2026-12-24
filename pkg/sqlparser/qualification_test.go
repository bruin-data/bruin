package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnLineageQualificationDiagnostics(t *testing.T) {
	t.Parallel()
	schema := Schema{"t": {"id": "INT"}, "u": {"id": "INT"}}
	for sql, reason := range map[string]string{
		"SELECT typo FROM t":                   "Unknown",
		"SELECT id FROM t JOIN u ON t.id=u.id": "Ambiguous",
	} {
		result, err := sharedSQLParser.ColumnLineage(sql, "postgres", schema)
		require.NoError(t, err)
		require.NotEmpty(t, result.Errors, sql)
		require.Contains(t, result.Errors[0], reason)
		require.Contains(t, result.Errors[0], "unverified")
	}
	result, err := sharedSQLParser.ColumnLineage("SELECT t.id FROM t JOIN u ON t.id=u.id", "postgres", schema)
	require.NoError(t, err)
	require.Empty(t, result.Errors)
	require.Equal(t, []UpstreamColumn{{Table: "t", Column: "id"}}, result.Columns[0].Upstream)

	result, err = sharedSQLParser.ColumnLineage("SELECT t.$2 AS value FROM t", "snowflake", schema)
	require.NoError(t, err)
	require.Len(t, result.Errors, 1)
	require.Contains(t, result.Errors[0], "out of range")
}
