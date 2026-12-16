package sqlparser

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/stretchr/testify/require"
)

func TestPlainSQLDiagnostics(t *testing.T) {
	t.Parallel()
	_, err := sharedSQLParser.AddLimit("SELECT 1 WHERE", 5, "postgres")
	var parse *sqlengine.ParseError
	require.ErrorAs(t, err, &parse)
	require.ErrorContains(t, err, "[SQL001] Expected a condition after WHERE")
	require.NotContains(t, err.Error(), "\x1b")
	_, err = sharedSQLParser.AddLimit("SELECT E'oops", 5, "duckdb")
	require.ErrorAs(t, err, &parse)
	require.Equal(t, 9, parse.Errors[0].Col)
	require.Equal(t, "'", parse.Errors[0].Highlight)
	for _, query := range []string{"SELECT 1;\nSELECT 'oops", "SELECT 1;\nSELECT 'oops\nnext line"} {
		_, err = sharedSQLParser.AddLimit(query, 5, "postgres")
		var token *sqlengine.TokenError
		require.ErrorAs(t, err, &token)
		require.ErrorContains(t, err, "[SQL002] Unterminated string")
		require.ErrorContains(t, err, "Line 2, Col: 8")
		require.ErrorContains(t, err, "'oops")
		require.ErrorAs(t, err, &parse)
		require.Equal(t, "'", parse.Errors[0].Highlight)
	}
}
