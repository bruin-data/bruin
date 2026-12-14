package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAddLimitEmptyClauses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		dialect, query string
		valid          bool
	}{
		{"duckdb", "SELECT FROM raw.orders", false},
		{"duckdb", "SELECT * FROM t GROUP BY", false},
		{"duckdb", "SELECT * FROM t GROUP BY LIMIT 2", false},
		{"duckdb", "SELECT count(*) FROM t GROUP BY DISTINCT LIMIT 2", false},
		{"postgres", "SELECT * FROM t WHERE id IN ()", false},
		{"postgres", "SELECT FROM raw.orders", true},
		{"duckdb", "SELECT * FROM t WHERE id IN ()", true},
		{"duckdb", "SELECT id FROM t GROUP BY ALL", true},
		{"duckdb", "SELECT COUNT(*) FROM t GROUP BY ()", true},
	} {
		out, err := sharedSQLParser.AddLimit(tc.query, 10, tc.dialect)
		if tc.valid {
			require.NoError(t, err, tc.query)
			require.Contains(t, out, "LIMIT 10")
		} else {
			require.Error(t, err, tc.query)
			require.Empty(t, out)
		}
	}
}
