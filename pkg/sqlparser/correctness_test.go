package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUsedTablesCTEScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dialect, query string
		want                 []string
	}{
		{"unquoted names fold case", "tsql", "WITH X AS (SELECT * FROM raw.a) SELECT * FROM x", []string{"raw.a"}},
		{"unquoted names fold case", "snowflake", "WITH src AS (SELECT * FROM raw.a) SELECT * FROM SRC", []string{"raw.a"}},
		{"quoted names do not", "snowflake", `WITH "x" AS (SELECT * FROM raw.a) SELECT * FROM x`, []string{"raw.a", "x"}},
		{"cte named like the table it reads", "postgres", "WITH users AS (SELECT * FROM users) SELECT * FROM users", []string{"users"}},
		{"recursive cte", "postgres", "WITH RECURSIVE t AS (SELECT 1 UNION ALL SELECT * FROM t) SELECT * FROM t", []string{}},
		{"tsql recursion needs no keyword", "tsql", "WITH t AS (SELECT 1 AS a UNION ALL SELECT a FROM t) SELECT * FROM t", []string{}},
		{"table argument", "bigquery", "SELECT * FROM APPENDS(TABLE d.t, NULL, NULL)", []string{"APPENDS", "d.t"}},
	} {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.UsedTables(tc.query, tc.dialect)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

// Only ClickHouse's own parametric aggregates are read-only: a UDF called the same way may write.
func TestParametricFunctionsReadOnly(t *testing.T) {
	t.Parallel()
	for query, want := range map[string]bool{
		"SELECT quantile(0.5)(x) FROM t":            true,
		"SELECT groupArraySorted(3)(x) FROM t":      true,
		"SELECT quantilesIf(0.5, 0.9)(a, b) FROM t": true,
		"SELECT my_udf(1)(x) FROM t":                false,
	} {
		got, err := sharedSQLParser.IsReadOnlyQuery(query, "clickhouse")
		require.NoError(t, err)
		require.Equal(t, want, got, query)
	}
}
