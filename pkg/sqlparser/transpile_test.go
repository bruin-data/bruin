package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTranspile(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		source string
		target string
		sql    string
		want   string
	}{
		{
			name:   "duckdb to bigquery",
			source: "duckdb",
			target: "bigquery",
			sql:    "SELECT EPOCH_MS(1618088028295)",
			want:   "SELECT TIMESTAMP_MILLIS(1618088028295)",
		},
		{
			name:   "bigquery to duckdb",
			source: "bigquery",
			target: "duckdb",
			sql:    "SELECT SAFE_CAST(x AS INT64) AS n, IFNULL(y, 'fallback') AS label FROM raw.orders",
			want:   "SELECT TRY_CAST(x AS BIGINT) AS n, COALESCE(y, 'fallback') AS label FROM raw.orders",
		},
		{
			name:   "snowflake nested ctes and qualify to duckdb",
			source: "snowflake",
			target: "duckdb",
			sql: `WITH raw_events AS (
				SELECT user_id, IFF(status = 'paid', amount, 0) AS paid_amt, created_at
				FROM analytics.events
			), ranked AS (
				SELECT user_id, paid_amt, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at DESC) AS rn
				FROM raw_events
			)
			SELECT user_id, paid_amt FROM ranked WHERE rn = 1`,
			want: "WITH raw_events AS (SELECT user_id, CASE WHEN status = 'paid' THEN amount ELSE 0 END AS paid_amt, created_at FROM analytics.events), ranked AS (SELECT user_id, paid_amt, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at DESC NULLS FIRST) AS rn FROM raw_events) SELECT user_id, paid_amt FROM ranked WHERE rn = 1",
		},
		{
			name:   "vertica floating division to duckdb and postgres",
			source: "vertica",
			target: "duckdb",
			sql:    "SELECT 40 / 25, COALESCE(a, 0) FROM t",
			want:   "SELECT 40 / 25, COALESCE(a, 0) FROM t",
		},
		{
			name:   "vertica floating division to postgres",
			source: "vertica",
			target: "postgres",
			sql:    "SELECT 40 / 25",
			want:   "SELECT CAST(40 AS DOUBLE PRECISION) / 25",
		},
		{
			name:   "multi-statement script",
			source: "bigquery",
			target: "duckdb",
			sql:    "SELECT IFNULL(a, 1); SELECT IFNULL(b, 2);",
			want:   "SELECT COALESCE(a, 1); SELECT COALESCE(b, 2)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sharedSQLParser.Transpile(tc.sql, tc.source, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)

			gotStrict, err := sharedSQLParser.TranspileStrict(tc.sql, tc.source, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.want, gotStrict)
		})
	}

	t.Run("strict mode surfaces unsupported construct", func(t *testing.T) {
		t.Parallel()
		_, err := sharedSQLParser.TranspileStrict("SELECT SHA2('abc', 512)", "spark", "duckdb")
		require.Error(t, err)
	})

	t.Run("duckdb FreezeTimeForDuckDB normalizes UTC and freezes NOW and LOCAL forms", func(t *testing.T) {
		t.Parallel()
		frozen, err := sharedSQLParser.FreezeTimeForDuckDB("SELECT CURRENT_TIMESTAMP", "2024-01-01T12:00:00Z")
		require.NoError(t, err)
		require.Equal(t, "SELECT CAST('2024-01-01 12:00:00+00' AS TIMESTAMPTZ)", frozen)

		frozen, err = sharedSQLParser.FreezeTimeForDuckDB(
			"SELECT NOW(), get_current_timestamp(), TRANSACTION_TIMESTAMP(), LOCALTIMESTAMP, LOCALTIME, now(1)",
			"2024-01-01T14:00:00+02:00",
		)
		require.NoError(t, err)
		require.Equal(
			t,
			"SELECT CAST('2024-01-01 12:00:00+00' AS TIMESTAMPTZ), CAST('2024-01-01 12:00:00+00' AS TIMESTAMPTZ), CAST('2024-01-01 12:00:00+00' AS TIMESTAMPTZ), CAST('2024-01-01 12:00:00' AS TIMESTAMP), CAST('12:00:00' AS TIME), NOW(1)",
			frozen,
		)
	})

	t.Run("errors on unknown dialect or invalid SQL", func(t *testing.T) {
		t.Parallel()
		_, err := sharedSQLParser.TranspileStrict("SELECT 1", "unknown_dialect", "duckdb")
		require.Error(t, err)

		_, err = sharedSQLParser.TranspileStrict("SELECT 1", "duckdb", "unknown_dialect")
		require.Error(t, err)

		_, err = sharedSQLParser.TranspileStrict("SELECT * FROM", "duckdb", "bigquery")
		require.Error(t, err)
	})
}
