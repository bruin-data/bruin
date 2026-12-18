package sqlengine_test

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/stretchr/testify/require"
)

func TestTranspileCrossDialect(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		read   string
		write  string
		sql    string
		expect string
	}{
		{
			name:   "bigquery bitwise precedence to postgres",
			read:   "bigquery",
			write:  "postgres",
			sql:    "SELECT 1 | 2 & 4, 3 & 4 >> 1",
			expect: "SELECT 1 | (2 & 4), 3 & (4 >> 1)",
		},
		{
			name:   "duckdb epoch_ms to bigquery",
			read:   "duckdb",
			write:  "bigquery",
			sql:    "SELECT EPOCH_MS(1618088028295)",
			expect: "SELECT TIMESTAMP_MILLIS(1618088028295)",
		},
		{
			name:   "duckdb strftime to bigquery",
			read:   "duckdb",
			write:  "bigquery",
			sql:    "SELECT STRFTIME(CAST('2024-01-15' AS DATE), '%Y-%m-%d')",
			expect: "SELECT FORMAT_DATE('%F', CAST('2024-01-15' AS DATE))",
		},
		{
			name:   "bigquery safe_cast and ifnull to duckdb",
			read:   "bigquery",
			write:  "duckdb",
			sql:    "SELECT IFNULL(SAFE_CAST(x AS INT64), 0) AS n FROM t",
			expect: "SELECT COALESCE(TRY_CAST(x AS BIGINT), 0) AS n FROM t",
		},
		{
			name:   "bigquery numeric preserves scale 9 in duckdb",
			read:   "bigquery",
			write:  "duckdb",
			sql:    "SELECT CAST(x AS NUMERIC) AS amt FROM t",
			expect: "SELECT CAST(x AS DECIMAL(38, 9)) AS amt FROM t",
		},
		{
			name:   "bigquery date_trunc and date_add to duckdb",
			read:   "bigquery",
			write:  "duckdb",
			sql:    "SELECT DATE_TRUNC(d, MONTH) AS m, DATE_ADD(d, INTERVAL 7 DAY) AS next_week FROM t",
			expect: "SELECT DATE_TRUNC('MONTH', d) AS m, d + INTERVAL '7' DAY AS next_week FROM t",
		},
		{
			name:   "snowflake qualify and iff to duckdb",
			read:   "snowflake",
			write:  "duckdb",
			sql:    "SELECT id, IFF(amount > 0, 'pos', 'neg') AS sign FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at DESC) = 1",
			expect: "SELECT id, CASE WHEN amount > 0 THEN 'pos' ELSE 'neg' END AS sign FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at DESC NULLS FIRST) = 1",
		},
		{
			name:   "postgres distinct on and ilike to duckdb",
			read:   "postgres",
			write:  "duckdb",
			sql:    "SELECT DISTINCT ON (user_id) user_id, email FROM users WHERE email ILIKE '%@example.com' ORDER BY user_id, updated_at DESC",
			expect: "SELECT DISTINCT ON (user_id) user_id, email FROM users WHERE email ILIKE '%@example.com' ORDER BY user_id, updated_at DESC NULLS FIRST",
		},
		{
			name:   "tsql top and isnull to duckdb",
			read:   "tsql",
			write:  "duckdb",
			sql:    "SELECT TOP 5 ISNULL(name, 'unknown') AS name, LEN(name) AS name_len FROM dbo.users ORDER BY id",
			expect: "SELECT COALESCE(name, 'unknown') AS name, LENGTH(RTRIM(CAST(name AS TEXT), ' ')) AS name_len FROM dbo.users ORDER BY id NULLS FIRST LIMIT 5",
		},
		{
			name:   "postgres integer division preserves truncation in duckdb",
			read:   "postgres",
			write:  "duckdb",
			sql:    "SELECT CAST(7 AS INTEGER) / CAST(2 AS INTEGER) AS q, CAST(7 AS INTEGER) / CAST(2 AS DOUBLE PRECISION) AS f",
			expect: "SELECT CAST(7 AS INT) // CAST(2 AS INT) AS q, CAST(7 AS INT) / CAST(2 AS DOUBLE) AS f",
		},
		{
			name:   "spark nested ctes and window functions to bigquery",
			read:   "spark",
			write:  "bigquery",
			sql:    "WITH base AS (SELECT user_id, amount, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts DESC) AS rn FROM events WHERE status = 'ok'), latest AS (SELECT user_id, amount FROM base WHERE rn = 1) SELECT u.id, COALESCE(l.amount, 0) AS amt FROM users u LEFT JOIN latest l ON u.id = l.user_id",
			expect: "WITH base AS (SELECT user_id, amount, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts DESC) AS rn FROM events WHERE status = 'ok'), latest AS (SELECT user_id, amount FROM base WHERE rn = 1) SELECT u.id, COALESCE(l.amount, 0) AS amt FROM users AS u LEFT JOIN latest AS l ON u.id = l.user_id",
		},
		{
			name:   "clickhouse to duckdb",
			read:   "clickhouse",
			write:  "duckdb",
			sql:    "SELECT toStartOfMonth(created_at) AS m, countIf(status = 'paid') AS paid_cnt FROM orders GROUP BY m",
			expect: "SELECT DATE_TRUNC('MONTH', created_at) AS m, COUNT(*) FILTER(WHERE status = 'paid') AS paid_cnt FROM orders GROUP BY m",
		},
		{
			name:   "mysql backticks and ifnull to postgres",
			read:   "mysql",
			write:  "postgres",
			sql:    "SELECT `id`, IFNULL(`amount`, 0) AS `amt` FROM `orders` LIMIT 10",
			expect: `SELECT "id", COALESCE("amount", 0) AS "amt" FROM "orders" LIMIT 10`,
		},
		{
			name:   "trino approx_distinct and try_cast to duckdb",
			read:   "trino",
			write:  "duckdb",
			sql:    "SELECT APPROX_DISTINCT(user_id) AS approx_users, TRY_CAST(raw_amt AS DOUBLE) AS amt FROM events GROUP BY 2",
			expect: "SELECT APPROX_COUNT_DISTINCT(user_id) AS approx_users, TRY_CAST(raw_amt AS DOUBLE) AS amt FROM events GROUP BY 2",
		},
		{
			name:   "vertica floating division preserved in duckdb and cast in postgres",
			read:   "vertica",
			write:  "duckdb",
			sql:    "SELECT 40 / 25 AS q",
			expect: "SELECT 40 / 25 AS q",
		},
		{
			name:   "vertica floating division casts numerator in postgres",
			read:   "vertica",
			write:  "postgres",
			sql:    "SELECT 40 / 25 AS q",
			expect: "SELECT CAST(40 AS DOUBLE PRECISION) / 25 AS q",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sqlengine.Transpile(tc.sql, tc.read, tc.write, nil)
			require.NoError(t, err)
			require.Equal(t, []string{tc.expect}, got)
		})
	}
}

func TestTranspileMultipleStatementsAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("multiple statements skip trailing semicolon", func(t *testing.T) {
		t.Parallel()
		got, err := sqlengine.Transpile("SELECT 1; SELECT IFNULL(a, 0) FROM t;", "bigquery", "duckdb", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"SELECT 1", "SELECT COALESCE(a, 0) FROM t"}, got)
	})

	t.Run("empty query returns empty slice", func(t *testing.T) {
		t.Parallel()
		got, err := sqlengine.Transpile("  ; ", "duckdb", "bigquery", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("strict unsupported level raises error", func(t *testing.T) {
		t.Parallel()
		for _, level := range []sqlengine.ErrorLevel{sqlengine.ErrorLevelRaise, sqlengine.ErrorLevelImmediate} {
			lvl := level
			opts := &sqlengine.TranspileOptions{Generate: &sqlengine.GenerateOptions{UnsupportedLevel: &lvl}}
			_, err := sqlengine.Transpile("SELECT SHA2('abc', 512)", "spark", "duckdb", opts)
			require.Error(t, err)

			// Trino DOUBLE / 0 preserves IEEE +Inf.
			gotTrino, err := sqlengine.Transpile("SELECT CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)", "trino", "duckdb", opts)
			require.NoError(t, err)
			require.Equal(t, []string{"SELECT CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)"}, gotTrino)

			// Postgres window function ROW_NUMBER() OVER () / 2 and chained integer division resolve to //.
			gotWin, err := sqlengine.Transpile("SELECT ROW_NUMBER() OVER () / 2", "postgres", "duckdb", opts)
			require.NoError(t, err)
			require.Equal(t, []string{"SELECT ROW_NUMBER() OVER () // 2"}, gotWin)

			got, err := sqlengine.Transpile("SELECT 9 / 2 / 2", "postgres", "duckdb", opts)
			require.NoError(t, err)
			require.Equal(t, []string{"SELECT 9 // 2 // 2"}, got)
		}
	})

	t.Run("unknown source or target dialect fails", func(t *testing.T) {
		t.Parallel()
		_, err := sqlengine.Transpile("SELECT 1", "not_a_dialect", "duckdb", nil)
		require.Error(t, err)

		_, err = sqlengine.Transpile("SELECT 1", "duckdb", "not_a_dialect", nil)
		require.Error(t, err)
	})

	t.Run("malformed sql fails", func(t *testing.T) {
		t.Parallel()
		_, err := sqlengine.Transpile("SELECT * FROM", "duckdb", "bigquery", nil)
		require.Error(t, err)
	})
}

// TestTranspileToDuckDBSourceSemantics pins the rewrites and strict rejections
// for constructs whose DuckDB counterparts number, round, or fail differently.
func TestTranspileToDuckDBSourceSemantics(t *testing.T) {
	t.Parallel()

	raise := sqlengine.ErrorLevelRaise
	opts := &sqlengine.TranspileOptions{Generate: &sqlengine.GenerateOptions{UnsupportedLevel: &raise}}

	rewrites := []struct {
		name, read, sql, expect string
	}{
		{"bigquery dayofweek is one-based", "bigquery", "SELECT EXTRACT(DAYOFWEEK FROM d) * 2 FROM t", "SELECT (DAYOFWEEK(d) + 1) * 2 FROM t"},
		{"bigquery isoweek is duckdb week", "bigquery", "SELECT EXTRACT(ISOWEEK FROM d) FROM t", "SELECT EXTRACT(WEEK FROM d) FROM t"},
		{"mysql dayofweek and weekday", "mysql", "SELECT DAYOFWEEK(d), WEEKDAY(d), WEEK(d, 3) FROM t", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1), (ISODOW(CAST(d AS DATE)) - 1), WEEK(CAST(d AS DATE)) FROM t"},
		{"mysql yearweek mode 3 is duckdb yearweek", "mysql", "SELECT YEARWEEK(d, 3) FROM t", "SELECT YEARWEEK(CAST(d AS DATE)) FROM t"},
		{"databricks day of week forms", "databricks", "SELECT dayofweek(d), weekday(d), extract(dow FROM d), date_part('dow', d) FROM t", "SELECT (DAYOFWEEK(CAST(d AS DATE)) + 1), (ISODOW(CAST(d AS DATE)) - 1), (DAYOFWEEK(d) + 1), (DAYOFWEEK(d) + 1) FROM t"},
		{"trino extract dow is iso", "trino", "SELECT EXTRACT(DOW FROM d) FROM t", "SELECT ISODOW(d) FROM t"},
		{"clickhouse dayofweek is iso", "clickhouse", "SELECT DAYOFWEEK(d) FROM t", "SELECT ISODOW(d) FROM t"},
		{"snowflake dayofweek unchanged", "snowflake", "SELECT DAYOFWEEK(d), EXTRACT(DAYOFWEEK FROM d) FROM t", "SELECT DAYOFWEEK(d), EXTRACT(DAYOFWEEK FROM d) FROM t"},
		{"postgres dow unchanged", "postgres", "SELECT EXTRACT(DOW FROM d) FROM t", "SELECT EXTRACT(DAYOFWEEK FROM d) FROM t"},
		{"tsql fractional to int truncates", "tsql", "WITH t AS (SELECT '7' AS x) SELECT CAST(2.7 AS INT), CONVERT(INT, 2.7), CAST(CAST(x AS FLOAT) AS BIGINT), CAST(x AS INT), CAST(2.7 AS DECIMAL(5, 2)) FROM t", "WITH t AS (SELECT '7' AS x) SELECT CAST(TRUNC(2.7) AS INT), CAST(TRUNC(2.7) AS INT), CAST(TRUNC(CAST(x AS DOUBLE)) AS BIGINT), CAST(x AS INT), CAST(2.7 AS DECIMAL(5, 2)) FROM t"},
		{"tsql convert raises, try_convert does not", "tsql", "WITH t AS (SELECT '7' AS s) SELECT CONVERT(INT, s), TRY_CONVERT(INT, s) FROM t", "WITH t AS (SELECT '7' AS s) SELECT CAST(s AS INT), TRY_CAST(s AS INT) FROM t"},
		{"tsql fractional function results truncate", "tsql", "WITH t AS (SELECT CAST(2.7 AS FLOAT) AS v, CAST(-2.7 AS DECIMAL(5, 1)) AS d) SELECT CAST(ABS(d) AS INT), CAST(ROUND(d, 1) AS INT), CAST(POWER(v, 1) AS INT), CAST(SQRT(7.29) AS INT), CAST((SELECT MAX(v) FROM t) AS INT), CAST(LAG(v, 0) OVER (ORDER BY v) AS INT) FROM t", "WITH t AS (SELECT CAST(2.7 AS DOUBLE) AS v, CAST(-2.7 AS DECIMAL(5, 1)) AS d) SELECT CAST(TRUNC(ABS(d)) AS INT), CAST(TRUNC(ROUND(d, 1)) AS INT), CAST(TRUNC(POWER(v, 1)) AS INT), CAST(TRUNC(SQRT(7.29)) AS INT), CAST(TRUNC((SELECT MAX(v) FROM t)) AS INT), CAST(TRUNC(LAG(v, 0) OVER (ORDER BY v NULLS FIRST)) AS INT) FROM t"},
		{"tsql values column fractional to int truncates", "tsql", "SELECT CAST(x.v AS INT) FROM (VALUES (2.7)) x(v)", "SELECT CAST(TRUNC(x.v) AS INT) FROM (VALUES (2.7)) AS x(v)"},
		{"tsql cte column fractional to int truncates", "tsql", "WITH c AS (SELECT CAST(2.7 AS FLOAT) AS f) SELECT CAST(f AS INT) FROM c", "WITH c AS (SELECT CAST(2.7 AS DOUBLE) AS f) SELECT CAST(TRUNC(f) AS INT) FROM c"},
		{"clickhouse fractional to int truncates", "clickhouse", "SELECT CAST(2.7 AS Int32)", "SELECT CAST(TRUNC(2.7) AS INT)"},
		{"bigquery substr clamps start", "bigquery", "SELECT SUBSTR(s, 0, 2), SUBSTR(s, 2, 2), SUBSTR(s, n) FROM t", "SELECT SUBSTRING(s, 1, 2), SUBSTRING(s, 2, 2), SUBSTRING(s, CASE WHEN n = 0 OR n < -LENGTH(s) THEN 1 ELSE n END) FROM t"},
		{"mysql division by zero is null", "mysql", "SELECT x / y, x / 2 FROM t", "SELECT x / NULLIF(y, 0), x / 2 FROM t"},
		{"clickhouse division by zero stays inf", "clickhouse", "SELECT x / y FROM t", "SELECT x / y FROM t"},
		{"databricks function results to int truncate", "databricks", "WITH s AS (SELECT CAST(2.7 AS DOUBLE) AS f) SELECT CAST(greatest(f, 1) AS INT), CAST(f % 10 AS INT), CAST(percentile(f, 0.5) AS INT) FROM s", "WITH s AS (SELECT CAST(2.7 AS DOUBLE) AS f) SELECT CAST(TRUNC(GREATEST(f, 1)) AS INT), CAST(TRUNC(f % 10) AS INT), CAST(TRUNC(QUANTILE_CONT(f, 0.5)) AS INT) FROM s"},
		{"tsql apply columns are typed", "tsql", "WITH o AS (SELECT 1 AS id, CAST(2.7 AS FLOAT) AS amt) SELECT CAST(x.amt AS INT) FROM t OUTER APPLY (SELECT TOP 1 o.amt FROM o WHERE o.id = t.id) x CROSS APPLY (SELECT o.amt FROM o) y", "WITH o AS (SELECT 1 AS id, CAST(2.7 AS DOUBLE) AS amt) SELECT CAST(TRUNC(x.amt) AS INT) FROM t LEFT JOIN LATERAL (SELECT o.amt FROM o WHERE o.id = t.id LIMIT 1) AS x ON TRUE CROSS JOIN LATERAL (SELECT o.amt FROM o) AS y"},
		{"databricks lateral subquery columns are typed", "databricks", "WITH o AS (SELECT CAST(2.7 AS DOUBLE) AS amt) SELECT CAST(x.amt AS INT) FROM t, LATERAL (SELECT o.amt FROM o) x", "WITH o AS (SELECT CAST(2.7 AS DOUBLE) AS amt) SELECT CAST(TRUNC(x.amt) AS INT) FROM t CROSS JOIN LATERAL (SELECT o.amt FROM o) AS x"},
		{"int casts of known non-fractional operands are not wrapped", "databricks", "WITH t AS (SELECT 'x' AS s, CAST(1 AS BOOLEAN) AS b, 1 AS i, CAST('2024-01-01' AS DATE) AS d) SELECT CAST(s AS INT), CAST(upper(s) AS INT), CAST(b AS INT), CAST(TRUE AS INT), CAST(i > 0 AS INT), CAST(i AS BIGINT), CAST(NULL AS INT), CAST(d AS INT) FROM t", "WITH t AS (SELECT 'x' AS s, CAST(1 AS BOOLEAN) AS b, 1 AS i, CAST('2024-01-01' AS DATE) AS d) SELECT CAST(s AS INT), CAST(UPPER(s) AS INT), CAST(b AS INT), CAST(TRUE AS INT), CAST(i > 0 AS INT), CAST(i AS BIGINT), CAST(NULL AS INT), CAST(d AS INT) FROM t"},
		{"tsql convert to a string is not wrapped", "tsql", "WITH c AS (SELECT CONVERT(VARCHAR(8), d, 112) AS k FROM t) SELECT CAST(CONVERT(VARCHAR(8), d, 112) AS INT), CONVERT(INT, CONVERT(CHAR(8), d, 112)), CAST(TRY_CONVERT(VARCHAR(10), x) AS INT), CAST(ISNULL(CONVERT(VARCHAR(10), x), '0') AS INT), CAST(k AS INT) FROM c", "WITH c AS (SELECT CAST(STRFTIME(d, '%Y%m%d') AS TEXT(8)) AS k FROM t) SELECT CAST(CAST(STRFTIME(d, '%Y%m%d') AS TEXT(8)) AS INT), CAST(CAST(STRFTIME(d, '%Y%m%d') AS TEXT(8)) AS INT), CAST(TRY_CAST(x AS TEXT(10)) AS INT), CAST(COALESCE(CAST(x AS TEXT(10)), '0') AS INT), CAST(k AS INT) FROM c"},
		{"bigquery unnest of structs keeps its alias", "bigquery", "SELECT s.a, s FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) s", "SELECT s.a, s FROM (SELECT UNNEST([{'a': 1, 'b': 2}], max_depth => 2)) AS s"},
		{"bigquery unnest of structs with offset", "bigquery", "SELECT s.a, o FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) s WITH OFFSET o", "SELECT __bruin_unnest0.__bruin_elem_s.a, __bruin_unnest0.o FROM (SELECT UNNEST(__bruin_u.s), __bruin_u.o - 1 AS o, __bruin_u.s AS __bruin_elem_s FROM UNNEST([{'a': 1, 'b': 2}]) WITH ORDINALITY AS __bruin_u(s, o)) AS __bruin_unnest0"},
		{"clickhouse lowcardinality and datetime64", "clickhouse", "SELECT CAST(a AS LowCardinality(Nullable(String))), CAST(b AS DateTime64(3)), CAST(b AS DateTime64(9)), CAST(b AS DateTime64(3, 'UTC')), CAST(b AS DateTime('UTC')) FROM t", "SELECT CAST(a AS TEXT), CAST(b AS TIMESTAMP), CAST(b AS TIMESTAMP_NS), CAST(b AS TIMESTAMPTZ), CAST(b AS TIMESTAMPTZ) FROM t"},
		{"bigquery unnest offset is zero-based and its names are qualified", "bigquery", "SELECT line, i FROM t CROSS JOIN UNNEST(t.line) AS line WITH OFFSET AS i ORDER BY i", "SELECT __bruin_unnest0.line, __bruin_unnest0.i FROM t CROSS JOIN (SELECT __bruin_u.line AS line, __bruin_u.i - 1 AS i FROM UNNEST(t.line) WITH ORDINALITY AS __bruin_u(line, i)) AS __bruin_unnest0 ORDER BY __bruin_unnest0.i NULLS FIRST"},
		{"bigquery unnest struct field", "bigquery", "SELECT item.price FROM t, UNNEST(t.items) AS item", "SELECT __bruin_unnest0.item.price FROM t CROSS JOIN UNNEST(t.items) AS __bruin_unnest0(item)"},
		{"bigquery array_agg and string_agg limit", "bigquery", "SELECT ARRAY_AGG(v ORDER BY o DESC LIMIT 1)[OFFSET(0)], STRING_AGG(v, '|' ORDER BY o LIMIT 2) FROM t", "SELECT CASE WHEN 0 >= ARRAY_LENGTH(LIST_SLICE(ARRAY_AGG(v ORDER BY o DESC), 1, 1)) THEN ERROR('Array index is out of bounds') ELSE LIST_SLICE(ARRAY_AGG(v ORDER BY o DESC), 1, 1)[1] END, ARRAY_TO_STRING(LIST_SLICE(ARRAY_AGG(v ORDER BY o NULLS FIRST) FILTER(WHERE NOT v IS NULL), 1, 2), '|') FROM t"},
		{"bigquery offset subscripts are one-based and bounds-checked in duckdb", "bigquery", "SELECT arr[OFFSET(i)], arr[SAFE_OFFSET(i + 1)], arr[ORDINAL(i)], arr[SAFE_ORDINAL(i)], arr[OFFSET(0)], arr[SAFE_OFFSET(2)], arr[SAFE_OFFSET(-2)], arr[i] FROM t", "SELECT CASE WHEN i < 0 OR i >= ARRAY_LENGTH(arr) THEN ERROR('Array index is out of bounds') ELSE arr[i + 1] END, CASE WHEN i + 1 < 0 THEN NULL ELSE arr[i + 1 + 1] END, CASE WHEN i < 1 OR i > ARRAY_LENGTH(arr) THEN ERROR('Array index is out of bounds') ELSE arr[i] END, CASE WHEN i < 1 THEN NULL ELSE arr[i] END, CASE WHEN 0 >= ARRAY_LENGTH(arr) THEN ERROR('Array index is out of bounds') ELSE arr[1] END, arr[3], CASE WHEN -2 < 0 THEN NULL ELSE arr[-1] END, arr[i] FROM t"},
		{"bigquery integer subscript of a known array is shifted", "bigquery", "WITH t AS (SELECT CAST('[1]' AS ARRAY<INT64>) AS arr, CAST(0 AS INT64) AS i, JSON '[1]' AS j) SELECT arr[i], arr[ARRAY_LENGTH(arr) - 1], j[i], j['k'] FROM t", "WITH t AS (SELECT CAST('[1]' AS BIGINT[]) AS arr, CAST(0 AS BIGINT) AS i, JSON('[1]') AS j) SELECT CASE WHEN i < 0 OR i >= ARRAY_LENGTH(arr) THEN ERROR('Array index is out of bounds') ELSE arr[i + 1] END, CASE WHEN ARRAY_LENGTH(arr) - 1 < 0 OR ARRAY_LENGTH(arr) - 1 >= ARRAY_LENGTH(arr) THEN ERROR('Array index is out of bounds') ELSE arr[(ARRAY_LENGTH(arr) - 1) + 1] END, j[i], j['k'] FROM t"},
		{"bigquery bounds-checked subscript keeps its date type", "bigquery", "SELECT DATE_TRUNC(d[OFFSET(0)], WEEK) FROM (SELECT [DATE '2024-06-02'] AS d)", "SELECT CAST(DATE_TRUNC('WEEK', CASE WHEN 0 >= ARRAY_LENGTH(d) THEN ERROR('Array index is out of bounds') ELSE d[1] END + INTERVAL '1' DAY) + INTERVAL '-1' DAY AS DATE) FROM (SELECT [CAST('2024-06-02' AS DATE)] AS d)"},
		{"clickhouse day of week modes", "clickhouse", "SELECT DAYOFWEEK(d), toDayOfWeek(d), toDayOfWeek(d, 1), toDayOfWeek(d, 2), toDayOfWeek(d, 3) FROM t", "SELECT ISODOW(d), ISODOW(d), (ISODOW(d) - 1), DAYOFWEEK(d), (DAYOFWEEK(d) + 1) FROM t"},
		{"division by zero fails where the source fails", "postgres", "SELECT a / b, a % b, a / 2, a / CAST(2 AS INT) FROM t", "SELECT a / CASE WHEN b = 0 AND NOT a IS NULL THEN ERROR('division by zero') ELSE b END, a % CASE WHEN b = 0 AND NOT a IS NULL THEN ERROR('division by zero') ELSE b END, a / 2, a / CAST(2 AS INT) FROM t"},
		{"bigquery DIV by zero fails", "bigquery", "SELECT DIV(a, b) FROM t", "SELECT a // CASE WHEN b = 0 AND NOT a IS NULL THEN ERROR('division by zero') ELSE b END FROM t"},
		{"mysql division by zero stays null", "mysql", "SELECT a / b, a % b FROM t", "SELECT a / NULLIF(b, 0), a % b FROM t"},
		{"trino double division by zero stays IEEE", "trino", "WITH t AS (SELECT CAST(1 AS DOUBLE) AS d, 1 AS i, 0 AS z) SELECT d / z, i % z FROM t", "WITH t AS (SELECT CAST(1 AS DOUBLE) AS d, 1 AS i, 0 AS z) SELECT d / z, i % CASE WHEN z = 0 AND NOT i IS NULL THEN ERROR('division by zero') ELSE z END FROM t"},
		{"bigquery unnest of structs with offset exposes fields to star", "bigquery", "SELECT *, s, s.* FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS s WITH OFFSET AS o", "SELECT * EXCLUDE (__bruin_unnest0.__bruin_elem_s), __bruin_unnest0.__bruin_elem_s AS s, __bruin_unnest0.* EXCLUDE (__bruin_unnest0.__bruin_elem_s, __bruin_unnest0.o) FROM (SELECT UNNEST(__bruin_u.s), __bruin_u.o - 1 AS o, __bruin_u.s AS __bruin_elem_s FROM UNNEST([{'a': 1, 'b': 2}]) WITH ORDINALITY AS __bruin_u(s, o)) AS __bruin_unnest0"},
		{"spark array subscript is shifted, map key is not", "spark", "WITH t AS (SELECT array(1, 2) AS arr, 0 AS i, CAST(map(0, 'a') AS MAP<INT, STRING>) AS m) SELECT arr[i], m[i], m['k'], element_at(arr, i), arr[x] FROM t", "WITH t AS (SELECT [1, 2] AS arr, 0 AS i, TRY_CAST(MAP([0], ['a']) AS MAP(INT, TEXT)) AS m) SELECT arr[i + 1], m[i], m['k'], arr[i], arr[x] FROM t"},
		{"snowflake array subscript is shifted, variant path is not", "snowflake", "WITH t AS (SELECT ARRAY_CONSTRUCT(1, 2) AS arr, CAST(0 AS INTEGER) AS i) SELECT arr[i], v:a[i], obj['k'], u[i] FROM t", "WITH t AS (SELECT [1, 2] AS arr, CAST(0 AS INT) AS i) SELECT arr[i + 1], (v -> '$.a')[i], obj['k'], u[i] FROM t"},
		{"one-based subscripts are unchanged", "postgres", "SELECT arr[i], arr[1] FROM (SELECT ARRAY[1, 2] AS arr, 1 AS i) AS t", "SELECT arr[i], arr[1] FROM (SELECT [1, 2] AS arr, 1 AS i) AS t"},
		{"tsql float is double", "tsql", "SELECT CAST(x AS FLOAT), CAST(x AS FLOAT(24)), CAST(x AS FLOAT(53)) FROM t", "SELECT CAST(x AS DOUBLE), CAST(x AS REAL), CAST(x AS DOUBLE) FROM t"},
	}
	for _, tc := range rewrites {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := sqlengine.Transpile(tc.sql, tc.read, "duckdb", opts)
			require.NoError(t, err)
			require.Equal(t, []string{tc.expect}, got)
		})
	}

	rejections := []struct {
		read, sql string
	}{
		{"bigquery", "SELECT EXTRACT(WEEK FROM d) FROM t"},
		{"bigquery", "SELECT EXTRACT(WEEK(MONDAY) FROM d) FROM t"},
		{"mysql", "SELECT WEEK(d) FROM t"},
		{"mysql", "SELECT EXTRACT(WEEK FROM d) FROM t"},
		{"mysql", "SELECT YEARWEEK(d) FROM t"},
		{"mysql", "SELECT YEARWEEK(d, 1) FROM t"},
		{"tsql", "SELECT DATEPART(weekday, d) FROM t"},
		{"tsql", "SELECT DATEPART(dw, d) FROM t"},
		{"tsql", "SELECT DATEPART(week, d) FROM t"},
		{"tsql", "SELECT DATEPART(wk, d) FROM t"},
		{"tsql", "SELECT DATEDIFF(week, a, b) FROM t"},
		{"fabric", "SELECT DATEDIFF(wk, a, b) FROM t"},
		{"tsql", "SELECT DATETRUNC(week, d) FROM t"},
	}
	for _, tc := range rejections {
		t.Run("rejects "+tc.read+" "+tc.sql, func(t *testing.T) {
			t.Parallel()
			_, err := sqlengine.Transpile(tc.sql, tc.read, "duckdb", opts)
			require.ErrorContains(t, err, "unsupported expression")

			// Non-strict transpilation keeps the best-effort output.
			_, err = sqlengine.Transpile(tc.sql, tc.read, "duckdb", nil)
			require.NoError(t, err)
		})
	}
}

// DuckDB binds &, |, <<, >> and prefix ~ looser than arithmetic, so bitwise operations that the
// source spells as functions (or T-SQL's tightest-binding ~) are parenthesized as operands.
func TestTranspileParenthesizesBitwiseOperands(t *testing.T) {
	t.Parallel()

	raise := sqlengine.ErrorLevelRaise
	opts := &sqlengine.TranspileOptions{Generate: &sqlengine.GenerateOptions{UnsupportedLevel: &raise}}
	cases := []struct {
		read   string
		sql    string
		expect string
	}{
		{
			read:   "bigquery",
			sql:    "SELECT 1 | 2 & 4",
			expect: "SELECT 1 | (2 & 4)",
		},
		{
			read: "trino",
			sql: "SELECT bitwise_and(a, b) / 2 AS q, bitwise_not(a) / 2 AS n, bitwise_and(a, b) * 2 AS m, bitwise_or(a, b) / c AS d, " +
				"bitwise_and(a, bitwise_or(a, b)) AS nested, bitwise_not(bitwise_xor(a, b)) AS x, bitwise_and(a, b) AS plain, abs(bitwise_or(a, b)) AS f " +
				"FROM (SELECT CAST(6 AS INTEGER) AS a, CAST(7 AS INTEGER) AS b, CAST(2 AS INTEGER) AS c) AS t",
			expect: "SELECT (a & b) // 2 AS q, (~a) // 2 AS n, (a & b) * 2 AS m, (a | b) // CASE WHEN c = 0 AND NOT (a | b) IS NULL THEN ERROR('division by zero') ELSE c END AS d, " +
				"a & (a | b) AS nested, ~(XOR(a, b)) AS x, a & b AS plain, ABS(a | b) AS f " +
				"FROM (SELECT CAST(6 AS INT) AS a, CAST(7 AS INT) AS b, CAST(2 AS INT) AS c) AS t",
		},
		{
			read:   "snowflake",
			sql:    "SELECT BITAND(a, b) * 2 AS m, -BITOR(a, b) AS n FROM t",
			expect: "SELECT (a & b) * 2 AS m, -(a | b) AS n FROM t",
		},
		{
			read:   "tsql",
			sql:    "SELECT ~a / 2 AS q, ~a + 1 AS p, ~CONVERT(INT, d) AS c FROM (SELECT CAST(6 AS INT) AS a, CAST(2.5 AS FLOAT) AS d) AS t",
			expect: "SELECT (~a) // 2 AS q, (~a) + 1 AS p, ~CAST(TRUNC(d) AS INT) AS c FROM (SELECT CAST(6 AS INT) AS a, CAST(2.5 AS DOUBLE) AS d) AS t",
		},
		{
			// PostgreSQL binds prefix ~ looser than arithmetic, like DuckDB: ~a + 1 is ~(a + 1).
			read:   "postgres",
			sql:    "SELECT ~a / 2 AS q, ~a + 1 AS p, ~(a + 1) AS e, ~a & b AS n FROM (SELECT CAST(6 AS INTEGER) AS a, CAST(7 AS INTEGER) AS b) AS t",
			expect: "SELECT ~a // 2 AS q, ~a + 1 AS p, ~(a + 1) AS e, ~a & b AS n FROM (SELECT CAST(6 AS INT) AS a, CAST(7 AS INT) AS b) AS t",
		},
		{
			read:   "redshift",
			sql:    "SELECT ~a * 2 AS m FROM t",
			expect: "SELECT ~a * 2 AS m FROM t",
		},
	}
	for _, tc := range cases {
		got, err := sqlengine.Transpile(tc.sql, tc.read, "duckdb", opts)
		require.NoError(t, err, tc.read)
		require.Equal(t, []string{tc.expect}, got, tc.read)
	}
}
