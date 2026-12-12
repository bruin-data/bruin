//go:build !bruin_no_duckdb

package unittest_test

import (
	"context"
	"testing"

	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/unittest"
	"github.com/stretchr/testify/require"
)

func TestBuildDuckDBQuery_DialectSemantics(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	client, err := duck.NewUnitTestClient()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	type semCase struct {
		name    string
		dialect string
		sql     string
		inputs  []pipeline.UnitTestInput
		schemas map[string][]pipeline.Column
		want    []map[string]interface{}
	}

	cases := []semCase{
		{
			name:    "postgres integer division, decimal precision, microsecond timestamp",
			dialect: "postgres",
			sql:     "SELECT CAST(7 AS INTEGER) / CAST(2 AS INTEGER) AS q, CAST('9007199254740993' AS DECIMAL(38, 0)) AS exact_dec, TIMESTAMP '2024-01-01 12:00:00.987654' AS ts",
			want:    []map[string]interface{}{{"q": 3, "exact_dec": "9007199254740993", "ts": "2024-01-01T12:00:00.987654Z"}},
		},
		{
			name:    "postgres cte and nested shadowing integer division",
			dialect: "postgres",
			sql:     "WITH t AS (SELECT 9 AS n), s AS (WITH t AS (SELECT 1.5 AS n) SELECT n FROM t) SELECT n / 2 / 2 AS q FROM t",
			want:    []map[string]interface{}{{"q": 2}},
		},
		{
			name:    "vertica integer operands keep floating division",
			dialect: "vertica",
			sql:     "SELECT 40 / 25 AS q",
			want:    []map[string]interface{}{{"q": 1.6}},
		},
		{
			name:    "mysql division by zero returns null",
			dialect: "mysql",
			sql:     "SELECT 10 / 0 AS a, 10 / 2 AS b",
			want:    []map[string]interface{}{{"a": nil, "b": 5}},
		},
		{
			name:    "tsql len trims trailing spaces and float is double",
			dialect: "tsql",
			sql:     "SELECT LEN('AB  ') AS trimmed_len, CAST(1234567.891 AS FLOAT) AS f, CAST(CAST(1234567.891 AS FLOAT(24)) AS FLOAT) AS f24",
			want:    []map[string]interface{}{{"trimmed_len": 2, "f": 1234567.891, "f24": 1234567.875}},
		},
		{
			name:    "tsql fractional cast truncates toward zero",
			dialect: "tsql",
			sql:     "WITH t AS (SELECT CAST(2.7 AS FLOAT) AS f) SELECT CAST(2.7 AS INT) AS a, CAST(-2.7 AS INT) AS b, CONVERT(INT, 2.7) AS c, CAST(f AS INT) AS d FROM t",
			want:    []map[string]interface{}{{"a": 2, "b": -2, "c": 2, "d": 2}},
		},
		{
			name:    "tsql cross apply and outer apply",
			dialect: "tsql",
			sql: `WITH t AS (SELECT 1 AS id UNION ALL SELECT 2), o AS (SELECT 1 AS id, CAST(2.7 AS FLOAT) AS amt)
				SELECT t.id, CAST(x.amt AS INT) AS v
				FROM t OUTER APPLY (SELECT TOP 1 o.amt FROM o WHERE o.id = t.id) x
				ORDER BY t.id`,
			want: []map[string]interface{}{{"id": 1, "v": 2}, {"id": 2, "v": nil}},
		},
		{
			name:    "bigquery regexp_extract, week sunday boundary, and TIME",
			dialect: "bigquery",
			sql: `SELECT
				COALESCE(REGEXP_EXTRACT('invalid', '@(.+)$'), 'unknown') AS no_match,
				REGEXP_EXTRACT('a@example.com', '@(.+)$') AS matched_domain,
				REGEXP_EXTRACT('a@', '@(.*)$') AS empty_match,
				CAST(DATE_TRUNC(DATE '2024-06-02', WEEK) AS STRING) AS sunday_week,
				CAST(DATE_TRUNC(TIMESTAMP '2024-06-02 12:00:00+00', WEEK) AS STRING) AS ts_sunday_week,
				DATE_TRUNC(TIMESTAMP '2024-06-02 01:00:00+00', WEEK, 'America/Los_Angeles') AS la_sunday_week,
				TIME '09:30:00' AS opens_at`,
			want: []map[string]interface{}{{
				"no_match":       "unknown",
				"matched_domain": "example.com",
				"empty_match":    "",
				"sunday_week":    "2024-06-02",
				"ts_sunday_week": "2024-06-02 00:00:00+00",
				"la_sunday_week": "2024-05-26T07:00:00Z",
				"opens_at":       "09:30:00",
			}},
		},
		{
			name:    "bigquery unnest with offset is zero-based",
			dialect: "bigquery",
			sql:     "WITH t AS (SELECT [10, 20] AS vals) SELECT v, idx FROM t CROSS JOIN UNNEST(t.vals) AS v WITH OFFSET AS idx ORDER BY idx",
			want:    []map[string]interface{}{{"v": 10, "idx": 0}, {"v": 20, "idx": 1}},
		},
		{
			name:    "bigquery array_agg and string_agg with limit",
			dialect: "bigquery",
			sql:     "WITH t AS (SELECT 'a' AS v, 1 AS o UNION ALL SELECT 'b', 2 UNION ALL SELECT 'c', 3) SELECT ARRAY_AGG(v ORDER BY o LIMIT 2)[OFFSET(1)] AS second_v, STRING_AGG(v, '|' ORDER BY o LIMIT 2) AS joined FROM t",
			want:    []map[string]interface{}{{"second_v": "b", "joined": "a|b"}},
		},
		{
			name:    "bigquery substr clamps start 0 and negative overflow",
			dialect: "bigquery",
			sql:     "SELECT SUBSTR('abc', 0, 2) AS z, SUBSTR('abc', -10, 2) AS neg",
			want:    []map[string]interface{}{{"z": "ab", "neg": "ab"}},
		},
		{
			name:    "day-of-week numbering matches source dialects",
			dialect: "bigquery",
			sql:     "SELECT EXTRACT(DAYOFWEEK FROM DATE '2024-05-12') AS sun, EXTRACT(ISOWEEK FROM DATE '2024-05-12') AS iw",
			want:    []map[string]interface{}{{"sun": 1, "iw": 19}},
		},
		{
			name:    "mysql dayofweek, weekday, and mode-3 week",
			dialect: "mysql",
			sql:     "SELECT DAYOFWEEK('2024-05-12') AS dow, WEEKDAY('2024-05-13') AS wd, WEEK('2024-05-12', 3) AS w, YEARWEEK('2024-05-12', 3) AS yw",
			want:    []map[string]interface{}{{"dow": 1, "wd": 0, "w": 19, "yw": 202419}},
		},
		{
			name:    "clickhouse lowcardinality, datetime64, and quantile interpolation",
			dialect: "clickhouse",
			sql:     "WITH t AS (SELECT 1 AS v UNION ALL SELECT 2) SELECT CAST('hi' AS LowCardinality(Nullable(String))) AS s, quantile(0.5)(v) AS med, DAYOFWEEK(CAST('2024-05-12' AS Date)) AS dow FROM t",
			want:    []map[string]interface{}{{"s": "hi", "med": 1.5, "dow": 7}},
		},
		{
			name:    "trino bitwise precedence with integer division",
			dialect: "trino",
			sql:     "WITH t AS (SELECT CAST(6 AS INTEGER) AS a, CAST(7 AS INTEGER) AS b) SELECT bitwise_and(a, b) / 2 AS q, bitwise_and(a, b) * 2 AS m FROM t",
			want:    []map[string]interface{}{{"q": 3, "m": 12}},
		},
		{
			name:    "bigquery 0-based and ordinal array subscripts",
			dialect: "bigquery",
			sql:     "SELECT id, arr[OFFSET(i)] AS o, arr[ORDINAL(i + 1)] AS ord, arr[i] AS bare, arr[OFFSET(0)] AS lit FROM ds.items ORDER BY id",
			inputs: []pipeline.UnitTestInput{{Asset: "ds.items", Rows: []map[string]interface{}{
				{"id": 1, "arr": []interface{}{10, 20, 30}, "i": 0},
				{"id": 2, "arr": []interface{}{10, 20, 30}, "i": 1},
			}}},
			schemas: map[string][]pipeline.Column{"ds.items": {{Name: "id", Type: "INT64"}, {Name: "arr", Type: "ARRAY<INT64>"}, {Name: "i", Type: "INT64"}}},
			want: []map[string]interface{}{
				{"id": 1, "o": 10, "ord": 10, "bare": 10, "lit": 10},
				{"id": 2, "o": 20, "ord": 20, "bare": 20, "lit": 10},
			},
		},
		{
			name:    "bigquery safe subscripts return null out of bounds",
			dialect: "bigquery",
			sql:     "WITH t AS (SELECT [10, 20, 30] AS arr) SELECT arr[SAFE_OFFSET(-2)] AS neg, arr[SAFE_OFFSET(3)] AS past, arr[SAFE_ORDINAL(0)] AS zero, arr[SAFE_OFFSET(2)] AS last FROM t",
			want:    []map[string]interface{}{{"neg": nil, "past": nil, "zero": nil, "last": 30}},
		},
		{
			name:    "bigquery bounds-checked subscript keeps its date type",
			dialect: "bigquery",
			sql:     "SELECT LENGTH(CAST(DATE_TRUNC([DATE '2024-06-02'][OFFSET(0)], WEEK) AS STRING)) AS wk_len, LENGTH(CAST(DATE_TRUNC([DATE '2024-06-05'][SAFE_OFFSET(0)], WEEK) AS STRING)) AS safe_wk_len",
			want:    []map[string]interface{}{{"wk_len": 10, "safe_wk_len": 10}},
		},
		{
			name:    "bigquery select star over unnest of structs with offset",
			dialect: "bigquery",
			sql:     "SELECT * FROM UNNEST([STRUCT(1 AS a, 2 AS b), STRUCT(3 AS a, 4 AS b)]) AS s WITH OFFSET AS o ORDER BY o",
			want:    []map[string]interface{}{{"a": 1, "b": 2, "o": 0}, {"a": 3, "b": 4, "o": 1}},
		},
		{
			name:    "bigquery struct star over unnest with offset keeps except and replace",
			dialect: "bigquery",
			sql:     "SELECT s.* EXCEPT (b), o FROM UNNEST([STRUCT(1 AS a, 2 AS b, 3 AS c)]) AS s WITH OFFSET AS o",
			want:    []map[string]interface{}{{"a": 1, "c": 3, "o": 0}},
		},
		{
			name:    "bigquery struct star replace over unnest with offset",
			dialect: "bigquery",
			sql:     "SELECT s.* REPLACE (s.a * 10 AS a) FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS s WITH OFFSET AS o",
			want:    []map[string]interface{}{{"a": 10, "b": 2}},
		},
		{
			name:    "snowflake array subscript shifted and object subscript preserved",
			dialect: "snowflake",
			sql:     "WITH s AS (SELECT id, i, ARRAY_CONSTRUCT(10, 20, 30) AS arr, OBJECT_CONSTRUCT('k', 'v') AS o FROM db.items) SELECT id, arr[i] AS a, arr[0] AS lit, o['k'] AS ok FROM s ORDER BY id",
			inputs: []pipeline.UnitTestInput{{Asset: "db.items", Rows: []map[string]interface{}{
				{"id": 1, "arr": []interface{}{10, 20, 30}, "i": 0},
				{"id": 2, "arr": []interface{}{10, 20, 30}, "i": 1},
			}}},
			schemas: map[string][]pipeline.Column{"db.items": {{Name: "id", Type: "INTEGER"}, {Name: "arr", Type: "VARCHAR"}, {Name: "i", Type: "INTEGER"}}},
			want: []map[string]interface{}{
				{"id": 1, "a": 10, "lit": 10, "ok": "v"},
				{"id": 2, "a": 20, "lit": 10, "ok": "v"},
			},
		},
		{
			name:    "doris 1-based array subscripts and element_at",
			dialect: "doris",
			sql:     "SELECT id, arr[j] AS a, arr[2] AS lit, element_at(arr, j) AS e FROM (SELECT id, arr, i + 1 AS j FROM db.items) s ORDER BY id",
			inputs: []pipeline.UnitTestInput{{Asset: "db.items", Rows: []map[string]interface{}{
				{"id": 1, "arr": []interface{}{10, 20, 30}, "i": 0},
				{"id": 2, "arr": []interface{}{10, 20, 30}, "i": 1},
			}}},
			schemas: map[string][]pipeline.Column{"db.items": {{Name: "id", Type: "INT"}, {Name: "arr", Type: "ARRAY<INT>"}, {Name: "i", Type: "INT"}}},
			want: []map[string]interface{}{
				{"id": 1, "a": 10, "lit": 20, "e": 10},
				{"id": 2, "a": 20, "lit": 20, "e": 20},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			test := pipeline.UnitTest{
				Inputs:   tc.inputs,
				Expected: pipeline.UnitTestExpected{Match: "exact", Rows: tc.want},
			}
			duckSQL, err := unittest.BuildDuckDBQuery(parser, tc.dialect, tc.sql, test, tc.schemas)
			require.NoError(t, err)
			res, err := client.SelectWithSchema(context.Background(), &query.Query{Query: duckSQL})
			require.NoError(t, err, "generated DuckDB SQL: %s", duckSQL)
			cmp := unittest.CompareResult(test.Expected, res.Columns, res.Rows)
			require.True(t, cmp.Passed, "%s\ngenerated DuckDB SQL: %s", cmp.Message, duckSQL)
		})
	}
}

func TestBuildDuckDBQuery_BigQueryOffsetOutOfBoundsFails(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	client, err := duck.NewUnitTestClient()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	for _, sql := range []string{
		"WITH t AS (SELECT [10, 20, 30] AS arr) SELECT arr[OFFSET(3)] AS v FROM t",
		"WITH t AS (SELECT [10, 20, 30] AS arr, -1 AS i) SELECT arr[OFFSET(i)] AS v FROM t",
		"WITH t AS (SELECT [10, 20, 30] AS arr) SELECT arr[ORDINAL(0)] AS v FROM t",
	} {
		duckSQL, err := unittest.BuildDuckDBQuery(parser, "bigquery", sql, pipeline.UnitTest{}, nil)
		require.NoError(t, err)
		_, err = client.SelectWithSchema(context.Background(), &query.Query{Query: duckSQL})
		require.ErrorContains(t, err, "out of bounds", "generated DuckDB SQL: %s", duckSQL)
	}
}

func TestBuildDuckDBQuery_DivisionByZeroFailsLikeTheSource(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	client, err := duck.NewUnitTestClient()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	run := func(dialect, sql string) ([][]interface{}, error) {
		duckSQL, err := unittest.BuildDuckDBQuery(parser, dialect, sql, pipeline.UnitTest{}, nil)
		require.NoError(t, err)
		res, err := client.SelectWithSchema(context.Background(), &query.Query{Query: duckSQL})
		if err != nil {
			return nil, err
		}
		return res.Rows, nil
	}

	for _, tc := range []struct{ dialect, sql string }{
		{"postgres", "WITH t AS (SELECT 1 AS a, 0 AS b) SELECT a / b AS q FROM t"},
		{"postgres", "WITH t AS (SELECT 1.5 AS a, 0 AS b) SELECT a / b AS q FROM t"},
		{"bigquery", "WITH t AS (SELECT 1 AS a, 0 AS b) SELECT DIV(a, b) AS q FROM t"},
		{"snowflake", "WITH t AS (SELECT 1 AS a, 0 AS b) SELECT a % b AS q FROM t"},
	} {
		_, err := run(tc.dialect, tc.sql)
		require.ErrorContains(t, err, "division by zero", "%s: %s", tc.dialect, tc.sql)
	}

	rows, err := run("mysql", "WITH t AS (SELECT 1 AS a, 0 AS b) SELECT a / b AS q FROM t")
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{nil}}, rows)

	rows, err = run("postgres", "WITH t AS (SELECT CAST(NULL AS INTEGER) AS a, 0 AS b) SELECT a / b AS q, a % b AS m FROM t")
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{nil, nil}}, rows)
}
