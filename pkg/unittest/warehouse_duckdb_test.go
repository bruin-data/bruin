//go:build !bruin_no_duckdb

package unittest_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/unittest"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestFixtureTimestampsAcrossTimezones(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	literals := []string{
		"2026-10-09T11:00:00Z",
		"2026-10-09T00:00:00Z",
		"2026-10-09T11:00:00+01:00",
		"2026-10-09T11:00:00.123456-04:00",
		"2026-01-09T11:00:00Z",
	}
	var rows strings.Builder
	want := make([]int64, len(literals))
	for i, literal := range literals {
		fmt.Fprintf(&rows, "          - {id: %d, seen_at: %s}\n", i, literal)
		stamp, err := time.Parse(time.RFC3339Nano, literal)
		require.NoError(t, err)
		want[i] = stamp.UnixMicro()
	}
	asset, err := pipeline.ConvertYamlToTask([]byte("name: result\ntype: duckdb.sql\nunit_tests:\n  - name: timestamps\n    inputs:\n      - asset: events\n        rows:\n" + rows.String()))
	require.NoError(t, err)

	for _, zone := range []string{"UTC", "Europe/London"} {
		t.Run(zone, func(t *testing.T) {
			t.Parallel()
			conn, err := duck.NewEphemeralConnection(duck.Config{Path: filepath.Join(t.TempDir(), "timestamps.duckdb")})
			require.NoError(t, err)
			for _, typ := range []string{"TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", ""} {
				t.Run(typ, func(t *testing.T) {
					t.Parallel()
					sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
						"SELECT current_setting('TimeZone'), epoch_us(CAST(seen_at AS TIMESTAMPTZ)) AS instant FROM events ORDER BY id", asset.UnitTests[0],
						map[string][]pipeline.Column{"events": {{Name: "seen_at", Type: typ}}})
					require.NoError(t, err)
					// Each query opens a connection, so set its timezone in the same batch.
					result, err := conn.QueryContext(context.Background(), fmt.Sprintf("SET TimeZone = '%s'; %s", zone, sql))
					require.NoError(t, err)
					var got []int64
					for result.Next() {
						var actualZone string
						var instant int64
						require.NoError(t, result.Scan(&actualZone, &instant))
						require.Equal(t, zone, actualZone)
						got = append(got, instant)
					}
					require.NoError(t, result.Err())
					require.NoError(t, result.Close())
					require.Equal(t, want, got)
				})
			}
		})
	}
}

// TestBuildDuckDBQuery_RunsOnDuckDB proves the CTE-injected, read-only query
// is semantically correct by executing it on DuckDB: the asset's reads are
// satisfied entirely by inline fixtures, and nothing but a SELECT is run.
func TestBuildDuckDBQuery_RunsOnDuckDB(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	defer parser.Close()

	run := func(t *testing.T, sql string) *query.QueryResult {
		t.Helper()
		dir := t.TempDir()
		client, err := duck.NewClient(duck.Config{Path: filepath.Join(dir, "ut.duckdb"), TimeZone: "UTC"})
		require.NoError(t, err)
		res, err := client.SelectWithSchema(context.Background(), &query.Query{Query: sql})
		require.NoError(t, err)
		return res
	}

	orders := pipeline.UnitTestInput{
		Asset: "analytics.orders",
		Rows: []map[string]interface{}{
			{"id": 1, "status": "paid", "amount": 100},
			{"id": 2, "status": "refunded", "amount": 999},
		},
	}

	t.Run("fixture CTE substitutes the real table", func(t *testing.T) {
		t.Parallel()
		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"SELECT CAST(SUM(amount) AS BIGINT) AS revenue FROM analytics.orders WHERE status = 'paid'",
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{orders}}, nil)
		require.NoError(t, err)

		res := run(t, sql)
		require.Len(t, res.Rows, 1)
		require.EqualValues(t, 100, res.Rows[0][0])
	})

	t.Run("Fabric fixture injection preserves unaliased CTE column casing", func(t *testing.T) {
		t.Parallel()
		input := pipeline.UnitTestInput{
			Asset: "dbo.DimAccount",
			Rows:  []map[string]interface{}{{"AccountDimId": 1, "RevenueType": "Management Fees"}},
		}
		queries := []string{
			"WITH a AS (SELECT AccountDimId FROM dbo.DimAccount) SELECT AccountDimId FROM a",
			"WITH a AS (SELECT d.AccountDimId FROM dbo.DimAccount AS d) SELECT a.AccountDimId FROM a",
		}

		for _, assetSQL := range queries {
			sql, err := unittest.BuildDuckDBQuery(parser, "fabric", assetSQL,
				pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{input}}, nil)
			require.NoError(t, err)
			require.Contains(t, sql, "AS AccountDimId")
			require.NotContains(t, sql, "AS accountdimid")
			require.NotContains(t, sql, "dbo.DimAccount")
		}
	})

	t.Run("unmocked upstream is an empty typed CTE so a LEFT JOIN yields only mocked rows", func(t *testing.T) {
		t.Parallel()
		schemas := map[string][]pipeline.Column{
			"analytics.dim": {{Name: "id", Type: "BIGINT"}, {Name: "label", Type: "VARCHAR"}},
		}
		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"SELECT o.id, d.label FROM analytics.orders o LEFT JOIN analytics.dim d ON d.id = o.id ORDER BY o.id",
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{orders}}, schemas)
		require.NoError(t, err)

		res := run(t, sql)
		// Both orders survive the LEFT JOIN; label is NULL because dim is empty.
		require.Len(t, res.Rows, 2)
		require.Nil(t, res.Rows[0][1])
	})

	t.Run("a named fixture supplies a shared input that the asset joins against", func(t *testing.T) {
		t.Parallel()
		// The currency lookup is a shared fixture; the test supplies only its own
		// orders. Resolving the fixture turns it into a second input, so the join
		// finds a matching rate.
		fixtures := []pipeline.Fixture{{
			Name:  "base_currency",
			Asset: "analytics.currency",
			Rows:  []map[string]interface{}{{"code": "USD", "rate": 2}},
		}}
		test := pipeline.UnitTest{
			Inputs: []pipeline.UnitTestInput{{
				Asset: "analytics.orders",
				Rows:  []map[string]interface{}{{"id": 1, "amount": 50, "code": "USD"}},
			}},
			Fixtures: []string{"base_currency"},
		}
		inputs, err := unittest.ResolveFixtures(fixtures, test)
		require.NoError(t, err)
		test.Inputs = inputs

		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"SELECT o.id, o.amount * c.rate AS converted FROM analytics.orders o "+
				"JOIN analytics.currency c ON c.code = o.code",
			test, nil)
		require.NoError(t, err)

		res := run(t, sql)
		require.Len(t, res.Rows, 1)
		require.EqualValues(t, 100, res.Rows[0][1])
	})

	t.Run("recursive CTE asset runs against fixtures", func(t *testing.T) {
		t.Parallel()
		// Wrapping a recursive query as SELECT * FROM (WITH RECURSIVE ...) is
		// rejected by some engines. We splice fixtures into the existing WITH and
		// rewrite the source table in place, so the recursive asset runs unchanged
		// as one statement.
		nodes := pipeline.UnitTestInput{
			Asset: "analytics.nodes",
			Rows: []map[string]interface{}{
				{"id": 1, "parent_id": nil, "name": "root"},
				{"id": 2, "parent_id": 1, "name": "child-a"},
				{"id": 3, "parent_id": 1, "name": "child-b"},
				{"id": 4, "parent_id": 2, "name": "grandchild"},
			},
		}
		schemas := map[string][]pipeline.Column{
			"analytics.nodes": {
				{Name: "id", Type: "BIGINT"},
				{Name: "parent_id", Type: "BIGINT"},
				{Name: "name", Type: "VARCHAR"},
			},
		}
		const assetSQL = "WITH RECURSIVE descendants AS (" +
			"SELECT id, parent_id, name FROM analytics.nodes WHERE parent_id IS NULL " +
			"UNION ALL " +
			"SELECT n.id, n.parent_id, n.name FROM analytics.nodes n JOIN descendants d ON n.parent_id = d.id" +
			") SELECT name FROM descendants ORDER BY id"

		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb", assetSQL,
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{nodes}}, schemas)
		require.NoError(t, err)
		require.Contains(t, strings.ToUpper(sql), "RECURSIVE", "the RECURSIVE keyword must survive the rewrite")

		res := run(t, sql)
		// The whole tree is reachable from the single root, so all four rows return.
		require.Len(t, res.Rows, 4)
	})

	t.Run("a materialization:none asset (CREATE VIEW AS SELECT) tests its inner SELECT", func(t *testing.T) {
		t.Parallel()
		// The asset body is full DDL. The builder reduces it to the inner SELECT,
		// so the test runs read-only against the fixture and never creates a view.
		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"CREATE OR REPLACE VIEW analytics.revenue AS "+
				"SELECT status, SUM(amount) AS revenue FROM analytics.orders WHERE status = 'paid' GROUP BY status",
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{orders}}, nil)
		require.NoError(t, err)

		res := run(t, sql)
		require.Len(t, res.Rows, 1)
		require.EqualValues(t, 100, res.Rows[0][1])
	})

	t.Run("an incremental SELECT reading its own target table tests the read logic", func(t *testing.T) {
		t.Parallel()
		// An incremental asset's SQL is a SELECT that often reads {{ this }} (the
		// target) for the high-water mark; after rendering, that target is just
		// another table the test mocks as an input. No materialization is run —
		// only the SELECT logic is exercised, read-only.
		incomingOrders := pipeline.UnitTestInput{
			Asset: "analytics.orders",
			Rows: []map[string]interface{}{
				{"id": 1, "amount": 10},
				{"id": 2, "amount": 20},
				{"id": 3, "amount": 30},
			},
		}
		priorState := pipeline.UnitTestInput{
			Asset: "analytics.revenue",
			Rows:  []map[string]interface{}{{"id": 1, "amount": 10}},
		}
		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"SELECT id, amount FROM analytics.orders "+
				"WHERE id > (SELECT COALESCE(MAX(id), 0) FROM analytics.revenue) ORDER BY id",
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{incomingOrders, priorState}}, nil)
		require.NoError(t, err)

		res := run(t, sql)
		// Only rows newer than the prior max id (1) are selected: ids 2 and 3.
		require.Len(t, res.Rows, 2)
		require.EqualValues(t, 2, res.Rows[0][0])
		require.EqualValues(t, 3, res.Rows[1][0])
	})

	t.Run("a write asset (DELETE) is rejected before any query is produced", func(t *testing.T) {
		t.Parallel()
		// The read-only guarantee: a write statement can never be turned into a
		// runnable query, so it never reaches the connection.
		_, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"DELETE FROM analytics.orders WHERE status = 'refunded'",
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{orders}}, nil)
		require.Error(t, err)
	})

	t.Run("a CTE-level query returns an intermediate CTE's rows against fixtures", func(t *testing.T) {
		t.Parallel()
		// The model filters paid orders into a CTE, then aggregates. The CTE
		// query asserts that intermediate step rather than the final SUM.
		const assetSQL = "WITH paid AS (SELECT id, amount FROM analytics.orders WHERE status = 'paid') " +
			"SELECT SUM(amount) AS revenue FROM paid"
		base, err := unittest.BuildDuckDBQuery(parser, "duckdb", assetSQL,
			pipeline.UnitTest{Inputs: []pipeline.UnitTestInput{orders}}, nil)
		require.NoError(t, err)
		sql, err := parser.SelectFromCTE(base, "duckdb", "paid")
		require.NoError(t, err)

		res := run(t, sql)
		require.Len(t, res.Rows, 1) // only the paid order survives the CTE filter
		require.EqualValues(t, 1, res.Rows[0][0])
	})

	t.Run("execution_time freezes CURRENT_TIMESTAMP to a fixed value", func(t *testing.T) {
		t.Parallel()
		sql, err := unittest.BuildDuckDBQuery(parser, "duckdb",
			"SELECT CAST(CURRENT_TIMESTAMP AS VARCHAR) AS ts",
			pipeline.UnitTest{ExecutionTime: "2023-01-01 12:05:03"}, nil)
		require.NoError(t, err)

		res := run(t, sql)
		require.Len(t, res.Rows, 1)
		require.Contains(t, fmt.Sprint(res.Rows[0][0]), "2023-01-01 12:05:03")
	})
}

func TestBuildDuckDBQuery_CrossDialectExecution(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	require.NoError(t, parser.Start())
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	client, err := duck.NewUnitTestClient()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	runAndCheck := func(t *testing.T, dialect, assetSQL string, test pipeline.UnitTest, schemas map[string][]pipeline.Column) {
		t.Helper()
		duckSQL, err := unittest.BuildDuckDBQuery(parser, dialect, assetSQL, test, schemas)
		require.NoError(t, err)

		res, err := client.SelectWithSchema(context.Background(), &query.Query{Query: duckSQL})
		require.NoError(t, err, "generated DuckDB SQL: %s", duckSQL)
		cmp := unittest.CompareResult(test.Expected, res.Columns, res.Rows)
		require.True(t, cmp.Passed, "%s\ngenerated DuckDB SQL: %s", cmp.Message, duckSQL)
	}

	t.Run("bigquery nested ctes safe_cast date_trunc numeric and parse_json", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			WITH cleaned AS (
				SELECT
					id,
					IFNULL(SAFE_CAST(raw_qty AS INT64), 0) AS qty,
					unit_price,
					DATE_TRUNC(order_date, MONTH) AS order_month
				FROM analytics.raw_orders
			),
			scored AS (
				SELECT
					id,
					qty * unit_price AS total_amount,
					order_month
				FROM cleaned
				WHERE qty > 0
			)
			SELECT id, total_amount, order_month FROM scored ORDER BY id
		`
		test := pipeline.UnitTest{
			Inputs: []pipeline.UnitTestInput{{
				Asset: "analytics.raw_orders",
				Rows: []map[string]interface{}{
					{"id": 1, "raw_qty": "2", "unit_price": 10.123456, "order_date": "2024-03-18"},
					{"id": 2, "raw_qty": "bad", "unit_price": 5.0, "order_date": "2024-03-19"},
				},
			}},
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Rows: []map[string]interface{}{
					{"id": 1, "total_amount": 20.246912, "order_month": "2024-03-01"},
				},
			},
		}
		schemas := map[string][]pipeline.Column{
			"analytics.raw_orders": {
				{Name: "id", Type: "INT64"},
				{Name: "raw_qty", Type: "STRING"},
				{Name: "unit_price", Type: "NUMERIC"},
				{Name: "order_date", Type: "DATE"},
			},
		}
		runAndCheck(t, "bigquery", assetSQL, test, schemas)
	})

	t.Run("snowflake iff qualify and intermediate cte assertion", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			WITH tagged AS (
				SELECT user_id, IFF(status = 'paid', amount, 0) AS paid_amount, created_at
				FROM analytics.events
			),
			latest AS (
				SELECT user_id, paid_amount
				FROM tagged
				QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at DESC) = 1
			)
			SELECT user_id, paid_amount FROM latest ORDER BY user_id
		`
		test := pipeline.UnitTest{
			Inputs: []pipeline.UnitTestInput{{
				Asset: "analytics.events",
				Rows: []map[string]interface{}{
					{"user_id": 1, "status": "paid", "amount": 40, "created_at": "2024-01-01 10:00:00"},
					{"user_id": 1, "status": "paid", "amount": 90, "created_at": "2024-01-02 10:00:00"},
					{"user_id": 2, "status": "refunded", "amount": 50, "created_at": "2024-01-01 12:00:00"},
				},
			}},
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Order: "strict",
				Rows: []map[string]interface{}{
					{"user_id": 1, "paid_amount": 90},
					{"user_id": 2, "paid_amount": 0},
				},
			},
		}
		runAndCheck(t, "snowflake", assetSQL, test, nil)

		// Also verify SelectFromCTE works on the DuckDB-transpiled query.
		baseSQL, err := unittest.BuildDuckDBQuery(parser, "snowflake", assetSQL, test, nil)
		require.NoError(t, err)
		cteSQL, err := parser.SelectFromCTE(baseSQL, "duckdb", "tagged")
		require.NoError(t, err)
		cteRes, err := client.SelectWithSchema(context.Background(), &query.Query{Query: cteSQL})
		require.NoError(t, err)
		require.Len(t, cteRes.Rows, 3)
	})

	t.Run("tsql top isnull getdate with execution_time", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			SELECT TOP 1
				ISNULL(name, 'anon') AS display_name,
				CAST(GETDATE() AS DATE) AS run_day
			FROM dbo.users
			ORDER BY id
		`
		test := pipeline.UnitTest{
			ExecutionTime: "2024-05-10T14:30:00Z",
			Inputs: []pipeline.UnitTestInput{{
				Asset: "dbo.users",
				Rows: []map[string]interface{}{
					{"id": 1, "name": nil},
					{"id": 2, "name": "ada"},
				},
			}},
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Rows: []map[string]interface{}{
					{"display_name": "anon", "run_day": "2024-05-10"},
				},
			},
		}
		runAndCheck(t, "tsql", assetSQL, test, nil)
	})

	t.Run("postgres distinct on ilike and nested subquery", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			SELECT user_id, email
			FROM (
				SELECT DISTINCT ON (user_id) user_id, email, updated_at
				FROM public.users
				WHERE email ILIKE '%@example.com'
				ORDER BY user_id, updated_at DESC
			) AS latest_users
			ORDER BY user_id
		`
		test := pipeline.UnitTest{
			Inputs: []pipeline.UnitTestInput{{
				Asset: "public.users",
				Rows: []map[string]interface{}{
					{"user_id": 1, "email": "OLD@EXAMPLE.COM", "updated_at": "2024-01-01 00:00:00"},
					{"user_id": 1, "email": "new@example.com", "updated_at": "2024-01-02 00:00:00"},
					{"user_id": 2, "email": "other@other.org", "updated_at": "2024-01-02 00:00:00"},
				},
			}},
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Rows: []map[string]interface{}{
					{"user_id": 1, "email": "new@example.com"},
				},
			},
		}
		runAndCheck(t, "postgres", assetSQL, test, nil)
	})

	t.Run("clickhouse countIf toStartOfMonth and UInt64 max", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			SELECT
				toStartOfMonth(created_at) AS month_start,
				countIf(status = 'paid') AS paid_cnt,
				MAX(big_id) AS max_big_id
			FROM analytics.orders
			GROUP BY month_start
		`
		test := pipeline.UnitTest{
			Inputs: []pipeline.UnitTestInput{{
				Asset: "analytics.orders",
				Rows: []map[string]interface{}{
					{"created_at": "2024-06-15", "status": "paid", "big_id": uint64(18446744073709551615)},
					{"created_at": "2024-06-20", "status": "refunded", "big_id": uint64(5)},
				},
			}},
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Rows: []map[string]interface{}{
					{"month_start": "2024-06-01", "paid_cnt": 1, "max_big_id": "18446744073709551615"},
				},
			},
		}
		schemas := map[string][]pipeline.Column{
			"analytics.orders": {
				{Name: "created_at", Type: "Date"},
				{Name: "status", Type: "String"},
				{Name: "big_id", Type: "UInt64"},
			},
		}
		runAndCheck(t, "clickhouse", assetSQL, test, schemas)
	})

	t.Run("unsupported construct fails loudly instead of silently mis-testing", func(t *testing.T) {
		t.Parallel()
		_, err := unittest.BuildDuckDBQuery(parser, "spark", "SELECT SHA2('abc', 512) AS h", pipeline.UnitTest{}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "transpile")
	})

	t.Run("bigquery timezone-aware CURRENT_DATE and empty COUNTIF preserve semantics", func(t *testing.T) {
		t.Parallel()
		assetSQL := `
			SELECT
				CURRENT_DATE('America/Los_Angeles') AS la_date,
				COUNTIF(active) AS active_cnt
			FROM analytics.users
			WHERE FALSE
		`
		test := pipeline.UnitTest{
			ExecutionTime: "2024-01-01T01:00:00Z",
			Expected: pipeline.UnitTestExpected{
				Match: "exact",
				Rows:  []map[string]interface{}{{"la_date": "2023-12-31", "active_cnt": 0}},
			},
		}
		schemas := map[string][]pipeline.Column{
			"analytics.users": {{Name: "active", Type: "BOOL"}},
		}
		runAndCheck(t, "bigquery", assetSQL, test, schemas)
	})

	t.Run("execution_time freezes NOW, LOCALTIMESTAMP and friends", func(t *testing.T) {
		t.Parallel()
		frozen := "2024-05-10T14:30:00Z"
		for _, tc := range []struct {
			dialect, sql string
			want         map[string]interface{}
		}{
			{"mysql", "SELECT NOW() AS n, CURRENT_TIMESTAMP() AS c", map[string]interface{}{"n": frozen, "c": frozen}},
			{"postgres", "SELECT NOW() AS n, LOCALTIMESTAMP AS l, TRANSACTION_TIMESTAMP() AS t", map[string]interface{}{"n": frozen, "l": frozen, "t": frozen}},
			{"trino", "SELECT LOCALTIMESTAMP AS l", map[string]interface{}{"l": frozen}},
			{"postgres", "SELECT CAST(LOCALTIME AS VARCHAR) AS l", map[string]interface{}{"l": "14:30:00"}},
			{"clickhouse", "SELECT now() AS n", map[string]interface{}{"n": frozen}},
			{"duckdb", "SELECT now() AS n, get_current_timestamp() AS g, localtimestamp AS l", map[string]interface{}{"n": frozen, "g": frozen, "l": frozen}},
		} {
			runAndCheck(t, tc.dialect, tc.sql, pipeline.UnitTest{
				ExecutionTime: frozen,
				Expected:      pipeline.UnitTestExpected{Match: "exact", Rows: []map[string]interface{}{tc.want}},
			}, nil)
		}
	})

	t.Run("fixture offsets are kept for columns that map to TIMESTAMPTZ", func(t *testing.T) {
		t.Parallel()
		epoch := time.Date(2026, 10, 9, 11, 0, 0, 0, time.UTC).Unix()
		for _, tc := range []struct {
			dialect, typ, assetSQL string
			want                   interface{}
		}{
			{"snowflake", "TIMESTAMP_TZ", "SELECT DATE_PART(epoch_second, seen_at) AS v FROM analytics.events", epoch},
			{"snowflake", "TIMESTAMP_LTZ", "SELECT DATE_PART(epoch_second, seen_at) AS v FROM analytics.events", epoch},
			{"snowflake", "TIMESTAMP_LTZ(9)", "SELECT DATE_PART(epoch_second, seen_at) AS v FROM analytics.events", epoch},
			{"snowflake", "TIMESTAMP_TZ(3)", "SELECT DATE_PART(epoch_second, seen_at) AS v FROM analytics.events", epoch},
			{"tsql", "DATETIMEOFFSET(7)", "SELECT seen_at AS v FROM analytics.events", "2026-10-09T11:00:00Z"},
			{"tsql", "DATETIMEOFFSET", "SELECT seen_at AS v FROM analytics.events", "2026-10-09T11:00:00Z"},
			{"trino", "timestamp(3) with time zone", "SELECT to_unixtime(seen_at) AS v FROM analytics.events", epoch},
			{"databricks", "TIMESTAMP", "SELECT seen_at AS v FROM analytics.events", "2026-10-09T11:00:00Z"},
			{"clickhouse", "DateTime64(3, 'UTC')", "SELECT seen_at AS v FROM analytics.events", "2026-10-09T11:00:00Z"},
			{"clickhouse", "DateTime('UTC')", "SELECT seen_at AS v FROM analytics.events", "2026-10-09T11:00:00Z"},
		} {
			var input pipeline.UnitTestInput
			require.NoError(t, yaml.Unmarshal([]byte("asset: analytics.events\nrows:\n  - seen_at: 2026-10-09T12:00:00+01:00\n"), &input))
			runAndCheck(t, tc.dialect, tc.assetSQL, pipeline.UnitTest{
				Inputs:   []pipeline.UnitTestInput{input},
				Expected: pipeline.UnitTestExpected{Match: "exact", Rows: []map[string]interface{}{{"v": tc.want}}},
			}, map[string][]pipeline.Column{"analytics.events": {{Name: "seen_at", Type: tc.typ}}})
		}
	})
}
