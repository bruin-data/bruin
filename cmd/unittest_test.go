//go:build !bruin_no_duckdb

package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

//nolint:paralleltest // urfave/cli mutates package-level flags during Command.Run.
func TestUnitTestEnginesAndDuckDBTranspilation(t *testing.T) {
	origExiter := cli.OsExiter
	var exitCode int
	cli.OsExiter = func(code int) { exitCode = code }
	t.Cleanup(func() { cli.OsExiter = origExiter })

	// urfave/cli/v3 mutates package-level flags (startDateFlag, endDateFlag,
	// cli.HelpFlag) during Command.Run, so these CLI subtests run sequentially.
	t.Run("runs engine: duckdb tests locally without bruin.yml", func(t *testing.T) { //nolint:paralleltest // runs sequentially, see above
		exitCode = 0
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".git"), 0o755))
		assetsDir := filepath.Join(dir, "assets")
		require.NoError(t, os.MkdirAll(assetsDir, 0o755))

		require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte(`
name: local_unit_test_pipeline
`), 0o644))

		require.NoError(t, os.WriteFile(filepath.Join(assetsDir, "bq_orders.sql"), []byte(`/* @bruin
name: analytics.bq_orders
type: bq.sql
unit_tests:
  - name: sums_paid_orders
    engine: duckdb
    execution_time: "2024-01-01T00:30:00+02:00"
    inputs:
      - asset: raw.orders
        rows:
          - {id: 1, status: paid, raw_amount: "100"}
          - {id: 2, status: refunded, raw_amount: "50"}
          - {id: 3, status: paid, raw_amount: "bad"}
    expected:
      match: exact
      ctes:
        paid:
          count: 2
      rows:
        - {revenue: 100, run_date: "2023-12-31", jinja_date: "2023-12-31"}
@bruin */
WITH paid AS (
    SELECT id, IFNULL(SAFE_CAST(raw_amount AS INT64), 0) AS amt
    FROM raw.orders
    WHERE status = 'paid'
)
SELECT SUM(amt) AS revenue, CURRENT_DATE() AS run_date, DATE '{{ execution_date }}' AS jinja_date FROM paid
`), 0o644))

		require.NoError(t, os.WriteFile(filepath.Join(assetsDir, "sf_users.sql"), []byte(`/* @bruin
name: analytics.sf_users
type: sf.sql
unit_tests:
  - name: latest_row_per_user
    engine: duckdb
    inputs:
      - asset: raw.users
        rows:
          - {user_id: 1, active: true, updated_at: "2024-01-01 00:00:00"}
          - {user_id: 1, active: false, updated_at: "2024-01-02 00:00:00"}
    expected:
      match: exact
      rows:
        - {user_id: 1, state: "inactive"}
@bruin */
SELECT
    user_id,
    IFF(active, 'active', 'inactive') AS state
FROM raw.users
QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC) = 1
`), 0o644))

		require.NoError(t, os.WriteFile(filepath.Join(assetsDir, "vertica_ratio.sql"), []byte(`/* @bruin
name: analytics.vertica_ratio
type: vertica.sql
unit_tests:
  - name: floating_division
    engine: duckdb
    expected:
      match: exact
      rows:
        - {q: 1.6}
@bruin */
SELECT 40 / 25 AS q
`), 0o644))

		cmd := UnitTest()
		err := cmd.Run(t.Context(), []string{"unit-test", dir})
		require.NoError(t, err)
		require.Equal(t, 0, exitCode)
	})

	t.Run("default engine is warehouse and --engine duckdb overrides it", func(t *testing.T) { //nolint:paralleltest // runs sequentially, see above
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".git"), 0o755))
		assetsDir := filepath.Join(dir, "assets")
		require.NoError(t, os.MkdirAll(assetsDir, 0o755))

		require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte(`
name: default_engine_pipeline
`), 0o644))

		require.NoError(t, os.WriteFile(filepath.Join(assetsDir, "bq_default.sql"), []byte(`/* @bruin
name: analytics.bq_default
type: bq.sql
unit_tests:
  - name: omitted_engine_defaults_to_warehouse
    inputs:
      - asset: raw.items
        rows:
          - {id: 1}
    expected:
      rows:
        - {id: 1}
@bruin */
SELECT id FROM raw.items
`), 0o644))

		// Without --engine duckdb and without a configured BigQuery connection,
		// the default warehouse engine fails on connection resolution.
		exitCode = 0
		err := UnitTest().Run(t.Context(), []string{"unit-test", dir})
		require.Error(t, err)
		require.Equal(t, 1, exitCode)

		// With --engine duckdb, the same test runs locally without any warehouse connection.
		exitCode = 0
		err = UnitTest().Run(t.Context(), []string{"unit-test", "--engine", "duckdb", dir})
		require.NoError(t, err)
		require.Equal(t, 0, exitCode)
	})

	t.Run("rejects invalid --engine flag", func(t *testing.T) { //nolint:paralleltest // runs sequentially, see above
		exitCode = 0
		err := UnitTest().Run(t.Context(), []string{"unit-test", "--engine", "invalid", t.TempDir()})
		require.Error(t, err)
		require.Equal(t, 1, exitCode)
	})

	t.Run("fails when assertion does not match", func(t *testing.T) { //nolint:paralleltest // runs sequentially, see above
		exitCode = 0
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".git"), 0o755))
		assetsDir := filepath.Join(dir, "assets")
		require.NoError(t, os.MkdirAll(assetsDir, 0o755))

		require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte(`
name: failing_unit_test_pipeline
`), 0o644))

		require.NoError(t, os.WriteFile(filepath.Join(assetsDir, "pg_bad.sql"), []byte(`/* @bruin
name: analytics.pg_bad
type: pg.sql
unit_tests:
  - name: wrong_expected_value
    engine: duckdb
    inputs:
      - asset: raw.items
        rows:
          - {id: 1}
    expected:
      rows:
        - {id: 999}
@bruin */
SELECT id FROM raw.items
`), 0o644))

		cmd := UnitTest()
		err := cmd.Run(t.Context(), []string{"unit-test", dir})
		require.Error(t, err)
		require.Equal(t, 1, exitCode)
	})
}

func TestParseTestExecutionTimeFollowsEngineClock(t *testing.T) {
	t.Parallel()

	const raw = "2024-01-01T00:30:00+02:00"

	warehouse, err := parseTestExecutionTime(raw, pipeline.UnitTestEngineWarehouse)
	require.NoError(t, err)
	require.Equal(t, "2024-01-01", warehouse.Format("2006-01-02"))

	duck, err := parseTestExecutionTime(raw, pipeline.UnitTestEngineDuckDB)
	require.NoError(t, err)
	require.Equal(t, "2023-12-31", duck.Format("2006-01-02"))
	require.True(t, warehouse.Equal(duck))

	_, err = parseTestExecutionTime("not a time", pipeline.UnitTestEngineWarehouse)
	require.Error(t, err)
}
