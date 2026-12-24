package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"github.com/bruin-data/bruin/pkg/anomaly"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/semanticcheck"
	semantic "github.com/bruin-data/bruin/semantic-engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func TestSemanticCommand_Help(t *testing.T) {
	t.Parallel()
	isDebug := false
	cmd := Semantic(&isDebug)
	require.NotNil(t, cmd)
	assert.Equal(t, "semantic", cmd.Name)
	require.Len(t, cmd.Commands, 3)

	shared := []string{"environment", "config-file", "connection", "model", "output"}
	names := make([]string, 0, len(cmd.Commands))
	for _, sub := range cmd.Commands {
		names = append(names, sub.Name)
		flagNames := make([]string, 0, len(sub.Flags))
		for _, flag := range sub.Flags {
			flagNames = append(flagNames, flag.Names()[0])
		}
		if sub.Name == "anomalies" {
			assert.Subset(t, flagNames, shared)
			continue
		}
		assert.ElementsMatch(t, shared, flagNames, sub.Name)
	}
	assert.ElementsMatch(t, []string{"validate", "check", "anomalies"}, names)
}

func TestSelectSemanticModels(t *testing.T) {
	t.Parallel()
	models := map[string]*semantic.Model{
		"orders":    {Name: "orders"},
		"customers": {Name: "customers"},
	}
	invalid := map[string]error{"broken.yml": errors.New("bad yaml")}

	all, err := selectSemanticModels(models, invalid, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"broken.yml", "customers", "orders"}, all)

	some, err := selectSemanticModels(models, invalid, []string{"orders", " orders ", "broken.yml"})
	require.NoError(t, err)
	assert.Equal(t, []string{"broken.yml", "orders"}, some)

	_, err = selectSemanticModels(models, invalid, []string{"missing"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `semantic model "missing" not found; available models: customers, orders`)
	assert.Contains(t, err.Error(), "broken.yml: bad yaml")
}

func TestSemanticCheckDialect(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "spark", semanticCheckDialect("sail"))
	assert.Equal(t, "bigquery", semanticCheckDialect("google_cloud_platform"))
	assert.Empty(t, semanticCheckDialect("unknown"))
}

func TestResolveSemanticConfigPath(t *testing.T) {
	t.Parallel()
	path, err := resolveSemanticConfigPath("/tmp/custom.yml", "")
	require.NoError(t, err)
	assert.Equal(t, "/tmp/custom.yml", path)

	path, err = resolveSemanticConfigPath("", ".")
	require.NoError(t, err)
	assert.Equal(t, ".bruin.yml", filepath.Base(path))
}

func TestSemanticSchemaPrefixer(t *testing.T) {
	t.Parallel()
	checks := []semantic.CompiledCheck{{SQL: "SELECT count(*) FROM analytics.orders", ValidationSQL: "SELECT 1 FROM analytics.orders"}}

	var noPrefix *semanticSchemaPrefixer
	require.NoError(t, noPrefix.rewriteChecks(checks, "duckdb"))
	assert.Equal(t, "SELECT count(*) FROM analytics.orders", checks[0].SQL)

	prefixer := &semanticSchemaPrefixer{prefix: pipeline.NamePrefix{Schema: "dev_"}}
	defer prefixer.Close()
	require.NoError(t, prefixer.rewriteChecks(checks, "duckdb"))
	assert.Contains(t, checks[0].SQL, "dev_analytics.orders")
	assert.Contains(t, checks[0].ValidationSQL, "dev_analytics.orders")

	// Sail checks are generated as Spark SQL; the rewrite must keep RLIKE,
	// since Sail has no REGEXP_LIKE.
	sail := []semantic.CompiledCheck{{SQL: "SELECT count(*) FROM analytics.orders WHERE NOT (country RLIKE '^[A-Z]{2}$')"}}
	require.NoError(t, prefixer.rewriteChecks(sail, semanticCheckDialect("sail")))
	assert.Contains(t, sail[0].SQL, "dev_analytics.orders")
	assert.Contains(t, sail[0].SQL, "RLIKE")
	assert.NotContains(t, sail[0].SQL, "REGEXP_LIKE")

	withTable := &semanticSchemaPrefixer{prefix: pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}}
	defer withTable.Close()
	tableChecks := []semantic.CompiledCheck{{SQL: "SELECT count(*) FROM analytics.orders"}}
	require.NoError(t, withTable.rewriteChecks(tableChecks, "duckdb"))
	assert.Contains(t, tableChecks[0].SQL, "dev_analytics.tp_orders")

	// Snowflake stores unquoted names in uppercase, so a quoted uppercase name
	// needs an uppercase prefix.
	quoted := []semantic.CompiledCheck{{SQL: `SELECT count(*) FROM "ANALYTICS"."ORDERS"`}}
	require.NoError(t, withTable.rewriteChecks(quoted, "snowflake"))
	assert.Contains(t, quoted[0].SQL, `"DEV_ANALYTICS"."TP_ORDERS"`)
}

func TestSemanticResultLabelAndPluralize(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "dimension country: not_null", semanticResultLabel(semanticcheck.Result{Scope: semantic.CheckScopeDimension, Target: "country", Name: "not_null"}))
	assert.Equal(t, "metric revenue: positive", semanticResultLabel(semanticcheck.Result{Scope: semantic.CheckScopeMetric, Target: "revenue", Name: "positive"}))
	assert.Equal(t, "check no_negative", semanticResultLabel(semanticcheck.Result{Scope: semantic.CheckScopeModel, Name: "no_negative"}))
	assert.Equal(t, "1 check", pluralize(1, "check", "checks"))
	assert.Equal(t, "0 checks", pluralize(0, "check", "checks"))
}

const semanticTestOrdersModel = `schema: v1
name: orders
source:
  connection: duckdb-semantic
  table: |
    (
      SELECT 1 AS order_id, 101 AS customer_id, 'US' AS country, 'completed' AS status, 100 AS amount
      UNION ALL SELECT 2, 102, 'US', 'completed', 50
      UNION ALL SELECT 3, 101, 'DE', 'pending', 70
    ) AS orders
primary_key: order_id
joins:
  - name: customers
    relationship: many_to_one
    foreign_key: customer_id
dimensions:
  - name: order_id
    type: number
    checks:
      - name: not_null
      - name: unique
  - name: country
    type: string
    checks:
      - name: accepted_values
        value: [US, DE]
      - name: pattern
        value: "^[A-Z]{2}$"
  - name: status
    type: string
metrics:
  - name: revenue
    expression: sum(amount)
    checks:
      - name: positive
      - name: equals
        value: 220
  - name: order_count
    expression: count(distinct order_id)
    checks:
      - name: max
        value: 2
segments:
  - name: completed
    filter: "status = 'completed'"
checks:
  - name: completed_revenue
    query:
      metrics: [revenue]
      segments: [completed]
    value: 140
  - name: customer_countries
    query:
      dimensions: [customers.country]
    count: 1
  - name: no_negative_amounts
    query:
      dimensions: [order_id]
      filters:
        - expression: amount < 0
    count: 0
  - name: revenue_by_country
    query:
      dimensions: [country]
      metrics: [revenue]
      sort: [revenue:desc]
    value:
      - country: US
        revenue: 150
      - country: DE
        revenue: 70
  - name: revenue_by_customer_country
    query:
      dimensions: [customers.country]
      metrics: [revenue, order_count]
    value:
      - customers.country: US
        revenue: 220
        order_count: 3
`

const semanticTestCustomersModel = `schema: v1
name: customers
source:
  connection: duckdb-semantic
  table: |
    (
      SELECT 101 AS customer_id, 'US' AS country
      UNION ALL SELECT 102, 'US'
    ) AS customers
primary_key: customer_id
dimensions:
  - name: country
    type: string
    checks:
      - name: not_null
`

func writeSemanticTestRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	dbPath := filepath.Join(root, "semantic.db")
	configContent := "default_environment: default\nenvironments:\n  default:\n    connections:\n      duckdb:\n        - name: duckdb-semantic\n          path: " + dbPath + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(root, ".bruin.yml"), []byte(configContent), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "semantic", "nested"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders.yml"), []byte(semanticTestOrdersModel), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "nested", "customers.yml"), []byte(semanticTestCustomersModel), 0o600))
	return root
}

func runSemanticCommandCapturingStdout(t *testing.T, args ...string) (string, int) {
	t.Helper()
	isDebug := false
	exitCode := 0
	app := &cli.Command{
		Name:     "bruin",
		Commands: []*cli.Command{Semantic(&isDebug)},
		ExitErrHandler: func(_ context.Context, _ *cli.Command, err error) {
			var exitErr cli.ExitCoder
			if errors.As(err, &exitErr) {
				exitCode = exitErr.ExitCode()
			} else if err != nil {
				exitCode = 1
			}
		},
	}

	original := os.Stdout
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = writer

	// Drain the pipe while the command runs: output larger than the pipe
	// buffer would otherwise block the command forever.
	var buf bytes.Buffer
	copied := make(chan error, 1)
	go func() {
		_, err := io.Copy(&buf, reader)
		copied <- err
	}()

	runErr := app.Run(t.Context(), append([]string{"bruin", "semantic"}, args...))

	os.Stdout = original
	require.NoError(t, writer.Close())
	require.NoError(t, <-copied)

	if runErr != nil && exitCode == 0 {
		exitCode = 1
	}
	return buf.String(), exitCode
}

func skipSemanticDuckDBTest(t *testing.T) {
	t.Helper()
	if runtime.GOOS == osWindows {
		t.Skip("skipping on Windows due to DuckDB file locking")
	}
	if testing.Short() {
		t.Skip("skipping integration test")
	}
}

func TestSemanticValidateExpressionCoverage(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	const model = `name: orders
source:
  connection: duckdb-semantic
  table: "(VALUES (DATE '2026-01-01', 10), (DATE '2026-01-02', 20)) AS t(order_date, amount)"
dimensions:
  - name: order_date
    type: time
metrics:
  - name: revenue
    expression: sum(amount)
  - name: order_count
    expression: count(*)
  - name: raw_aov
    expression: sum(amount) / {order_count}
  - name: running_revenue
    expression: "{revenue}"
    window:
      type: running_total
      order_by: order_date
`
	for _, tc := range []struct { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		name, yaml string
		code       int
	}{
		{name: "independent aggregate and window metrics", yaml: model},
		{name: "aggregate segment with dimension", yaml: model + "segments:\n  - name: completed\n    filter: '{order_date} IS NOT NULL AND {revenue} > 0'\n"},
		{name: "invalid segment", yaml: model + "segments:\n  - name: broken\n    filter: missing_column > 0\n", code: 1},
		{name: "invalid granularity", yaml: strings.Replace(model, "    type: time", "    type: time\n    granularities:\n      month: date_trunc('month', missing_column)", 1), code: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := writeSemanticTestRepo(t)
			require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders.yml"), []byte(tc.yaml), 0o600))
			out, code := runSemanticCommandCapturingStdout(t, "validate", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--output", "json")
			require.Equal(t, tc.code, code, out)
			var report semanticValidationReport
			require.NoError(t, json.Unmarshal([]byte(out), &report))
			assert.Equal(t, tc.code == 0, report.Valid, out)
			if tc.code != 0 {
				assert.Contains(t, out, "missing_column")
			}
		})
	}
}

func TestSemanticCheckExpressionAndBoolean(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	const model = `name: orders
source:
  connection: duckdb-semantic
  table: "(SELECT NULL AS a, 1 AS b) AS t"
dimensions:
  - name: any_null
    expression: a IS NULL OR b IS NULL
    checks:
      - name: not_null
metrics:
  - name: valid
    expression: bool_and(b = 1)
    checks:
      - name: equals
        value: true
  - name: latest_date
    expression: max(DATE '2025-01-15')
    checks:
      - name: equals
        value: '2025-01-15'
      - name: min
        value: '2025-01-15'
      - name: max
        value: '2025-01-15'
checks:
  - name: row_count
    query:
      dimensions: [any_null]
    count: 1
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders.yml"), []byte(model), 0o600))
	out, code := runSemanticCommandCapturingStdout(t, "check", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--output", "json")
	require.Equal(t, 0, code, out)
	var report semanticCheckReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	assert.Equal(t, 6, report.Summary.Passed, out)
}

func TestSemanticValidateAndCheck_DuckDB(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	configFile := filepath.Join(root, ".bruin.yml")

	t.Run("validate passes against the warehouse", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "validate", "--config-file", configFile, "--output", "json")
		require.Equal(t, 0, code, out)

		var report semanticValidationReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.True(t, report.Valid)
		assert.Equal(t, filepath.Join(root, "semantic"), report.Path)
		require.Len(t, report.Models, 2)

		assert.Equal(t, "customers", report.Models[0].Name)
		assert.Equal(t, "duckdb-semantic", report.Models[0].Connection)
		assert.Equal(t, 1, report.Models[0].Checks)

		orders := report.Models[1]
		assert.Equal(t, "orders", orders.Name)
		assert.True(t, orders.Valid)
		assert.Equal(t, 12, orders.Checks)
		assert.Empty(t, orders.Errors)
		require.Len(t, orders.Results, 12)
		for _, result := range orders.Results {
			assert.Equal(t, semanticcheck.StatusPassed, result.Status, result.ID)
		}
	})

	t.Run("check runs every check and reports pass and fail", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "check", "--config-file", configFile, "--output", "json")
		require.Equal(t, 1, code, out)

		var report semanticCheckReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.Empty(t, report.Errors)
		assert.Equal(t, semanticcheck.Summary{Passed: 11, Failed: 2}, report.Summary)

		byID := make(map[string]semanticcheck.Result, len(report.Results))
		for _, result := range report.Results {
			byID[result.ID] = result
		}
		assert.Equal(t, semanticcheck.StatusPassed, byID["customers.dimension.country.not_null"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.dimension.order_id.unique"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.dimension.country.pattern"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.metric.revenue.equals"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.check.customer_countries"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.check.no_negative_amounts"].Status)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.check.revenue_by_country"].Status, byID["orders.check.revenue_by_country"].Message)
		assert.Equal(t, semanticcheck.StatusPassed, byID["orders.check.revenue_by_customer_country"].Status, byID["orders.check.revenue_by_customer_country"].Message)

		assert.Equal(t, semanticcheck.StatusFailed, byID["orders.metric.order_count.max"].Status)
		assert.Equal(t, "metric 'order_count' is 3, above maximum 2", byID["orders.metric.order_count.max"].Message)
		assert.Equal(t, semanticcheck.StatusFailed, byID["orders.check.completed_revenue"].Status)
		assert.Equal(t, "check returned 150, expected 140", byID["orders.check.completed_revenue"].Message)
	})

	t.Run("model filter and connection override", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "check", "--config-file", configFile, "--output", "json", "--model", "customers", "--connection", "duckdb-semantic")
		require.Equal(t, 0, code, out)

		var report semanticCheckReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		require.Len(t, report.Results, 1)
		assert.Equal(t, "customers.dimension.country.not_null", report.Results[0].ID)
		assert.Equal(t, semanticcheck.Summary{Passed: 1}, report.Summary)
	})

	t.Run("unknown connection override fails validation", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "validate", "--config-file", configFile, "--output", "json", "--connection", "nope")
		require.Equal(t, 1, code, out)

		var report semanticValidationReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.False(t, report.Valid)
		for _, model := range report.Models {
			assert.False(t, model.Valid)
			require.NotEmpty(t, model.Errors)
			assert.Contains(t, model.Errors[0], "nope")
		}
	})

	t.Run("unknown model name is rejected", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "check", "--config-file", configFile, "--output", "json", "--model", "missing")
		require.Equal(t, 1, code, out)
		assert.Contains(t, out, `semantic model \"missing\" not found`)
	})
}

func TestSemanticValidate_WithoutConnectionAndWithInvalidModel(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	configFile := filepath.Join(root, ".bruin.yml")

	noConnection := `name: events
source:
  table: raw.events
dimensions:
  - name: id
    checks:
      - name: not_null
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "events.yml"), []byte(noConnection), 0o600))
	broken := `name: broken
source:
  table: raw.broken
metrics:
  - name: x
    expression: count(*)
    checks:
      - name: unique
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "broken.yml"), []byte(broken), 0o600))
	badQuery := `name: bad_query
source:
  connection: duckdb-semantic
  table: (SELECT 1 AS id) AS bad_query
checks:
  - name: refers_to_missing_metric
    query:
      metrics: [missing]
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "bad_query.yml"), []byte(badQuery), 0o600))

	out, code := runSemanticCommandCapturingStdout(t, "validate", "--config-file", configFile, "--output", "json")
	require.Equal(t, 1, code, out)

	var report semanticValidationReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	assert.False(t, report.Valid)

	byName := make(map[string]semanticModelValidation, len(report.Models))
	for _, model := range report.Models {
		byName[model.Name] = model
	}

	events := byName["events"]
	assert.True(t, events.Valid)
	assert.Empty(t, events.Connection)
	require.Len(t, events.Warnings, 1)
	assert.Contains(t, events.Warnings[0], "no connection configured")

	brokenModel := byName["broken"]
	assert.False(t, brokenModel.Valid)
	require.NotEmpty(t, brokenModel.Errors)
	assert.Contains(t, brokenModel.Errors[0], `metric "x": unknown check "unique"`)

	badQueryModel := byName["bad_query"]
	assert.False(t, badQueryModel.Valid)
	require.NotEmpty(t, badQueryModel.Errors)
	assert.Contains(t, badQueryModel.Errors[0], "metric not found: missing")

	assert.True(t, byName["orders"].Valid)
	assert.True(t, byName["customers"].Valid)

	checkOut, checkCode := runSemanticCommandCapturingStdout(t, "check", "--config-file", configFile, "--output", "json", "--model", "events")
	require.Equal(t, 1, checkCode, checkOut)
	var checkReport semanticCheckReport
	require.NoError(t, json.Unmarshal([]byte(checkOut), &checkReport))
	require.Len(t, checkReport.Errors, 1)
	assert.Contains(t, checkReport.Errors[0], "model 'events' has no connection")

	noChecks := `name: plain
source:
  connection: duckdb-semantic
  table: (SELECT 1 AS id) AS plain
dimensions:
  - name: id
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "plain.yml"), []byte(noChecks), 0o600))
	emptyOut, emptyCode := runSemanticCommandCapturingStdout(t, "check", "--config-file", configFile, "--output", "json", "--model", "plain")
	require.Equal(t, 1, emptyCode, emptyOut)
	assert.Contains(t, emptyOut, "define no quality checks")
}

func TestSemanticValidate_WarnsOnUnknownGlossaryDomain(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	configFile := filepath.Join(root, ".bruin.yml")

	known := "name: signups\ndomain: growth\nsource:\n  table: raw.signups\n"
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "signups.yml"), []byte(known), 0o600))
	unknown := "name: refunds\ndomain: finance\nsource:\n  table: raw.refunds\n"
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "refunds.yml"), []byte(unknown), 0o600))

	validate := func(t *testing.T) map[string]semanticModelValidation {
		t.Helper()
		out, code := runSemanticCommandCapturingStdout(t, "validate", "--config-file", configFile, "--output", "json", "--model", "signups", "--model", "refunds")
		require.Equal(t, 0, code, out)
		var report semanticValidationReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		byName := make(map[string]semanticModelValidation, len(report.Models))
		for _, model := range report.Models {
			byName[model.Name] = model
		}
		return byName
	}
	domainWarning := "domain 'finance' is not defined in the glossary"

	t.Run("unknown domain warns when a glossary exists", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		glossaryContent := "domains:\n  growth:\n    description: Acquisition and activation\n"
		require.NoError(t, os.WriteFile(filepath.Join(root, "glossary.yml"), []byte(glossaryContent), 0o600))
		t.Cleanup(func() { _ = os.Remove(filepath.Join(root, "glossary.yml")) })

		byName := validate(t)
		assert.True(t, byName["refunds"].Valid)
		assert.Contains(t, byName["refunds"].Warnings, domainWarning)
		assert.Contains(t, byName["refunds"].Warnings[0], "no connection configured")
		assert.True(t, byName["signups"].Valid)
		assert.NotContains(t, strings.Join(byName["signups"].Warnings, "\n"), "domain")
	})

	t.Run("a domain with no body still counts as defined", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		require.NoError(t, os.WriteFile(filepath.Join(root, "glossary.yml"), []byte("domains:\n  growth:\n"), 0o600))
		t.Cleanup(func() { _ = os.Remove(filepath.Join(root, "glossary.yml")) })

		byName := validate(t)
		assert.Contains(t, byName["refunds"].Warnings, domainWarning)
		assert.NotContains(t, strings.Join(byName["signups"].Warnings, "\n"), "domain")
	})

	t.Run("a broken glossary is reported", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		require.NoError(t, os.WriteFile(filepath.Join(root, "glossary.yml"), []byte("domains: [growth"), 0o600))
		t.Cleanup(func() { _ = os.Remove(filepath.Join(root, "glossary.yml")) })

		byName := validate(t)
		assert.Contains(t, strings.Join(byName["refunds"].Warnings, "\n"), "could not read the glossary to check domain 'finance'")
	})

	t.Run("no glossary means no domain warning", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		byName := validate(t)
		assert.NotContains(t, strings.Join(byName["refunds"].Warnings, "\n"), "domain")
	})
}

func TestSemanticValidate_ReadsGlossaryFromModelsRepo(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	configRoot := writeSemanticTestRepo(t)
	repo := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(repo, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(repo, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "glossary.yml"), []byte("domains:\n  growth:\n"), 0o600))
	model := "name: refunds\ndomain: finance\nsource:\n  table: raw.refunds\n"
	require.NoError(t, os.WriteFile(filepath.Join(repo, "semantic", "refunds.yml"), []byte(model), 0o600))

	out, code := runSemanticCommandCapturingStdout(t, "validate", filepath.Join(repo, "semantic"), "--config-file", filepath.Join(configRoot, ".bruin.yml"), "--output", "json")
	require.Equal(t, 0, code, out)
	var report semanticValidationReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	require.Len(t, report.Models, 1)
	assert.Contains(t, report.Models[0].Warnings, "domain 'finance' is not defined in the glossary")
}

// Daily orders in two countries with a weekly cycle, a US spike on
// 2026-02-10 (day 40), and no orders at all on 2026-04-21 (day 110).
const semanticAnomalyOrdersModel = `name: orders
source:
  connection: duckdb-semantic
  table: |
    (
      SELECT DATE '2026-01-01' + CAST(i AS INTEGER) AS order_date,
             country,
             CASE WHEN i = 40 AND country = 'US' THEN 900
                  ELSE (CASE WHEN country = 'US' THEN 100 ELSE 40 END) + 15 * (i % 7) + (i * 37) % 11
             END AS amount
      FROM range(120) AS r(i), (VALUES ('US'), ('DE')) AS c(country)
      WHERE i <> 110
    ) AS orders
dimensions:
  - name: order_date
    type: time
    granularities:
      day: date_trunc('day', order_date)
      week: date_trunc('week', order_date)
  - name: country
    type: string
metrics:
  - name: revenue
    expression: sum(amount)
`

func TestSemanticAnomalies_DuckDB(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders.yml"), []byte(semanticAnomalyOrdersModel), 0o600))
	base := []string{"anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--metric", "revenue", "--time", "order_date:day"}

	t.Run("finds the spike and the missing day, and attributes the spike to its country", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, append(base, "--dimension", "country", "--output", "json")...)
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))

		assert.Equal(t, "1 day", report.Step)
		require.Len(t, report.Series, 3)
		total := report.Series[0]
		assert.Empty(t, total.Dimensions)
		assert.Equal(t, 7, total.Period)
		assert.Len(t, total.Points, 120, "the missing day is filled in")
		assert.Equal(t, 1, total.Filled)

		var totals []semanticAnomaly
		for _, a := range report.Anomalies {
			if a.Dimensions == nil {
				totals = append(totals, a)
			}
		}
		require.Len(t, totals, 2, out)
		outage, spike := totals[0], totals[1] // newest first
		assert.Equal(t, "2026-04-21", outage.Time)
		assert.Equal(t, "drop", outage.Direction)
		assert.Zero(t, outage.Value)
		assert.Equal(t, "2026-02-10", spike.Time)
		assert.Equal(t, "spike", spike.Direction)
		require.NotEmpty(t, spike.Drivers)
		assert.Equal(t, map[string]string{"country": "US"}, spike.Drivers[0].Dimensions)
		assert.Greater(t, spike.Drivers[0].Share, 0.9)
		assert.Contains(t, spike.Summary, "revenue was")
		assert.Contains(t, spike.Summary, "above the expected")

		var us []string
		for _, a := range report.Anomalies {
			if a.Dimensions["country"] == "US" {
				us = append(us, a.Time)
			}
		}
		assert.Contains(t, us, "2026-02-10")
	})

	t.Run("last limits the report to recent buckets and fail-on-anomaly sets the exit code", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, append(base, "--last", "5", "--fail-on-anomaly", "--output", "json")...)
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.Empty(t, report.Anomalies)

		out, code = runSemanticCommandCapturingStdout(t, append(base, "--last", "10", "--fail-on-anomaly", "--output", "json")...)
		require.Equal(t, 1, code, out)
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		require.Len(t, report.Anomalies, 1, out)
		assert.Equal(t, "2026-04-21", report.Anomalies[0].Time)
		assert.Contains(t, report.Anomalies[0].Summary, "revenue was 0 on 2026-04-21")
	})

	t.Run("last leaves the scores of earlier buckets unchanged", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		var full, recent semanticAnomalyReport
		out, code := runSemanticCommandCapturingStdout(t, append(base, "--output", "json")...)
		require.Equal(t, 0, code, out)
		require.NoError(t, json.Unmarshal([]byte(out), &full))
		out, code = runSemanticCommandCapturingStdout(t, append(base, "--last", "1", "--output", "json")...)
		require.Equal(t, 0, code, out)
		require.NoError(t, json.Unmarshal([]byte(out), &recent))
		n := len(full.Series[0].Points)
		require.Len(t, recent.Series[0].Points, n)
		assert.Equal(t, full.Series[0].Points[:n-1], recent.Series[0].Points[:n-1])
	})

	t.Run("leaves out a week cut off by the end date", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		args := []string{"anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--metric", "revenue", "--time", "order_date:week", "--end-date", "2026-04-15", "--output", "json"}
		out, code := runSemanticCommandCapturingStdout(t, args...)
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.Equal(t, "2026-04-06", report.LatestBucket, "the week of 2026-04-13 has rows only through Wednesday")
		assert.Contains(t, strings.Join(report.Warnings, "\n"), "left out 1 incomplete bucket")
		for _, a := range report.Anomalies {
			assert.NotEqual(t, "2026-04-13", a.Time)
		}
	})

	t.Run("leaves out a week cut off by the start date", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, "anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--metric", "revenue", "--time", "order_date:week", "--start-date", "2026-01-14", "--end-date", "2026-04-12", "--output", "json")
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		assert.Equal(t, "2026-01-19", report.Series[0].Points[0].Time, "the week of 2026-01-12 has rows only from Wednesday")
		assert.Equal(t, "2026-04-06", report.LatestBucket)
	})

	t.Run("last keeps a score when the cycle is too new to score with", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		// The 36 months before the spike establish a yearly cycle, but stl
		// needs more history than that to score with it.
		const model = `name: monthly
source:
  connection: duckdb-semantic
  table: |
    (
      SELECT DATE '2022-01-01' + to_months(CAST(i AS INTEGER)) AS d,
             CASE WHEN i = 36 THEN 5000 ELSE 500 + 200 * sin(2 * pi() * i / 12) + (i * 37) % 11 END AS amount
      FROM range(37) AS r(i)
    ) AS monthly
dimensions:
  - name: d
    type: time
    granularities:
      month: date_trunc('month', d)
metrics:
  - name: revenue
    expression: sum(amount)
`
		require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "monthly.yml"), []byte(model), 0o600))
		out, code := runSemanticCommandCapturingStdout(t, "anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "monthly", "--metric", "revenue", "--time", "d:month", "--method", "stl", "--last", "1", "--output", "json")
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		require.Len(t, report.Anomalies, 1)
		assert.Equal(t, "2025-01-01", report.Anomalies[0].Time)
	})

	t.Run("skips a segment whose only rows are in a cut-off week", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		// FR has rows only from Monday to Wednesday of the week of 2026-04-13.
		model := strings.NewReplacer(
			"name: orders", "name: orders_fr",
			"(VALUES ('US'), ('DE'))", "(VALUES ('US'), ('DE'), ('FR'))",
			"WHERE i <> 110", "WHERE i <> 110 AND (country <> 'FR' OR i BETWEEN 102 AND 104)",
		).Replace(semanticAnomalyOrdersModel)
		require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders_fr.yml"), []byte(model), 0o600))
		out, code := runSemanticCommandCapturingStdout(t, "anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders_fr", "--metric", "revenue", "--time", "order_date:week", "--dimension", "country", "--end-date", "2026-04-15", "--output", "json")
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		require.Len(t, report.Series, 3, "the total, DE, and US")
		for _, s := range report.Series {
			assert.NotEqual(t, "FR", s.Dimensions["country"])
		}
	})

	t.Run("rejects an unknown method", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, append(base, "--method", "prophet", "--output", "json")...)
		require.Equal(t, 1, code, out)
		assert.Contains(t, out, `unknown anomaly detection method \"prophet\"`)
	})
}

func TestAnomalyTimeAndStep(t *testing.T) {
	t.Parallel()
	got, err := anomalyTime(civil.Date{Year: 2026, Month: 3, Day: 1})
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), got)
	got, err = anomalyTime(civil.DateTime{Date: civil.Date{Year: 2026, Month: 3, Day: 1}, Time: civil.Time{Hour: 6}})
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 3, 1, 6, 0, 0, 0, time.UTC), got)

	// A plain date means the day in the time zone of the buckets.
	for _, zone := range []*time.Location{time.UTC, time.FixedZone("", -5*3600), time.FixedZone("", 3*3600)} {
		day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, zone) }
		w := bucketWindow{
			start:     time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC),
			endBefore: time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC),
			now:       time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		}
		var complete []int
		for d := 1; d <= 10; d++ {
			if w.complete(anomaly.Step{Duration: 24 * time.Hour}, day(d)) {
				complete = append(complete, d)
			}
		}
		assert.Equal(t, []int{4, 5, 6, 7}, complete, zone)
	}

	// January and March without February: the missing month counts as zero.
	months := []fetchedSeries{{times: []time.Time{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}}}
	step, err := anomalyStep(months, "month")
	require.NoError(t, err)
	assert.Equal(t, anomaly.Step{Months: 1}, step)
	step, err = anomalyStep(months, "")
	require.NoError(t, err)
	assert.Equal(t, anomaly.Step{Duration: 59 * 24 * time.Hour}, step, "without a granularity, the gap sets the step")
}

func TestSemanticAnomalies_DuckDBDetectionFlags(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "orders.yml"), []byte(semanticAnomalyOrdersModel), 0o600))
	base := []string{"anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "orders", "--metric", "revenue", "--time", "order_date:day", "--output", "json"}
	run := func(t *testing.T, args ...string) (semanticAnomalyReport, []string) {
		t.Helper()
		out, code := runSemanticCommandCapturingStdout(t, append(base, args...)...)
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		times := make([]string, 0, len(report.Anomalies))
		for _, a := range report.Anomalies {
			times = append(times, a.Time)
		}
		return report, times
	}

	t.Run("direction and minimum change filter the anomalies", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		_, times := run(t, "--direction", "spike")
		assert.Equal(t, []string{"2026-02-10"}, times)
		_, times = run(t, "--direction", "drop")
		assert.Equal(t, []string{"2026-04-21"}, times)
		_, times = run(t, "--min-change", "1.5")
		assert.Equal(t, []string{"2026-02-10"}, times, "the outage is a 100% change and the spike a larger one")
	})

	t.Run("passes method parameters", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		report, _ := run(t, "--method", "ewma", "--param", "alpha=0.5")
		assert.Equal(t, anomaly.MethodEWMA, report.Method)
		assert.InDelta(t, anomaly.DefaultThreshold(anomaly.MethodEWMA), report.Threshold, 1e-9)
	})

	t.Run("rejects parameters the method does not take", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		out, code := runSemanticCommandCapturingStdout(t, append(base, "--method", "ewma", "--param", "window=7")...)
		require.Equal(t, 1, code, out)
		assert.Contains(t, out, `unknown parameter \"window\" for method ewma`)
	})
}

// Day 40, 2025-02-10, doubles market A's conversion rate and quadruples B's.
// A has nine times B's visits, so it explains about three quarters of the
// total's rise. All rows are at noon, and 2025-02-11 has no rows.
const semanticAnomalyVisitsModel = `name: visits
source:
  connection: duckdb-semantic
  table: |
    (
      SELECT TIMESTAMP '2025-01-01 12:00:00' + INTERVAL (d) DAY AS ts, market,
             base + (d * 37) % 11 AS visits,
             CAST((base + (d * 37) % 11) * CASE WHEN d = 40 THEN spike ELSE 0.1 END AS INTEGER) AS converted
      FROM range(41) AS r(d),
           (VALUES ('A', 900, 0.2), ('B', 100, 0.4), (NULL, 5, 0.1), ('null', 5, 0.1)) AS m(market, base, spike)
    ) AS visits
dimensions:
  - name: ts
    type: time
    granularities:
      day: date_trunc('day', ts)
  - name: market
    type: string
metrics:
  - name: visits
    expression: sum(visits)
  - name: conversion
    expression: sum(converted) / sum(visits)
`

func TestSemanticAnomalies_DuckDBDriversAndEndDate(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
	skipSemanticDuckDBTest(t)
	root := writeSemanticTestRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(root, "semantic", "visits.yml"), []byte(semanticAnomalyVisitsModel), 0o600))
	run := func(t *testing.T, args ...string) semanticAnomalyReport {
		t.Helper()
		base := []string{"anomalies", "--config-file", filepath.Join(root, ".bruin.yml"), "--model", "visits", "--time", "ts:day", "--last", "1", "--output", "json"}
		out, code := runSemanticCommandCapturingStdout(t, append(base, args...)...)
		require.Equal(t, 0, code, out)
		var report semanticAnomalyReport
		require.NoError(t, json.Unmarshal([]byte(out), &report))
		return report
	}

	t.Run("weights the drivers of a rate by segment size, and keeps a date's noon rows", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		report := run(t, "--metric", "conversion", "--dimension", "market", "--end-date", "2025-02-10")
		assert.Equal(t, "2025-02-10", report.LatestBucket)
		require.Len(t, report.Series, 5, "NULL and 'null' are different markets")
		require.NotEmpty(t, report.Anomalies)
		total := report.Anomalies[0]
		require.Nil(t, total.Dimensions)
		assert.Equal(t, "2025-02-10", total.Time)
		require.Len(t, total.Drivers, 2)
		assert.Equal(t, map[string]string{"market": "A"}, total.Drivers[0].Dimensions)
		assert.InDelta(t, 0.75, total.Drivers[0].Share, 0.08)
		assert.Equal(t, map[string]string{"market": "B"}, total.Drivers[1].Dimensions)
		assert.InDelta(t, 0.25, total.Drivers[1].Share, 0.08)
	})

	t.Run("checks a latest day without rows up to the end date", func(t *testing.T) { //nolint:paralleltest // runSemanticCommandCapturingStdout swaps the global os.Stdout
		report := run(t, "--metric", "visits", "--end-date", "2025-02-11")
		assert.Equal(t, "2025-02-11", report.LatestBucket)
		require.Len(t, report.Anomalies, 1)
		assert.Equal(t, "2025-02-11", report.Anomalies[0].Time)
		assert.Equal(t, "drop", report.Anomalies[0].Direction)
		assert.Zero(t, report.Anomalies[0].Value)
	})
}
