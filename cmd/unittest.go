package cmd

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/date"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/unittest"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

// UnitTest runs unit tests for SQL assets. The path may point at a single asset
// or a whole pipeline (in which case every asset that defines unit_tests is
// tested). Each test injects mocked inputs as inline CTEs and runs as a single
// read-only SELECT either against the asset's configured warehouse connection
// (engine: warehouse, the default) or locally in an isolated in-memory DuckDB
// instance via SQL transpilation (engine: duckdb).
func UnitTest() *cli.Command {
	return &cli.Command{
		Name:                      "unit-test",
		Usage:                     "run unit tests for SQL assets against their warehouse or locally in DuckDB",
		ArgsUsage:                 "[path to an asset or a pipeline]",
		DisableSliceFlagSeparator: true,
		Flags: []cli.Flag{
			startDateFlag,
			endDateFlag,
			&cli.StringSliceFlag{
				Name:  "var",
				Usage: "override pipeline variables with custom values",
			},
			&cli.StringFlag{
				Name:  "environment",
				Usage: "the environment to use when resolving connections for warehouse-engine tests",
			},
			&cli.StringFlag{
				Name:  "engine",
				Usage: "override the execution engine for all tests (warehouse or duckdb)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			inputPath := c.Args().Get(0)
			if inputPath == "" {
				inputPath = "."
			}

			engineOverride := ""
			if raw := strings.TrimSpace(c.String("engine")); raw != "" {
				parsed, err := pipeline.ParseUnitTestEngine(raw)
				if err != nil {
					printError(err, "", "Invalid --engine flag:")
					return cli.Exit("", 1)
				}
				engineOverride = parsed
			}

			if vars := c.StringSlice("var"); len(vars) > 0 {
				DefaultPipelineBuilder.AddPipelineMutator(variableOverridesMutator(vars))
			}

			startDate, err := date.ParseTime(c.String("start-date"))
			if err != nil {
				errorPrinter.Printf("Please give a valid start date (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).\n")
				return cli.Exit("", 1)
			}
			endDate, err := date.ParseTime(c.String("end-date"))
			if err != nil {
				errorPrinter.Printf("Please give a valid end date (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).\n")
				return cli.Exit("", 1)
			}

			// A single asset path tests just that asset; any directory (including
			// the default ".") tests every pipeline found beneath it, so CI can run
			// a whole repo's unit tests in one call.
			targets, err := collectUnitTestTargets(ctx, inputPath)
			if err != nil {
				printError(err, "", "Failed to resolve the unit tests to run:")
				return cli.Exit("", 1)
			}
			if !anyPipelineHasUnitTests(targets) {
				fmt.Println("No unit tests found.")
				return nil
			}

			parser, err := sqlparser.NewSQLParser(false)
			if err != nil {
				printError(err, "", "Failed to initialize the SQL parser:")
				return cli.Exit("", 1)
			}
			defer parser.Close()
			if err := parser.Start(); err != nil {
				printError(err, "", "Failed to start the SQL parser:")
				return cli.Exit("", 1)
			}

			runner := &unitTestRunner{
				parser:         parser,
				inputPath:      inputPath,
				environment:    c.String("environment"),
				engineOverride: engineOverride,
				startDate:      startDate,
				endDate:        endDate,
			}
			defer runner.Close()

			passed, failed := 0, 0
			for _, target := range targets {
				macroContent, err := jinja.LoadMacros(pipelineBuilderFs, target.pipeline.MacrosPath)
				if err != nil {
					printError(err, "", "Failed to load macros:")
					return cli.Exit("", 1)
				}
				schemas := assetColumnSchemas(target.pipeline)
				for _, asset := range target.assets {
					p, f := runner.runAsset(ctx, target.pipeline, asset, macroContent, schemas)
					passed += p
					failed += f
				}
			}

			fmt.Printf("\n%d passed, %d failed\n", passed, failed)
			if failed > 0 {
				return cli.Exit("", 1)
			}
			return nil
		},
	}
}

// unitTestRunner holds shared execution state for a unit-test run and lazily
// initializes either the local DuckDB sandbox or the warehouse connection
// manager only when a test actually uses that engine.
type unitTestRunner struct {
	parser         unittest.Rewriter
	inputPath      string
	environment    string
	engineOverride string
	startDate      time.Time
	endDate        time.Time

	duckClient  *duck.Client
	connections *assetConnectionResolver
}

func (r *unitTestRunner) Close() {
	if r.duckClient != nil {
		r.duckClient.Close()
	}
}

func (r *unitTestRunner) localDuckDB() (*duck.Client, error) {
	if r.duckClient == nil {
		client, err := duck.NewUnitTestClient()
		if err != nil {
			return nil, fmt.Errorf("failed to initialize local DuckDB for unit tests: %w", err)
		}
		r.duckClient = client
	}
	return r.duckClient, nil
}

func (r *unitTestRunner) warehouseQuerier(ctx context.Context, pl *pipeline.Pipeline, asset *pipeline.Asset) (schemaQuerier, error) {
	if r.connections == nil {
		manager, err := resolveConnectionManager(ctx, r.inputPath, r.environment)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve asset connections: %w", err)
		}
		r.connections = newAssetConnectionResolver(manager)
	}
	connName, err := pl.GetConnectionNameForAsset(asset)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve connection: %w", err)
	}
	conn, err := r.connections.Resolve(ctx, asset.Type, connName)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve connection %q: %w", connName, err)
	}
	querier, ok := conn.(schemaQuerier)
	if !ok {
		return nil, fmt.Errorf("connection %q is missing or cannot run queries", connName)
	}
	return querier, nil
}

func (r *unitTestRunner) resolveEngine(test pipeline.UnitTest) (string, error) {
	if r.engineOverride != "" {
		return r.engineOverride, nil
	}
	return pipeline.ParseUnitTestEngine(test.Engine)
}

func (r *unitTestRunner) runAsset(ctx context.Context, pl *pipeline.Pipeline, asset *pipeline.Asset, macroContent string, schemas map[string][]pipeline.Column) (passed, failed int) {
	if len(asset.UnitTests) == 0 {
		return 0, 0
	}

	dialect, err := sqlparser.AssetTypeToDialect(asset.Type)
	if err != nil {
		errorPrinter.Printf("ERROR  %s — unit tests are only supported for SQL assets (type %q)\n", asset.Name, asset.Type)
		return 0, len(asset.UnitTests)
	}

	for _, test := range asset.UnitTests {
		result, err := r.evaluate(ctx, dialect, pl, asset, test, macroContent, schemas)
		if reportUnitTestResult(asset.Name, test.Name, result, err) {
			passed++
		} else {
			failed++
		}
	}
	return passed, failed
}

func (r *unitTestRunner) evaluate(ctx context.Context, dialect string, pl *pipeline.Pipeline, asset *pipeline.Asset, test pipeline.UnitTest, macroContent string, schemas map[string][]pipeline.Column) (*unittest.UnitTestResult, error) {
	engine, err := r.resolveEngine(test)
	if err != nil {
		return nil, err
	}

	inputs, err := unittest.ResolveFixtures(pl.Fixtures, test)
	if err != nil {
		return nil, err
	}
	test.Inputs = inputs

	renderedSQL, err := renderAssetSQLForTest(ctx, pl, asset, r.startDate, r.endDate, macroContent, test, engine)
	if err != nil {
		return nil, fmt.Errorf("failed to render: %w", err)
	}

	var (
		querier     schemaQuerier
		baseSQL     string
		execDialect string
	)
	if engine == pipeline.UnitTestEngineDuckDB {
		querier, err = r.localDuckDB() //nolint:contextcheck // the in-memory DuckDB client takes no context to open
		if err != nil {
			return nil, err
		}
		baseSQL, err = unittest.BuildDuckDBQuery(r.parser, dialect, renderedSQL, test, schemas)
		if err != nil {
			return nil, err
		}
		execDialect = "duckdb"
	} else {
		querier, err = r.warehouseQuerier(ctx, pl, asset)
		if err != nil {
			return nil, err
		}
		baseSQL, err = unittest.BuildWarehouseQuery(r.parser, dialect, renderedSQL, test, schemas)
		if err != nil {
			return nil, err
		}
		execDialect = dialect
	}

	var failures []string

	// Final output, skipped only when the test asserts CTEs but no final rows/count.
	if assertsFinalOutput(test.Expected) {
		qr, err := querier.SelectWithSchema(ctx, &query.Query{Query: baseSQL})
		if err != nil {
			return nil, err
		}
		if res := unittest.CompareResult(test.Expected, qr.Columns, qr.Rows); !res.Passed {
			failures = append(failures, "final output: "+res.Message)
		}
	}

	// Intermediate CTE assertions, in a stable order.
	for _, name := range sortedCTENames(test.Expected.CTEs) {
		cteSQL, err := r.parser.SelectFromCTE(baseSQL, execDialect, name)
		if err != nil {
			return nil, fmt.Errorf("cte %q: %w", name, err)
		}
		qr, err := querier.SelectWithSchema(ctx, &query.Query{Query: cteSQL})
		if err != nil {
			return nil, fmt.Errorf("cte %q: %w", name, err)
		}
		cteExp := test.Expected.CTEs[name]
		expected := pipeline.UnitTestExpected{
			Rows:  cteExp.Rows,
			Count: cteExp.Count,
			Match: cteExp.Match,
			Order: cteExp.Order,
		}
		if res := unittest.CompareResult(expected, qr.Columns, qr.Rows); !res.Passed {
			failures = append(failures, fmt.Sprintf("cte %q: %s", name, res.Message))
		}
	}

	if len(failures) > 0 {
		return &unittest.UnitTestResult{Message: strings.Join(failures, "\n")}, nil
	}
	return &unittest.UnitTestResult{Passed: true}, nil
}

// unitTestTarget is a built pipeline and the assets within it to test.
type unitTestTarget struct {
	pipeline *pipeline.Pipeline
	assets   []*pipeline.Asset
}

// collectUnitTestTargets resolves inputPath to the pipelines and assets to run
// unit tests for. A path pointing at a single asset tests only that asset; a
// directory path discovers every pipeline beneath it (matching `bruin validate`).
func collectUnitTestTargets(ctx context.Context, inputPath string) ([]unitTestTarget, error) {
	if !isPathReferencingAsset(inputPath) {
		pipelinePaths, err := path.GetPipelinePaths(inputPath, PipelineDefinitionFiles)
		if err != nil {
			return nil, err
		}
		if len(pipelinePaths) == 0 {
			return nil, fmt.Errorf("no pipelines found under %q", inputPath)
		}
		targets := make([]unitTestTarget, 0, len(pipelinePaths))
		for _, p := range pipelinePaths {
			pl, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, p, pipeline.WithMutate())
			if err != nil {
				return nil, fmt.Errorf("failed to build pipeline %q: %w", p, err)
			}
			targets = append(targets, unitTestTarget{pipeline: pl, assets: pl.Assets})
		}
		return targets, nil
	}

	pipelinePath, err := path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles)
	if err != nil {
		return nil, fmt.Errorf("failed to find the pipeline this asset belongs to: %w", err)
	}
	pl, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithMutate())
	if err != nil {
		return nil, fmt.Errorf("failed to build the pipeline: %w", err)
	}
	asset := pl.GetAssetByPath(inputPath)
	if asset == nil {
		return nil, fmt.Errorf("failed to find asset at %q", inputPath)
	}
	return []unitTestTarget{{pipeline: pl, assets: []*pipeline.Asset{asset}}}, nil
}

func anyPipelineHasUnitTests(targets []unitTestTarget) bool {
	for _, target := range targets {
		for _, a := range target.assets {
			if len(a.UnitTests) > 0 {
				return true
			}
		}
	}
	return false
}

// assetColumnSchemas indexes each asset's declared columns by name so the unit
// test builder can cast mocked inputs and synthesize zero-row stubs for
// unmocked upstream reads.
func assetColumnSchemas(pl *pipeline.Pipeline) map[string][]pipeline.Column {
	out := make(map[string][]pipeline.Column, len(pl.Assets))
	for _, a := range pl.Assets {
		if len(a.Columns) > 0 {
			out[a.Name] = a.Columns
		}
	}
	return out
}

// resolveConnectionManager loads the project config and builds the connection
// manager used to resolve a SQL asset's connection for warehouse-engine tests.
func resolveConnectionManager(ctx context.Context, pipelinePath, env string) (config.ConnectionAndDetailsGetter, error) {
	repoRoot, err := git.FindRepoFromPath(pipelinePath)
	if err != nil {
		return nil, fmt.Errorf("failed to find the git repository root: %w", err)
	}
	configFilePath := filepath.Join(repoRoot.Path, ".bruin.yml")
	cm, err := config.LoadOrCreate(afero.NewOsFs(), configFilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to load the config: %w", err)
	}
	if env != "" {
		if err := cm.SelectEnvironment(env); err != nil {
			return nil, fmt.Errorf("failed to use the environment %q: %w", env, err)
		}
	}
	ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, configFilePath)
	ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, cm.SelectedEnvironmentName)
	manager, errs := connectionManagerFromConfig(ctx, cm, makeLogger(false))
	if len(errs) > 0 {
		return nil, errs[0]
	}
	return manager, nil
}

// assertsFinalOutput reports whether the test pins the asset's final output. A
// test that only lists ctes (no rows/count) needs no final-query run.
func assertsFinalOutput(e pipeline.UnitTestExpected) bool {
	return e.Rows != nil || e.Count != nil || len(e.CTEs) == 0
}

func sortedCTENames(ctes map[string]pipeline.UnitTestCTEExpected) []string {
	names := make([]string, 0, len(ctes))
	for name := range ctes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// reportUnitTestResult prints the PASS/FAIL/ERROR line for one test (with an
// expected-vs-actual diff on failure) and reports whether it passed.
func reportUnitTestResult(assetName, testName string, result *unittest.UnitTestResult, err error) bool {
	switch {
	case err != nil:
		errorPrinter.Printf("ERROR  %s :: %s — %v\n", assetName, testName, err)
		return false
	case result.Passed:
		successPrinter.Printf("PASS   %s :: %s\n", assetName, testName)
		return true
	default:
		errorPrinter.Printf("FAIL   %s :: %s\n", assetName, testName)
		for _, line := range strings.Split(strings.TrimRight(result.Message, "\n"), "\n") {
			fmt.Printf("         %s\n", line)
		}
		return false
	}
}

// renderAssetSQLForTest renders the asset SQL with Jinja (macros + dates and any
// per-test variable overrides), returning the single rendered statement.
func renderAssetSQLForTest(ctx context.Context, pl *pipeline.Pipeline, asset *pipeline.Asset, startDate, endDate time.Time, macroContent string, test pipeline.UnitTest, engine string) (string, error) {
	// Test-level variables override the pipeline's for this render only.
	if len(test.Variables) > 0 {
		original := pl.Variables
		pl.Variables = mergeVariables(original, test.Variables)
		defer func() { pl.Variables = original }()
	}

	// A test-level execution_time also pins the run's execution date for Jinja
	// so it matches the frozen SQL clock; otherwise use the default. The DuckDB
	// engine freezes the clock in UTC, while the warehouse engine freezes it
	// with the offset as written, so the Jinja date follows the same choice.
	execDate := defaultExecutionDate
	if test.ExecutionTime != "" {
		t, err := parseTestExecutionTime(test.ExecutionTime, engine)
		if err != nil {
			return "", err
		}
		execDate = t
	}

	runCtx := context.WithValue(ctx, pipeline.RunConfigStartDate, startDate)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, endDate)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, execDate)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigRunID, "unit-test")

	renderer := jinja.NewRendererWithStartEndDatesAndMacros(&startDate, &endDate, &execDate, pl.Name, "unit-test", pl.Variables.Value(), macroContent)
	forAsset, err := renderer.CloneForAsset(runCtx, pl, asset)
	if err != nil {
		return "", err
	}

	extractor := &query.WholeFileExtractor{Fs: fs, Renderer: forAsset}
	queries, err := extractor.ExtractQueriesFromString(asset.ExecutableFile.Content)
	if err != nil {
		return "", err
	}
	if len(queries) != 1 {
		return "", fmt.Errorf("unit tests require a single-statement SQL asset, but %q produced %d statements", asset.Name, len(queries))
	}
	return queries[0].Query, nil
}

// mergeVariables returns a copy of base with the given overrides applied as each
// variable's default value, introducing variables base does not declare, without
// mutating base.
func mergeVariables(base pipeline.Variables, overrides map[string]any) pipeline.Variables {
	merged := make(pipeline.Variables, len(base)+len(overrides))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range overrides {
		entry := map[string]any{}
		if existing, ok := base[k]; ok {
			for ek, ev := range existing {
				entry[ek] = ev
			}
		}
		entry["default"] = v
		merged[k] = entry
	}
	return merged
}

// parseTestExecutionTime parses a test's execution_time for the Jinja render:
// normalized to UTC for the DuckDB engine, kept in its written offset for the
// warehouse engine.
func parseTestExecutionTime(raw, engine string) (time.Time, error) {
	if engine == pipeline.UnitTestEngineDuckDB {
		if t, ok := unittest.ParseExecutionTimeUTC(raw); ok {
			return t, nil
		}
		if t, err := date.ParseTime(raw); err == nil {
			return t.UTC(), nil
		}
		return time.Time{}, fmt.Errorf("invalid execution_time %q", raw)
	}
	if t, err := date.ParseTime(raw); err == nil {
		return t, nil
	}
	if t, ok := unittest.ParseExecutionTimeUTC(raw); ok {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("invalid execution_time %q", raw)
}
