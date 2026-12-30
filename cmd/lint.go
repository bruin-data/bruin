package cmd

import (
	"context"
	"fmt"
	"io"
	"os"
	path2 "path"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/python"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/telemetry"
	"github.com/fatih/color"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

var ErrExcludeTagNotSupported = errors.New("exclude-tag flag is not supported for asset-only validation")

// createPipelineFinderWithExclusions creates a pipeline finder function that excludes specified paths.
func createPipelineFinderWithExclusions(excludePaths []string) func(string, []string) ([]string, error) {
	return func(root string, pipelineDefinitionFile []string) ([]string, error) {
		return path.GetPipelinePathsWithExclusions(root, pipelineDefinitionFile, excludePaths)
	}
}

type jinjaRenderedMaterializer struct {
	renderer     *jinja.Renderer
	materializer queryMaterializer
}

func (j jinjaRenderedMaterializer) Render(asset *pipeline.Asset, query string) (string, error) {
	materialized, err := j.materializer.Render(asset, query)
	if err != nil {
		return "", err
	}

	return j.renderer.Render(materialized)
}

func Lint(isDebug *bool) *cli.Command {
	return &cli.Command{
		Name:                      "validate",
		Usage:                     "validate the bruin pipeline configuration for all the pipelines in a given directory",
		ArgsUsage:                 "[path to pipelines]",
		DisableSliceFlagSeparator: true,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the environment to use",
			},
			&cli.BoolFlag{
				Name:    "force",
				Aliases: []string{"f"},
				Usage:   "force the validation even if the environment is a production environment",
			},
			&cli.StringFlag{
				Name:    "output",
				Aliases: []string{"o"},
				Usage:   "the output type, possible values are: plain, json",
			},
			&cli.BoolFlag{
				Name:  "exclude-warnings",
				Usage: "exclude warning validations from the output",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.StringFlag{
				Name:  "exclude-tag",
				Usage: "exclude assets with the given tag from the validation",
			},
			&cli.StringSliceFlag{
				Name:  "var",
				Usage: "override pipeline variables with custom values",
			},
			&cli.StringFlag{
				Name:  "variant",
				Usage: "variant name to materialize for variant pipelines",
			},
			&cli.BoolFlag{
				Name:  "fast",
				Usage: "run fast checks including local SQL validation, skipping warehouse dry runs and agent policies",
			},
			&cli.StringSliceFlag{
				Name:  "exclude-paths",
				Usage: "exclude the given list of paths from the folders that are searched during validation",
			},
			&cli.BoolFlag{
				Name:  "full-refresh",
				Usage: "validate with full refresh mode enabled",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			// if the output is JSON then we intend to discard all the nicer pretty-print statements
			// and only print the JSON output directly to the stdout
			if c.String("output") == "json" {
				color.Output = io.Discard
			} else {
				fmt.Println()
			}

			variantName := c.String("variant")
			vars := c.StringSlice("var")
			if len(vars) > 0 {
				DefaultPipelineBuilder.AddPipelineMutator(variableOverridesMutator(vars))
			}

			runID := time.Now().Format("2006_01_02_15_04_05")
			if os.Getenv("BRUIN_RUN_ID") != "" {
				runID = os.Getenv("BRUIN_RUN_ID")
			}

			fullRefresh := c.Bool("full-refresh")
			lintCtx := context.WithValue(ctx, pipeline.RunConfigFullRefresh, fullRefresh)
			// Keep each DuckDB file open across checks, as a run does, instead of reopening it per query.
			lintCtx, closeDuckDB := duck.WithConnectionReuse(lintCtx)
			defer closeDuckDB()

			renderer := jinja.NewRendererWithStartEndDates(&defaultStartDate, &defaultEndDate, &defaultExecutionDate, "<bruin-validation>", runID, nil)
			DefaultPipelineBuilder.AddAssetMutator(renderAssetParamsMutator(renderer))

			logger := makeLogger(*isDebug)

			repoOrAsset := c.Args().Get(0)
			if repoOrAsset == "" {
				repoOrAsset = "."
			}
			rootPath := repoOrAsset
			asset := ""
			if isPathReferencingAsset(repoOrAsset) {
				asset = repoOrAsset
				pipelineRootFromAsset, err := path.GetPipelineRootFromTask(repoOrAsset, PipelineDefinitionFiles)
				if err != nil {
					printError(err, c.String("output"), "Failed to find the pipeline root for the given asset")
					return cli.Exit("", 1)
				}
				rootPath = pipelineRootFromAsset
			}

			logger.Debugf("using root path '%s'", rootPath)

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				repoRoot, err := git.FindRepoFromPath(rootPath)
				if err != nil {
					printError(err, c.String("output"), "Failed to find the git repository root")
					return cli.Exit("", 1)
				}
				logger.Debugf("found repo root '%s'", repoRoot.Path)

				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			cm, err := loadConfig(afero.NewOsFs(), configFilePath, c.String("config-file") != "")
			if err != nil {
				printError(err, c.String("output"), fmt.Sprintf("Failed to load the config file at '%s'", configFilePath))
				return cli.Exit("", 1)
			}

			logger.Debugf("loaded the config from path '%s'", configFilePath)

			err = switchEnvironment(c.String("environment"), c.Bool("force"), cm, os.Stdin)
			if err != nil {
				return err
			}

			logger.Debugf("switched to the environment '%s'", cm.SelectedEnvironmentName)
			// Validation keeps the declared asset names, while the SQL may use the prefixed ones.
			lintCtx = context.WithValue(lintCtx, pipeline.RunConfigValidationNamePrefix, cm.SelectedEnvironment.NamePrefix())

			ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, configFilePath)
			ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, cm.SelectedEnvironmentName)
			connectionManager, errs := connectionManagerFromConfig(ctx, cm, logger)
			if len(errs) > 0 {
				printErrors(errs, c.String("output"), "Failed to register connections")
				return cli.Exit("", 1)
			}

			logger.Debugf("built the connection manager instance")
			builder := &ingestrDestinationBuilder{inner: DefaultPipelineBuilder, connections: connectionManager}

			var parser sqlparser.Parser
			var hookHoister pipeline.DeclareHoister
			if p, err := sqlparser.NewSQLParser(false); err != nil {
				printError(err, c.String("output"), "Could not initialize sql parser")
			} else {
				parser = p
				hookHoister = p
				defer p.Close()
			}

			rules, err := lint.GetRules(fs, &git.RepoFinder{}, c.Bool("exclude-warnings"), parser, true)
			if err != nil {
				printError(err, c.String("output"), "An error occurred while building the validation rules")

				return cli.Exit("", 1)
			}

			rules = append(rules, queryValidatorRules(logger, cm, connectionManager, fullRefresh, hookHoister, c.Bool("exclude-warnings"))...)
			rules = append(rules, lint.GetCustomCheckQueryDryRunRule(connectionManager, renderer))
			rules = append(rules, lint.GetHookQueryDryRunRule(connectionManager))
			rules = append(rules, lint.GetSemanticQueryDryRunRule(fs, &git.RepoFinder{}, connectionManager))
			rules = append(rules, lint.GetInferenceCheckPlatformRule(connectionManager))
			rules = append(rules, SeedAssetsValidator)

			lintCtx = lint.WithPolicyRoot(lintCtx, rootPath)
			if c.Bool("fast") {
				rules = lint.FilterRulesBySpeed(rules, true)
				logger.Debugf("filtered to %d fast rules", len(rules))
			} else {
				lintCtx = lint.WithAgentPolicies(lintCtx, connectionManager)
				logger.Debugf("successfully loaded %d rules", len(rules))
			}

			lintCtx = context.WithValue(lintCtx, pipeline.RunConfigStartDate, defaultStartDate)
			lintCtx = context.WithValue(lintCtx, pipeline.RunConfigEndDate, defaultEndDate)
			lintCtx = context.WithValue(lintCtx, pipeline.RunConfigExecutionDate, defaultExecutionDate)
			lintCtx = context.WithValue(lintCtx, pipeline.RunConfigRunID, runID)
			bynameCache := byname.NewTypedCache(tableColumnsFetcher(connectionManager))
			bynameCache.Describe = queryColumnsDescriber(connectionManager)
			bynameCache.Full = tableSchemaFetcher(connectionManager)
			bynameCache.Adder = columnAdder(connectionManager)
			bynameCache.Validating = true
			lintCtx = byname.WithCache(lintCtx, bynameCache)

			// Create a pipeline finder that respects exclude paths
			excludePaths := c.StringSlice("exclude-paths")
			pipelineFinder := createPipelineFinderWithExclusions(excludePaths)

			var result *lint.PipelineAnalysisResult
			var errr error
			if asset == "" {
				logger.Debugf("running %d rules for pipeline validation", len(rules))
				infoPrinter.Printf("Validating pipelines in '%s' for '%s' environment...\n", rootPath, cm.SelectedEnvironmentName)

				switch {
				case variantName != "":
					// Single-variant path: wrap the builder so every per-pipeline
					// build inside Linter.Lint gets WithVariant injected. Non-
					// variant pipelines no-op on WithVariant, so mixed projects
					// work too.
					linter := lint.NewLinter(pipelineFinder, &ingestrDestinationBuilder{inner: &variantInjectingBuilder{inner: DefaultPipelineBuilder, variantName: variantName}, connections: connectionManager}, rules, logger, parser)
					result, errr = linter.Lint(lintCtx, rootPath, PipelineDefinitionFiles, c)
				default:
					// No --variant flag. Probe paths first; only take the fan-out
					// path when at least one pipeline declares variants. Otherwise
					// stay on Linter.Lint so its telemetry/stats logic runs.
					pipelinePaths, perr := pipelineFinder(rootPath, PipelineDefinitionFiles)
					if perr != nil {
						printError(perr, c.String("output"), "Failed to find pipelines")
						return cli.Exit("", 1)
					}
					anyVariants := false
					for _, p := range pipelinePaths {
						probe, err := DefaultPipelineBuilder.CreatePipelineFromPath(lintCtx, p, pipeline.WithOnlyPipeline())
						if err != nil {
							printError(err, c.String("output"), "Failed to inspect pipeline")
							return cli.Exit("", 1)
						}
						if len(probe.Variants) > 0 {
							anyVariants = true
							break
						}
					}
					if !anyVariants {
						linter := lint.NewLinter(pipelineFinder, builder, rules, logger, parser)
						result, errr = linter.Lint(lintCtx, rootPath, PipelineDefinitionFiles, c)
						break
					}

					// Fan-out: each path expands to one or more materialized
					// pipelines via the plural builder method.
					var pipelines []*pipeline.Pipeline
					for _, p := range pipelinePaths {
						pls, err := DefaultPipelineBuilder.CreatePipelinesFromPath(lintCtx, p, pipeline.WithMutate())
						if err != nil {
							printError(err, c.String("output"), "Failed to load pipeline")
							return cli.Exit("", 1)
						}
						for _, pl := range pls {
							python.InferIngestrDestinations(pl, connectionManager)
						}
						pipelines = append(pipelines, pls...)
					}
					// Mirror Linter.Lint's stats + telemetry so the fan-out
					// path doesn't drop the validate_assets event.
					excludeTag := c.String("exclude-tag")
					excludedAssets := 0
					assetStats := make(map[string]int)
					for _, p := range pipelines {
						for _, a := range p.Assets {
							if lint.ContainsTag(a.Tags, excludeTag) {
								excludedAssets++
							}
							assetStats[string(a.Type)]++
						}
					}
					telemetry.SendEventWithAssetStats("validate_assets", assetStats, c)
					lintCtxFanout := context.WithValue(lintCtx, lint.ExcludeTagKey, excludeTag)
					lintCtxFanout = context.WithValue(lintCtxFanout, lint.AssetWithExcludeTagCountKey, excludedAssets)

					linter := lint.NewLinter(pipelineFinder, builder, rules, logger, parser)
					result, errr = linter.LintPipelines(lintCtxFanout, pipelines)
				}
			} else {
				excludeTag := c.String("exclude-tag")
				if excludeTag != "" {
					printError(ErrExcludeTagNotSupported, c.String("output"), "Exclude tag flag is not supported for asset-only validation")
					return cli.Exit("", 1)
				}
				// Filter to asset-level and cross-pipeline rules
				// LintAsset will automatically check for URI dependencies and only run cross-pipeline rules when needed
				filteredRules := lint.FilterRulesByLevel(rules, lint.LevelAsset)
				crossPipelineRules := lint.FilterRulesByLevel(rules, lint.LevelCrossPipeline)
				filteredRules = append(filteredRules, crossPipelineRules...)
				linter := lint.NewLinter(pipelineFinder, builder, filteredRules, logger, parser)
				logger.Debugf("running %d rules for asset-only validation", len(filteredRules))

				// Repo root lets cross-pipeline URI deps resolve against sibling pipelines.
				crossPipelineRoot := ""
				if repoRoot, repoErr := git.FindRepoFromPath(rootPath); repoErr != nil {
					logger.Debugf("could not find repo root for cross-pipeline resolution, falling back to '%s': %v", rootPath, repoErr)
				} else {
					crossPipelineRoot = repoRoot.Path
				}
				result, errr = linter.LintAsset(lintCtx, rootPath, PipelineDefinitionFiles, asset, c, crossPipelineRoot)
			}

			printer := lint.Printer{RootCheckPath: rootPath}
			if errr != nil || result == nil {
				printError(errr, c.String("output"), "An error occurred")
				return cli.Exit("", 1)
			}

			if strings.ToLower(strings.TrimSpace(c.String("output"))) == "json" {
				err = printer.PrintJSON(result)
				if err != nil {
					printError(err, c.String("output"), "An error occurred")
					return cli.Exit("", 1)
				}
				return nil
			}

			err = reportLintErrors(result, err, printer, asset)
			if err != nil {
				printError(err, c.String("output"), "An error occurred")
				return cli.Exit("", 1)
			}
			return nil
		},
	}
}

func reportLintErrors(result *lint.PipelineAnalysisResult, err error, printer lint.Printer, asset string) error {
	if err != nil {
		errorPrinter.Println("\nAn error occurred while linting asset:")

		errorList := unwrapAllErrors(err)
		for i, e := range errorList {
			errorPrinter.Printf("%s└── %s\n", strings.Repeat("  ", i), e)
		}

		return err
	}

	printer.PrintIssues(result)

	// prepare the final message
	errorCount := result.ErrorCount()
	warningCount := result.WarningCount()
	pipelineCount := len(result.Pipelines)
	pipelineStr := "pipeline"
	if pipelineCount > 1 {
		pipelineStr += "s"
	}

	if errorCount > 0 || warningCount > 0 {
		issueStr := "issue"
		if errorCount > 1 {
			issueStr += "s"
		}

		warningStr := "warning"
		if warningCount > 1 {
			warningStr += "s"
		}

		foundMessage := "found"
		if errorCount > 0 {
			errorColoredMessage := color.New(color.FgRed).SprintFunc()
			foundMessage += errorColoredMessage(fmt.Sprintf(" %d %s", errorCount, issueStr))
		}

		if warningCount > 0 {
			if errorCount > 0 {
				foundMessage += " and"
			}
			warningColoredMessage := color.New(color.FgYellow).SprintFunc()
			foundMessage += warningColoredMessage(fmt.Sprintf(" %d %s", warningCount, warningStr))
		}

		if asset == "" {
			infoPrinter.Printf("\n✘ Checked %d %s and %s, please check above.\n", pipelineCount, pipelineStr, foundMessage)
		} else {
			infoPrinter.Printf("\n✘ Checked '%s' and found %s, please check above.\n", asset, foundMessage)
		}

		if errorCount > 0 {
			return errors.New("validation failed")
		}

		// warnings should not return failure
		return nil
	}

	taskCount := 0

	for _, p := range result.Pipelines {
		taskCount += len(p.Pipeline.Assets)
	}
	excludedAssetNumber := result.AssetWithExcludeTagCount
	validatedTaskCount := taskCount - excludedAssetNumber
	if asset == "" {
		successPrinter.Printf("\n✓ Successfully validated %d assets across %d %s, all good.\n", validatedTaskCount, pipelineCount, pipelineStr)
	} else {
		successPrinter.Printf("\n✓ Successfully validated '%s', all good.\n", asset)
	}
	return nil
}

func unwrapAllErrors(err error) []string {
	if err == nil {
		return []string{}
	}

	errorItems := flattenErrors(err)
	count := len(errorItems)
	if count < 2 {
		return errorItems
	}

	cleanErrors := make([]string, count)
	cleanErrors[count-1] = errorItems[0]
	for i := range errorItems {
		if i == count-1 {
			break
		}

		rev := count - i - 1
		item := errorItems[rev]

		cleanMessage := strings.ReplaceAll(item, ": "+errorItems[rev-1], "")
		cleanErrors[i] = cleanMessage
	}

	return cleanErrors
}

func flattenErrors(err error) []string {
	if err == nil {
		return []string{}
	}

	unwrapped := errors.Unwrap(err)
	if unwrapped == nil {
		return []string{err.Error()}
	}

	for unwrapped != nil && err.Error() == unwrapped.Error() {
		unwrapped = errors.Unwrap(unwrapped)
	}

	allErrors := flattenErrors(unwrapped)
	foundErrors := make([]string, 0, len(allErrors)+1)
	foundErrors = append(foundErrors, allErrors...)
	foundErrors = append(foundErrors, err.Error())

	return foundErrors
}

func queryValidatorRules(logger logger.Logger, cfg *config.Config, connectionManager config.ConnectionGetter, fullRefresh bool, hookHoister pipeline.DeclareHoister, excludeWarnings bool) []lint.Rule {
	rules := []lint.Rule{}
	renderer := jinja.NewRendererWithYesterday("your-pipeline-name", "your-run-id")
	if len(cfg.SelectedEnvironment.Connections.GoogleCloudPlatform) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "bigquery-validator",
			TaskType:    pipeline.AssetTypeBigqueryQuery,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			Materializer: jinjaRenderedMaterializer{
				materializer: bigquery.NewMaterializer(fullRefresh),
				renderer:     renderer,
			},
			HookRenderer: renderer,
			HookHoister:  hookHoister,
			WorkerCount:  32,
			Logger:       logger,
		})
	} else {
		logger.Debug("no GCP connections found, skipping BigQuery validation")
	}
	if len(cfg.SelectedEnvironment.Connections.Snowflake) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "snowflake-validator",
			TaskType:    pipeline.AssetTypeSnowflakeQuery,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:               fs,
				Renderer:         renderer,
				BackslashEscapes: true,
			},
			WorkerCount: 32,
			Logger:      logger,
		})
	} else {
		logger.Debug("no Snowflake connections found, skipping Snowflake validation")
	}

	if len(cfg.SelectedEnvironment.Connections.Databricks) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "databricks-validator",
			TaskType:    pipeline.AssetTypeDatabricksQuery,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.ClickHouse) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "clickhouse-validator",
			TaskType:    pipeline.AssetTypeClickHouse,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.AthenaConnection) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "athena-validator",
			TaskType:    pipeline.AssetTypeAthenaQuery,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.Oracle) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "oracle-validator",
			TaskType:    pipeline.AssetTypeOracleQuery,
			Connections: connectionManager,
			Extractor: &query.OracleScriptExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	// Trino and Dremio clients have no IsValid: only the by-name check, as the run does it.
	for _, platform := range []struct {
		configured bool
		identifier string
		taskType   pipeline.AssetType
	}{
		{len(cfg.SelectedEnvironment.Connections.Trino) > 0, "trino-validator", pipeline.AssetTypeTrinoQuery},
		{len(cfg.SelectedEnvironment.Connections.Dremio) > 0, "dremio-validator", pipeline.AssetTypeDremioQuery},
	} {
		if !platform.configured {
			continue
		}
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  platform.identifier,
			TaskType:    platform.taskType,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.Vertica) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "vertica-validator",
			TaskType:    pipeline.AssetTypeVerticaQuery,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.Spark) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "spark-validator",
			TaskType:    pipeline.AssetTypeSparkQuery,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:                        fs,
				Renderer:                  renderer,
				PreserveSessionStatements: true,
				BackslashEscapes:          true,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.Sail) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "sail-validator",
			TaskType:    pipeline.AssetTypeSailQuery,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:               fs,
				Renderer:         renderer,
				BackslashEscapes: true,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	for _, platform := range []struct {
		id    string
		typ   pipeline.AssetType
		found bool
	}{
		{"starrocks-validator", pipeline.AssetTypeStarRocksQuery, len(cfg.SelectedEnvironment.Connections.StarRocks) > 0},
		{"doris-validator", pipeline.AssetTypeDorisQuery, len(cfg.SelectedEnvironment.Connections.Doris) > 0},
	} {
		if platform.found {
			rules = append(rules, &lint.QueryValidatorRule{
				Identifier:  platform.id,
				TaskType:    platform.typ,
				Connections: connectionManager,
				Extractor:   &query.WholeFileExtractor{Fs: fs, Renderer: renderer},
				ByNameOnly:  true,
				WorkerCount: 32,
				Logger:      logger,
			})
		}
	}

	if len(cfg.SelectedEnvironment.Connections.MySQL) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "mysql-validator",
			TaskType:    pipeline.AssetTypeMySQLQuery,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	if len(cfg.SelectedEnvironment.Connections.RedShift) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "redshift-validator",
			TaskType:    pipeline.AssetTypeRedshiftQuery,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:               fs,
				Renderer:         renderer,
				BackslashEscapes: true,
			},
			WorkerCount: 32,
			Logger:      logger,
		})
	} else {
		logger.Debug("no Redshift connections found, skipping Redshift validation")
	}

	if len(cfg.SelectedEnvironment.Connections.Postgres) > 0 {
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  "postgres-validator",
			TaskType:    pipeline.AssetTypePostgresQuery,
			Connections: connectionManager,
			Extractor: &query.FileQuerySplitterExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			WorkerCount: 32,
			Logger:      logger,
		})
	} else {
		logger.Debug("no Postgres connections found, skipping Postgres validation")
	}

	// T-SQL clients have no dry run: these rules only run the by-name check, as the run does
	tsqlRules := []struct {
		identifier  string
		taskType    pipeline.AssetType
		connections int
	}{
		{"mssql-validator", pipeline.AssetTypeMsSQLQuery, len(cfg.SelectedEnvironment.Connections.MsSQL)},
		{"synapse-validator", pipeline.AssetTypeSynapseQuery, len(cfg.SelectedEnvironment.Connections.Synapse)},
		{"fabric-validator", pipeline.AssetTypeFabricQuery, len(cfg.SelectedEnvironment.Connections.Fabric)},
		{"fabric-legacy-validator", pipeline.AssetTypeFabricQueryLegacy, len(cfg.SelectedEnvironment.Connections.Fabric)},
	}
	for _, r := range tsqlRules {
		if r.connections == 0 {
			continue
		}
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  r.identifier,
			TaskType:    r.taskType,
			Connections: connectionManager,
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			ByNameOnly:  true,
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	duckDBRules := []struct {
		identifier  string
		taskType    pipeline.AssetType
		connections int
	}{
		{"duckdb-validator", pipeline.AssetTypeDuckDBQuery, len(cfg.SelectedEnvironment.Connections.DuckDB)},
		{"motherduck-validator", pipeline.AssetTypeMotherduckQuery, len(cfg.SelectedEnvironment.Connections.MotherDuck)},
	}
	for _, r := range duckDBRules {
		if r.connections == 0 {
			logger.Debugf("no connections found, skipping %s", r.identifier)
			continue
		}
		rules = append(rules, &lint.QueryValidatorRule{
			Identifier:  r.identifier,
			TaskType:    r.taskType,
			Connections: connectionManager,
			// Whole file, like a run: the client skips scripts whose USE or SET it cannot apply.
			Extractor: &query.WholeFileExtractor{
				Fs:       fs,
				Renderer: renderer,
			},
			WorkerCount: 32,
			Logger:      logger,
		})
	}

	for _, r := range rules {
		if q, ok := r.(*lint.QueryValidatorRule); ok {
			q.ExcludeWarnings = excludeWarnings
		}
	}
	return rules
}
