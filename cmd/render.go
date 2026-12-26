package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	path2 "path"
	"path/filepath"
	"strings"
	"time"

	"github.com/alecthomas/chroma/v2/quick"
	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/databricks"
	"github.com/bruin-data/bruin/pkg/date"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/dremio"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sail"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/bruin-data/bruin/pkg/synapse"
	"github.com/bruin-data/bruin/pkg/trino"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/muesli/termenv"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

type ModifierInfo struct {
	StartDate      time.Time
	EndDate        time.Time
	ApplyModifiers bool
}

func Render() *cli.Command {
	return &cli.Command{
		Name:                      "render",
		Usage:                     "render a single Bruin SQL asset",
		ArgsUsage:                 "[path to the asset definition]",
		DisableSliceFlagSeparator: true,
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:    "full-refresh",
				Aliases: []string{"r"},
				Usage:   "truncate the table before running",
			},
			startDateFlag,
			endDateFlag,
			&cli.StringFlag{
				Name:    "output",
				Aliases: []string{"o"},
				Usage:   "output format (json)",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.BoolFlag{
				Name:  "apply-interval-modifiers",
				Usage: "applies interval modifiers if flag is given",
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
				Name:  "raw-query",
				Usage: "output only the raw query",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the environment to render for, which also applies its schema_prefix and table_prefix",
			},
			&cli.BoolFlag{
				Name:  "stdin",
				Usage: "render the SQL read from standard input instead of an asset file, the way bruin query would run it; requires --connection",
			},
			&cli.StringFlag{
				Name:    "connection",
				Aliases: []string{"c"},
				Usage:   "the connection to render --stdin SQL for",
			},
			&cli.StringFlag{
				Name:    "this",
				Sources: cli.EnvVars("BRUIN_THIS"),
				Usage:   "with --stdin, the name of the asset the SQL belongs to, as bruin run names it in the environment; references to its unprefixed table are pointed at it",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			if c.Bool("stdin") {
				return runRenderStdin(ctx, c)
			}
			if c.String("connection") != "" {
				printError(errors.New("--connection is only used with --stdin"), c.String("output"), "Invalid flags")
				return cli.Exit("", 1)
			}

			fullRefresh := c.Bool("full-refresh")

			variantName := c.String("variant")
			vars := c.StringSlice("var")
			if len(vars) > 0 {
				DefaultPipelineBuilder.AddPipelineMutator(variableOverridesMutator(vars))
			}

			inputPath := c.Args().Get(0)
			if inputPath == "" {
				if c.String("output") == "json" {
					printErrorJSON(errors.New("Please give an asset path to render: bruin render <path to the asset file>)"))
				} else {
					errorPrinter.Printf("Please give an asset path to render: bruin render <path to the asset file>)\n")
				}

				return cli.Exit("", 1)
			}
			if _, err := os.Stat(inputPath); os.IsNotExist(err) {
				if c.String("output") == "json" {
					printErrorJSON(errors.New("The specified asset path does not exist: " + inputPath))
				} else {
					errorPrinter.Printf("The specified asset path does not exist: %s\n", inputPath)
				}
				return cli.Exit("", 1)
			}
			pipelinePath, err := path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles)
			if err != nil {
				printError(err, c.String("output"), "Failed to get the pipeline path:")
				return cli.Exit("", 1)
			}

			pipelineDefinitionFullPath, err := getPipelineDefinitionFullPath(pipelinePath)
			if err != nil {
				printError(err, c.String("output"), "Failed to locate a valid pipeline definition file")
				return cli.Exit("", 1)
			}

			pl, err := pipeline.PipelineFromPath(pipelineDefinitionFullPath, pipelineBuilderFs)
			if err != nil {
				printError(err, c.String("output"), "Failed to read the pipeline definition file:")
				return cli.Exit("", 1)
			}

			pl, err = DefaultPipelineBuilder.MutatePipeline(ctx, pl)
			if err != nil {
				printError(err, c.String("output"), "Failed to mutate the pipeline:")
				return cli.Exit("", 1)
			}

			// Determine start date based on full-refresh flag and pipeline configuration
			startDate, err := date.ParseTime(c.String("start-date"))
			if err != nil {
				if c.String("output") == "json" {
					printErrorJSON(errors.New("Please give a valid start date: bruin render --start-date <start date>), A valid start date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats."))
				} else {
					errorPrinter.Printf("Please give a valid start date: bruin render --start-date <start date>)\n")
					errorPrinter.Printf("A valid start date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats. \n")
					errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02"))
					errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02 15:04:05"))
				}
				return cli.Exit("", 1)
			}

			endDate, err := date.ParseTime(c.String("end-date"))
			if err != nil {
				if c.String("output") == "json" {
					printErrorJSON(errors.New("Please give a valid end date: bruin render --end-date <end date>), A valid start date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats."))
				} else {
					errorPrinter.Printf("Please give a valid end date: bruin render --start-date <start date>)\n")
					errorPrinter.Printf("A valid start date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats. \n")
					errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02"))
					errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02 15:04:05"))
				}
				return cli.Exit("", 1)
			}

			asset, err := DefaultPipelineBuilder.CreateAssetFromFile(inputPath, pl)
			if err != nil {
				printError(err, c.String("output"), "Failed to read the asset definition file:")
				return cli.Exit("", 1)
			}

			asset, err = DefaultPipelineBuilder.MutateAsset(ctx, asset, pl)
			if err != nil {
				printError(errors.New("failed to mutate the asset"), c.String("output"), "Failed to mutate the asset:")
				return cli.Exit("", 1)
			}

			if asset == nil {
				printError(errors.New("no asset found"), c.String("output"), "Failed to read the asset definition file:")
				return cli.Exit("", 1)
			}

			if variantName != "" {
				if len(pl.Variants) == 0 {
					printError(fmt.Errorf("pipeline %q does not declare any variants but --variant=%q was provided", pl.Name, variantName), c.String("output"), "Variant not supported")
					return cli.Exit("", 1)
				}
				if err := pl.ApplyVariantVariables(variantName); err != nil {
					printError(err, c.String("output"), "Failed to apply variant variables")
					return cli.Exit("", 1)
				}
				render := jinja.VariantRendererFactory(pl.Variables.Value(), variantName)
				if err := pipeline.RenderAssetTemplatedFields(asset, render); err != nil {
					printError(err, c.String("output"), "Failed to render variant fields")
					return cli.Exit("", 1)
				}
			}

			environment := c.String("environment")
			cm, err := loadRenderConfig(fs, inputPath, c.String("config-file"), false)
			if err != nil {
				printError(err, c.String("output"), "Failed to load the config file:")
				return cli.Exit("", 1)
			}
			if environment != "" {
				if cm == nil {
					printError(errors.New("no .bruin.yml file found"), c.String("output"), fmt.Sprintf("Failed to use the environment '%s'", environment))
					return cli.Exit("", 1)
				}
				if err := cm.SelectEnvironment(environment); err != nil {
					printError(err, c.String("output"), fmt.Sprintf("Failed to use the environment '%s'", environment))
					return cli.Exit("", 1)
				}
			}
			var namePrefix pipeline.NamePrefix
			if cm != nil && cm.SelectedEnvironment != nil {
				applyEnvironmentRefreshRestrictionToAsset(cm.SelectedEnvironment, asset)
				// Same as `bruin run`: the asset is built under the prefixed schema and table.
				namePrefix = cm.SelectedEnvironment.NamePrefix()
				asset.PrefixName(namePrefix)
				asset.PrefixUpstreams(namePrefix)
			}
			clickHouseCluster, err := clickHouseClusterForRender(cm, pl, asset)
			if err != nil {
				printError(err, c.String("output"), "Failed to get the connection name for the asset:")
				return cli.Exit("", 1)
			}
			asset, err = bigQueryAssetForRender(cm, pl, asset)
			if err != nil {
				printError(err, c.String("output"), "Failed to get the connection name for the asset:")
				return cli.Exit("", 1)
			}

			resultsLocation := "s3://{destination-bucket}"
			if asset.Type == pipeline.AssetTypeAthenaQuery {
				connName, err := pl.GetConnectionNameForAsset(asset)
				if err != nil {
					printError(err, c.String("output"), "Failed to get the connection name for the asset:")
					return cli.Exit("", 1)
				}

				if cm == nil {
					cm, err = loadRenderConfig(fs, inputPath, c.String("config-file"), true)
					if err != nil {
						printError(err, c.String("output"), "Failed to load the config file:")
						return cli.Exit("", 1)
					}
					applyEnvironmentRefreshRestrictionToAsset(cm.SelectedEnvironment, asset)
				}

				for i, conn := range cm.SelectedEnvironment.Connections.AthenaConnection {
					if conn.Name == connName {
						preview := cm.PreviewOf(&cm.SelectedEnvironment.Connections.AthenaConnection[i]).(*config.AthenaConnection)
						resultsLocation = preview.QueryResultsPath
						if asset.Athena.Engine == "" && preview.Engine != "" {
							assetCopy := *asset
							assetCopy.Athena.Engine = preview.Engine
							asset = &assetCopy
						}
						break
					}
				}
			}

			fullRefresh = asset.FullRefreshEnabled(fullRefresh)
			runCtx := context.WithValue(ctx, pipeline.RunConfigFullRefresh, fullRefresh)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigRunID, "your-run-id")
			runCtx = context.WithValue(runCtx, pipeline.RunConfigStartDate, startDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, endDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, defaultExecutionDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigApplyIntervalModifiers, c.Bool("apply-interval-modifiers"))
			if cm != nil && cm.SelectedEnvironment != nil {
				runCtx = context.WithValue(runCtx, config.EnvironmentContextKey, cm.SelectedEnvironment)
			}

			// Load macros from the pipeline's macros directory
			macroContent, err := jinja.LoadMacros(pipelineBuilderFs, pl.MacrosPath)
			if err != nil {
				printError(err, c.String("output"), "Failed to load macros:")
				return cli.Exit("", 1)
			}

			renderer := jinja.NewRendererWithStartEndDatesAndMacros(&startDate, &endDate, &defaultExecutionDate, pl.Name, "your-run-id", pl.Variables.Value(), macroContent)
			forAsset, err := renderer.CloneForAsset(runCtx, pl, asset)
			if err != nil {
				return err
			}
			if err := renderPlatformSettingsForRender(asset, forAsset); err != nil {
				printError(err, c.String("output"), "Failed to render platform settings:")
				return cli.Exit("", 1)
			}
			if err := renderAssetHooks(runCtx, pl, asset, forAsset); err != nil {
				printError(err, c.String("output"), "Failed to render hooks:")
				return cli.Exit("", 1)
			}

			// Hoisting only parses when the SQL contains DECLARE. On failure,
			// hook wrapping preserves the original SQL.
			var hoister pipeline.DeclareHoister
			var tableRenamer devenv.TableRenamer
			if p, parserErr := sqlparser.NewSQLParser(false); parserErr == nil {
				defer p.Close()
				hoister = p
				tableRenamer = p
			} else if !namePrefix.IsZero() {
				printError(parserErr, c.String("output"), "Failed to initialize the SQL parser for the environment prefixes")
				return cli.Exit("", 1)
			}

			r := RenderCommand{
				extractor: &query.WholeFileExtractor{
					Fs:       fs,
					Renderer: forAsset,
				},
				hoister:      hoister,
				tableRenamer: tableRenamer,
				namePrefix:   namePrefix,
				materializers: map[pipeline.AssetType]queryMaterializer{
					pipeline.AssetTypeMySQLQuery:              mysql.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDorisQuery:              doris.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDorisQuerySensor:        doris.NewMaterializer(fullRefresh),
					pipeline.AssetTypeStarRocksQuery:          starrocks.NewMaterializer(fullRefresh),
					pipeline.AssetTypeStarRocksQuerySensor:    starrocks.NewMaterializer(fullRefresh),
					pipeline.AssetTypeBigqueryQuery:           bigquery.NewMaterializer(fullRefresh),
					pipeline.AssetTypeBigqueryQuerySensor:     bigquery.NewMaterializer(fullRefresh),
					pipeline.AssetTypeSnowflakeQuery:          snowflake.NewMaterializer(fullRefresh),
					pipeline.AssetTypeSnowflakeQuerySensor:    snowflake.NewMaterializer(fullRefresh),
					pipeline.AssetTypeRedshiftQuery:           postgres.NewMaterializer(fullRefresh),
					pipeline.AssetTypeRedshiftQuerySensor:     postgres.NewMaterializer(fullRefresh),
					pipeline.AssetTypePostgresQuery:           postgres.NewMaterializer(fullRefresh),
					pipeline.AssetTypePostgresQuerySensor:     postgres.NewMaterializer(fullRefresh),
					pipeline.AssetTypeTrinoQuery:              trino.NewMaterializer(fullRefresh),
					pipeline.AssetTypeTrinoQuerySensor:        trino.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDremioQuery:             dremio.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDremioQuerySensor:       dremio.NewMaterializer(fullRefresh),
					pipeline.AssetTypeSailQuery:               sail.NewMaterializer(fullRefresh),
					pipeline.AssetTypeSailQuerySensor:         sail.NewMaterializer(fullRefresh),
					pipeline.AssetTypeSparkQuery:              spark.NewRenderer(fullRefresh),
					pipeline.AssetTypeFabricSparkQuery:        spark.NewRenderer(fullRefresh),
					pipeline.AssetTypeSparkQuerySensor:        spark.NewRenderer(fullRefresh),
					pipeline.AssetTypeOracleQuery:             oracle.NewMaterializer(fullRefresh),
					pipeline.AssetTypeMsSQLQuery:              mssql.NewMaterializer(fullRefresh),
					pipeline.AssetTypeMsSQLQuerySensor:        mssql.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDatabricksQuery:         databricks.NewRenderer(fullRefresh),
					pipeline.AssetTypeDatabricksQuerySensor:   databricks.NewRenderer(fullRefresh),
					pipeline.AssetTypeSynapseQuery:            synapse.NewRenderer(fullRefresh),
					pipeline.AssetTypeSynapseQuerySensor:      synapse.NewRenderer(fullRefresh),
					pipeline.AssetTypeVerticaQuery:            vertica.NewMaterializer(fullRefresh),
					pipeline.AssetTypeVerticaQuerySensor:      vertica.NewMaterializer(fullRefresh),
					pipeline.AssetTypeFabricQuery:             fabric.NewMaterializer(fullRefresh),
					pipeline.AssetTypeFabricQueryLegacy:       fabric.NewMaterializer(fullRefresh),
					pipeline.AssetTypeFabricQuerySensor:       fabric.NewMaterializer(fullRefresh),
					pipeline.AssetTypeFabricQuerySensorLegacy: fabric.NewMaterializer(fullRefresh),
					pipeline.AssetTypeAthenaQuery:             athena.NewRenderer(fullRefresh, resultsLocation),
					pipeline.AssetTypeAthenaSQLSensor:         athena.NewRenderer(fullRefresh, resultsLocation),
					pipeline.AssetTypeDuckDBQuery:             duck.NewMaterializer(fullRefresh),
					pipeline.AssetTypeDuckDBQuerySensor:       duck.NewMaterializer(fullRefresh),
					pipeline.AssetTypeClickHouse:              clickhouse.NewRenderer(fullRefresh, clickHouseCluster),
					pipeline.AssetTypeClickHouseQuerySensor:   clickhouse.NewRenderer(fullRefresh, clickHouseCluster),
				},
				builder:  DefaultPipelineBuilder,
				writer:   os.Stdout,
				output:   c.String("output"),
				rawQuery: c.Bool("raw-query"),
			}
			modifierInfo := ModifierInfo{
				StartDate:      startDate,
				EndDate:        endDate,
				ApplyModifiers: c.Bool("apply-interval-modifiers"),
			}

			return r.Run(pl, asset, modifierInfo)
		},
	}
}

// renderPlatformSettingsForRender resolves templated platform settings with the asset's run-time
// renderer, the same way `bruin run`'s asset mutator does, so they are validated and materialized
// with their final values.
func renderPlatformSettingsForRender(asset *pipeline.Asset, renderer jinja.RendererInterface) error {
	if err := pipeline.RenderDatabricksConfig(renderer.Render, asset.Name, &asset.Databricks); err != nil {
		return err
	}
	if err := pipeline.RenderStarRocksConfig(renderer.Render, asset.Name, &asset.StarRocks); err != nil {
		return err
	}
	if err := pipeline.RenderDuckDBConfig(renderer.Render, asset.Name, &asset.DuckDB); err != nil {
		return err
	}
	return pipeline.RenderAthenaConfig(renderer.Render, asset.Name, &asset.Athena)
}

func clickHouseClusterForRender(cm *config.Config, pl *pipeline.Pipeline, asset *pipeline.Asset) (string, error) {
	if cm == nil || cm.SelectedEnvironment == nil || cm.SelectedEnvironment.Connections == nil ||
		(asset.Type != pipeline.AssetTypeClickHouse && asset.Type != pipeline.AssetTypeClickHouseQuerySensor) {
		return "", nil
	}
	connName, err := pl.GetConnectionNameForAsset(asset)
	if err != nil {
		return "", err
	}
	conn, ok := cm.PreviewOf(cm.SelectedEnvironment.Connections.GetConnection(connName)).(*config.ClickHouseConnection)
	if !ok {
		return "", nil
	}
	return conn.Cluster, nil
}

// bigQueryAssetForRender fills in an Iceberg asset's storage folder from its connection, as `bruin run` does.
func bigQueryAssetForRender(cm *config.Config, pl *pipeline.Pipeline, asset *pipeline.Asset) (*pipeline.Asset, error) {
	if cm == nil || cm.SelectedEnvironment == nil || cm.SelectedEnvironment.Connections == nil ||
		asset.Type != pipeline.AssetTypeBigqueryQuery || !asset.Materialization.IsIceberg() {
		return asset, nil
	}
	connName, err := pl.GetConnectionNameForAsset(asset)
	if err != nil {
		return nil, err
	}
	conn, ok := cm.PreviewOf(cm.SelectedEnvironment.Connections.GetConnection(connName)).(*config.GoogleCloudPlatformConnection)
	if !ok {
		return asset, nil
	}
	return bigquery.WithIcebergSettings(asset, conn.StorageURI), nil
}

func loadRenderConfig(renderFS afero.Fs, inputPath, configuredConfigFilePath string, createIfMissing bool) (*config.Config, error) {
	configFilePath := configuredConfigFilePath
	if configFilePath == "" {
		repoRoot, err := git.FindRepoFromPath(inputPath)
		if err != nil {
			switch {
			case os.Getenv("BRUIN_CONFIG_FILE_CONTENT") != "":
				configFilePath = ".bruin.yml"
			case createIfMissing:
				return nil, err
			default:
				return nil, nil
			}
		} else {
			configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
		}
	}

	if createIfMissing {
		return loadConfig(renderFS, configFilePath, configuredConfigFilePath != "")
	}

	if configuredConfigFilePath == "" && os.Getenv("BRUIN_CONFIG_FILE_CONTENT") == "" {
		exists, err := afero.Exists(renderFS, configFilePath)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, nil
		}
	}

	if configuredConfigFilePath != "" {
		return config.Load(renderFS, configFilePath)
	}

	return config.LoadFromFileOrEnv(renderFS, configFilePath)
}

type queryExtractor interface {
	ExtractQueriesFromString(content string) ([]*query.Query, error)
}

type queryMaterializer interface {
	Render(asset *pipeline.Asset, query string) (string, error)
}

type hookWrappingQueryMaterializer interface {
	WrapsHooks() bool
}

type taskCreator interface {
	CreateAssetFromFile(path string, foundPipeline *pipeline.Pipeline) (*pipeline.Asset, error)
}

type RenderCommand struct {
	extractor     queryExtractor
	materializers map[pipeline.AssetType]queryMaterializer
	builder       taskCreator
	hoister       pipeline.DeclareHoister
	tableRenamer  devenv.TableRenamer
	// namePrefix is the selected environment's schema_prefix and table_prefix;
	// the asset name is expected to carry them already.
	namePrefix pipeline.NamePrefix

	output   string
	writer   io.Writer
	rawQuery bool
}

func (r *RenderCommand) Run(pl *pipeline.Pipeline, task *pipeline.Asset, modifierInfo ModifierInfo) error {
	defer RecoverFromPanic()
	var err error
	if task == nil {
		return errors.New("failed to find the asset: asset cannot be nil")
	}
	extractor := r.extractor

	// For query sensor assets, extract query from Parameters instead of ExecutableFile.Content
	var queryString string
	if isQuerySensorAsset(task.Type) {
		queryParam, ok := task.Parameters.GetString("query")
		if !ok {
			r.printErrorOrJSON("query sensor asset requires a parameter named 'query'")
			return cli.Exit("", 1)
		}
		queryString = queryParam
	} else {
		queryString = task.ExecutableFile.Content
	}

	queries, err := extractor.ExtractQueriesFromString(queryString)
	if err != nil {
		r.printErrorOrJSON(err.Error())
		return cli.Exit("", 1)
	}

	qq := queries[0]
	materializer, hasMaterializer := r.materializers[task.Type]

	applyPrefix := func() error {
		qq.Query, err = r.renameSelfReferences(task, qq.Query)
		if err != nil {
			r.printErrorOrJsonf("Failed to apply the schema prefix: %v\n", err.Error())
			return cli.Exit("", 1)
		}
		return nil
	}

	// Most Oracle strategies wrap the query in a PL/SQL block, which the SQL
	// parser cannot read, so like `bruin run` this renames before materializing.
	renameFirst := task.Type == pipeline.AssetTypeOracleQuery
	if renameFirst {
		if err := applyPrefix(); err != nil {
			return err
		}
	}

	if !r.rawQuery {
		if hasMaterializer {
			materialized, err := materializer.Render(task, qq.Query)
			if err != nil {
				r.printErrorOrJsonf("Failed to materialize the query: %v\n", err.Error())
				return cli.Exit("", 1)
			}

			qq.Query = materialized
			if task.Materialization.Strategy == pipeline.MaterializationStrategyTimeInterval {
				var rextractedQueries []*query.Query

				rextractedQueries, err = extractor.ExtractQueriesFromString(materialized)
				if err != nil {
					r.printErrorOrJSON(err.Error())
					return cli.Exit("", 1)
				}
				qq.Query = rextractedQueries[0].Query
			}
			hooksWrapped := false
			if wrapper, ok := materializer.(hookWrappingQueryMaterializer); ok {
				hooksWrapped = wrapper.WrapsHooks()
			}
			if !hooksWrapped {
				qq.Query = pipeline.WrapHooks(qq.Query, task.Hooks, r.hoister, task.Type)
			}
		}
	}

	if !renameFirst && !isQuerySensorAsset(task.Type) {
		if err := applyPrefix(); err != nil {
			return err
		}
	}

	if hasMaterializer && r.output != "json" {
		qq.Query = highlightCode(qq.Query, "sql")
	}

	if r.output == "json" {
		js, err := json.Marshal(map[string]string{"query": qq.Query})
		if err != nil {
			r.printErrorOrJsonf("Failed to render the query: %v\n", err.Error())
			return cli.Exit("", 1)
		}
		_, err = r.writer.Write(js)
		if err != nil {
			r.printErrorOrJsonf("Failed to write the query: %v\n", err.Error())
			return cli.Exit("", 1)
		}

		return nil
	} else {
		_, err = fmt.Fprintf(r.writer, "%s\n", qq)
	}

	return err
}

// renameSelfReferences applies the environment prefixes to the asset's references to
// its own table. Assets without a SQL dialect are rendered as-is.
func (r *RenderCommand) renameSelfReferences(task *pipeline.Asset, sql string) (string, error) {
	if r.namePrefix.IsZero() || r.tableRenamer == nil {
		return sql, nil
	}
	dialect, err := sqlparser.AssetToDialect(task)
	if err != nil {
		return sql, nil //nolint:nilerr // assets without a SQL dialect are rendered as-is
	}

	return devenv.RenameSelfReference(r.tableRenamer, dialect, task.Name, r.namePrefix, sql)
}

func isQuerySensorAsset(assetType pipeline.AssetType) bool {
	return strings.HasSuffix(string(assetType), ".sensor.query")
}

func highlightCode(code string, language string) string {
	o, err := os.Stdout.Stat()
	if err != nil {
		return code
	}

	if (o.Mode() & os.ModeCharDevice) != os.ModeCharDevice {
		return code
	}
	style := "monokai"
	if !termenv.HasDarkBackground() {
		style = "github"
	}

	b := new(strings.Builder)
	err = quick.Highlight(b, code, language, "terminal16m", style)
	if err != nil {
		errorPrinter.Printf("Failed to highlight the query: %v\n", err.Error())
		return code
	}

	return b.String()
}

func (r *RenderCommand) printErrorOrJSON(msg string) {
	if r.output == "json" {
		js, err := json.Marshal(map[string]string{"error": msg})
		if err != nil {
			errorPrinter.Printf("Failed to render error message '%s': %v\n", msg, err.Error())
			return
		}
		_, err = r.writer.Write(js)
		if err != nil {
			errorPrinter.Printf("Failed to write error message: %v\n", err.Error())
		}

		return
	}

	errorPrinter.Println(msg)
}

func (r *RenderCommand) printErrorOrJsonf(msg string, args ...interface{}) {
	r.printErrorOrJSON(fmt.Sprintf(msg, args...))
}

func getPipelineDefinitionFullPath(pipelinePath string) (string, error) {
	for _, pipelineDefinitionfile := range PipelineDefinitionFiles {
		fullPath := filepath.Join(pipelinePath, pipelineDefinitionfile)
		if _, err := os.Stat(fullPath); err == nil {
			// File exists, return the full path
			return fullPath, nil
		}
	}
	return "", errors.Errorf("no pipeline definition file found in '%s'. Supported files: %v", pipelinePath, PipelineDefinitionFiles)
}

func modifyExtractor(ctx ModifierInfo, p *pipeline.Pipeline, t *pipeline.Asset) (queryExtractor, error) {
	newStartDate := pipeline.ModifyDate(ctx.StartDate, t.IntervalModifiers.Start)
	newEnddate := pipeline.ModifyDate(ctx.EndDate, t.IntervalModifiers.End)
	now := time.Now().UTC()
	newRenderer := jinja.NewRendererWithStartEndDates(&newStartDate, &newEnddate, &now, p.Name, "your-run-id", p.Variables.Value())

	renderer, err := newRenderer.CloneForAsset(context.Background(), p, t)
	if err != nil {
		return nil, err
	}

	return &query.WholeFileExtractor{
		Renderer: renderer,
		Fs:       fs,
	}, nil
}
