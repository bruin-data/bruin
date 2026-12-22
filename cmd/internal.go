package cmd

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/bigquery" //nolint:unused
	"github.com/bruin-data/bruin/pkg/config"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/glossary"
	"github.com/bruin-data/bruin/pkg/ingestr"
	"github.com/bruin-data/bruin/pkg/jinja"
	lineagepackage "github.com/bruin-data/bruin/pkg/lineage"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/python"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/telemetry"
	"github.com/bruin-data/bruin/pkg/uv"
	"github.com/bruin-data/bruin/templates"
	color2 "github.com/fatih/color"
	"github.com/jedib0t/go-pretty/v6/table"
	errors2 "github.com/pkg/errors"
	"github.com/sourcegraph/conc"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

func Internal() *cli.Command {
	return &cli.Command{
		Name:   "internal",
		Hidden: true,
		Commands: []*cli.Command{
			ParseAsset(),
			ParsePipeline(),
			PatchAsset(),
			PatchPipeline(),
			ParseGlossary(),
			ConnectionSchemas(),
			ConfigSchema(),
			PipelineSchema(),
			DBSummary(),
			FetchDatabases(),
			FetchTables(),
			FetchColumns(),
			ListTemplates(),
			ListVariants(),
			AssetMetadata(),
			IngestrSources(),
			IngestrURI(),
			LockAssetDependencies(),
			InstallDuckDBDrivers(),
		},
	}
}

func ParseAsset() *cli.Command {
	return &cli.Command{
		Name:      "parse-asset",
		Usage:     "parse a single Bruin asset",
		ArgsUsage: "[path to the asset definition]",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:        "column-lineage",
				Aliases:     []string{"c"},
				Usage:       "return the column lineage for the given asset",
				Required:    false,
				DefaultText: "false",
			},
			&cli.StringFlag{
				Name:  "variant",
				Usage: "variant to materialize for variant pipelines (defaults to the first variant)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			r := ParseCommand{
				builder:      DefaultPipelineBuilder,
				errorPrinter: errorPrinter,
			}

			return r.Run(ctx, c.Args().Get(0), c.Bool("column-lineage"), c.String("variant"))
		},
	}
}

func ParsePipeline() *cli.Command {
	return &cli.Command{
		Name:      "parse-pipeline",
		Usage:     "parse a full Bruin pipeline",
		ArgsUsage: "[path to the any asset or anywhere in the pipeline]",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:        "column-lineage",
				Aliases:     []string{"c"},
				Usage:       "return the column lineage for the given asset",
				Required:    false,
				DefaultText: "false",
			},
			&cli.BoolFlag{
				Name:        "exp-slim-response",
				Usage:       "experimental flag to return a slim response",
				Required:    false,
				DefaultText: "false",
			},
			&cli.StringFlag{
				Name:  "variant",
				Usage: "variant to materialize for variant pipelines (defaults to the first variant)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			r := ParseCommand{
				builder:      DefaultPipelineBuilder,
				errorPrinter: errorPrinter,
			}

			return r.ParsePipeline(ctx, c.Args().Get(0), c.Bool("column-lineage"), c.Bool("exp-slim-response"), c.String("variant"))
		},
	}
}

func ListVariants() *cli.Command {
	return &cli.Command{
		Name:      "list-variants",
		Usage:     "list the variants declared in a pipeline.yml",
		ArgsUsage: "[path to the pipeline]",
		Action: func(ctx context.Context, c *cli.Command) error {
			pipelineArg := c.Args().Get(0)
			if pipelineArg == "" {
				err := errors.New("pipeline path is required")
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
			pipelinePath, err := path.GetPipelineRootFromTask(pipelineArg, PipelineDefinitionFiles)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
			pl, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithOnlyPipeline())
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
			type entry struct {
				Name      string         `json:"name"`
				Variables map[string]any `json:"variables"`
			}
			out := struct {
				Pipeline string  `json:"pipeline"`
				Variants []entry `json:"variants"`
			}{Pipeline: pl.Name}
			for _, name := range pl.Variants.Names() {
				out.Variants = append(out.Variants, entry{Name: name, Variables: pl.Variants[name]})
			}
			js, err := json.Marshal(out)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
			fmt.Println(string(js))
			return nil
		},
	}
}

func ParseGlossary() *cli.Command {
	return &cli.Command{
		Name:      "parse-glossary",
		Usage:     "parse a glossary file",
		ArgsUsage: "[path to the glossary.yml file]",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "pretty",
				Usage: "pretty print the JSON output",
			},
			&cli.BoolFlag{
				Name:  "entities-only",
				Usage: "show only entities information",
			},
			&cli.BoolFlag{
				Name:  "domains-only",
				Usage: "show only domains information",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			glossaryPath := c.Args().Get(0)
			if glossaryPath == "" {
				return errors.New("glossary file path is required")
			}

			// Load the glossary file
			loadedGlossary, err := glossary.LoadGlossaryFromFile(glossaryPath)
			if err != nil {
				return errors2.Wrap(err, "failed to load glossary file")
			}

			// Prepare output based on flags
			var output interface{}
			switch {
			case c.Bool("entities-only"):
				output = loadedGlossary.Entities
			case c.Bool("domains-only"):
				output = loadedGlossary.Domains
			default:
				output = loadedGlossary
			}

			// Convert to JSON
			var jsonBytes []byte
			if c.Bool("pretty") {
				jsonBytes, err = json.MarshalIndent(output, "", "  ")
			} else {
				jsonBytes, err = json.Marshal(output)
			}

			if err != nil {
				return errors2.Wrap(err, "failed to marshal glossary to JSON")
			}

			fmt.Println(string(jsonBytes))
			return nil
		},
	}
}

func ConnectionSchemas() *cli.Command {
	return &cli.Command{
		Name:  "connections",
		Usage: "return all the possible connection types and their schemas",
		Action: func(ctx context.Context, c *cli.Command) error {
			jsonStringSchema, err := config.GetConnectionsSchema()
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			fmt.Println(jsonStringSchema)
			return nil
		},
	}
}

func ConfigSchema() *cli.Command {
	return &cli.Command{
		Name:  "config-schema",
		Usage: "return the JSON schema of the .bruin.yml config file",
		Action: func(ctx context.Context, c *cli.Command) error {
			jsonStringSchema, err := config.GetConfigSchema()
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			fmt.Println(jsonStringSchema)
			return nil
		},
	}
}

func PipelineSchema() *cli.Command {
	return &cli.Command{
		Name:  "pipeline-schema",
		Usage: "return the JSON schema of the pipeline.yml file",
		Action: func(ctx context.Context, c *cli.Command) error {
			jsonStringSchema, err := pipeline.GetPipelineSchema()
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			fmt.Println(jsonStringSchema)
			return nil
		},
	}
}

func DBSummary() *cli.Command {
	return &cli.Command{
		Name:   "db-summary",
		Usage:  "Get a summary of database schemas and tables for a specified connection",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml. Specifies the configuration environment for the database summary.",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			fs := afero.NewOsFs()
			connectionName := c.String("connection")
			environment := c.String("environment")
			output := c.String("output")

			// Get connection from config
			conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, c.String("config-file"))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to get database connection"))
			}

			// Check if connection supports GetDatabaseSummary
			summarizer, ok := conn.(interface {
				GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error)
			})
			if !ok {
				return handleError(output, fmt.Errorf("connection type '%s' does not support database summary", connectionName))
			}

			// Get database summary
			summary, err := summarizer.GetDatabaseSummary(query.WithQueryType(ctx, query.QueryTypeSchema))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to retrieve database summary"))
			}

			// Output result based on format specified
			switch output {
			case outputFormatPlain:
				printDatabaseSummary(summary)
			case "json":
				type jsonResponse struct {
					DatabaseName string              `json:"database_name"`
					Schemas      []*ansisql.DBSchema `json:"schemas"`
					ConnName     string              `json:"connection_name"`
					Summary      *SummaryStats       `json:"summary"`
				}

				stats := calculateSummaryStats(summary)
				finalOutput := jsonResponse{
					DatabaseName: summary.Name,
					Schemas:      summary.Schemas,
					ConnName:     connectionName,
					Summary:      stats,
				}

				jsonData, err := json.Marshal(finalOutput)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
				}
				fmt.Println(string(jsonData))
			default:
				return handleError(output, fmt.Errorf("invalid output type: %s", output))
			}

			return nil
		},
	}
}

type SummaryStats struct {
	TotalSchemas int `json:"total_schemas"`
	TotalTables  int `json:"total_tables"`
}

func calculateSummaryStats(summary *ansisql.DBDatabase) *SummaryStats {
	totalTables := 0
	for _, schema := range summary.Schemas {
		totalTables += len(schema.Tables)
	}

	return &SummaryStats{
		TotalSchemas: len(summary.Schemas),
		TotalTables:  totalTables,
	}
}

func printDatabaseSummary(summary *ansisql.DBDatabase) {
	if len(summary.Schemas) == 0 {
		fmt.Printf("Database '%s' contains no schemas or tables\n", summary.Name)
		return
	}

	fmt.Printf("Database Summary for: %s\n", summary.Name)
	fmt.Println(strings.Repeat("=", 50))

	stats := calculateSummaryStats(summary)
	fmt.Printf("Total Schemas: %d\n", stats.TotalSchemas)
	fmt.Printf("Total Tables: %d\n\n", stats.TotalTables)

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Schema", "Table", "Type"})

	for _, schema := range summary.Schemas {
		if len(schema.Tables) == 0 {
			t.AppendRow(table.Row{schema.Name, "(no tables)", ""})
			continue
		}

		for i, tbl := range schema.Tables {
			if i == 0 {
				t.AppendRow(table.Row{schema.Name, tbl.Name, "table"})
			} else {
				t.AppendRow(table.Row{"", tbl.Name, "table"})
			}
		}
		t.AppendSeparator()
	}

	t.SetStyle(table.StyleLight)
	t.Render()
}

type ParseCommand struct {
	builder      taskCreator
	errorPrinter *color2.Color
}

// buildAssetDatabaseMap best-effort maps each asset name to its connection's
// database from .bruin.yml. Empty when no config is available.
func buildAssetDatabaseMap(inputPath string, foundPipeline *pipeline.Pipeline) map[string]string {
	result := map[string]string{}
	fs := afero.NewOsFs()
	repoRoot, err := git.FindRepoFromPath(inputPath)
	if err != nil {
		return result
	}
	configPath := filepath.Join(repoRoot.Path, ".bruin.yml")
	if exists, _ := afero.Exists(fs, configPath); !exists {
		return result
	}
	cm, err := config.LoadOrCreate(fs, configPath)
	if err != nil || cm.SelectedEnvironment == nil {
		return result
	}
	databases := map[string]string{}
	for _, asset := range foundPipeline.Assets {
		connName, err := foundPipeline.GetConnectionNameForAsset(asset)
		if err != nil || connName == "" {
			continue
		}
		db, seen := databases[connName]
		if !seen {
			db = connectionDatabase(cm.PreviewOf(cm.SelectedEnvironment.Connections.GetConnection(connName)))
			databases[connName] = db
		}
		if db != "" {
			result[asset.Name] = db
		}
	}
	return result
}

// connectionDatabase returns a connection's leading namespace: Database, or
// Catalog (Databricks/Trino/Spark/StarRocks), or ProjectID (BigQuery). "" if none.
func connectionDatabase(conn any) string {
	if conn == nil {
		return ""
	}
	v := reflect.ValueOf(conn)
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return ""
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return ""
	}
	for _, field := range []string{"Database", "Catalog", "ProjectID"} {
		if f := v.FieldByName(field); f.IsValid() && f.Kind() == reflect.String && f.String() != "" {
			return f.String()
		}
	}
	return ""
}

type lineageIssueSummary struct {
	Asset string `json:"name"`
	Error string `json:"error"`
}

func (r *ParseCommand) ParsePipeline(ctx context.Context, assetPath string, lineage bool, slimResponse bool, variantName string) error {
	// defer RecoverFromPanic()
	var lineageWg conc.WaitGroup
	var sqlParser *sqlparser.SQLParser

	if lineage {
		lineageWg.Go(func() {
			var err error
			sqlParser, err = sqlparser.NewSQLParser(false)
			if err != nil {
				printErrorJSON(err)
				panic(err)
			}

			err = sqlParser.Start()
			if err != nil {
				printErrorJSON(err)
				panic(err)
			}
		})
	}

	if assetPath == "" {
		errorPrinter.Printf("Please give an asset path to parse: bruin render <path to the asset file>)\n")
		return cli.Exit("", 1)
	}

	pipelinePath, err := path.GetPipelineRootFromTask(assetPath, PipelineDefinitionFiles)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	// Default to the first variant (sorted by name) so existing consumers of
	// `internal parse-pipeline` keep working when they hand it a variant
	// pipeline. Pass --variant explicitly to pick a specific variant; use
	// `internal list-variants` to discover what's available.
	if variantName == "" {
		probe, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithOnlyPipeline())
		if err != nil {
			printErrorJSON(err)
			return cli.Exit("", 1)
		}
		if len(probe.Variants) > 0 {
			variantName = probe.Variants.Names()[0]
		}
	}

	loadOpts := []pipeline.CreatePipelineOption{pipeline.WithMutate()}
	if variantName != "" {
		loadOpts = append(loadOpts, pipeline.WithVariant(variantName))
	}
	foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, loadOpts...)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	type pipelineResponse struct {
		*pipeline.Pipeline
		LineageIssues     []lineageIssueSummary `json:"lineage_issues,omitempty"`
		LineageIncomplete bool                  `json:"lineage_incomplete,omitempty"`
	}
	response := pipelineResponse{Pipeline: foundPipeline}
	if lineage {
		panics := lineageWg.WaitAndRecover()
		if panics != nil {
			return cli.Exit("", 1)
		}

		defer sqlParser.Close()
		processedAssets := make(map[string]bool)
		lineage := lineagepackage.NewLineageExtractor(sqlParser).
			WithAssetDatabases(buildAssetDatabaseMap(assetPath, foundPipeline))
		for _, asset := range foundPipeline.Assets {
			errIssues := lineage.ColumnLineage(foundPipeline, asset, processedAssets)
			if errIssues != nil {
				for _, issue := range errIssues.Issues {
					response.LineageIssues = append(response.LineageIssues, lineageIssueSummary{Asset: issue.Task.Name, Error: issue.Description})
				}
			}
		}
		response.LineageIncomplete = len(response.LineageIssues) > 0
	}

	foundPipeline.WipeContentOfAssets()

	if !slimResponse {
		js, err := json.Marshal(response)
		if err != nil {
			printErrorJSON(err)
			return cli.Exit("", 1)
		}

		fmt.Println(string(js))
		return nil
	}

	type assetSummary struct {
		ID             string                       `json:"id"`
		Name           string                       `json:"name"`
		Type           pipeline.AssetType           `json:"type"`
		ExecutableFile *pipeline.ExecutableFile     `json:"executable_file"`
		DefinitionFile *pipeline.TaskDefinitionFile `json:"definition_file"`
		Upstreams      []pipeline.Upstream          `json:"upstreams"`
	}

	type pipelineSummary struct {
		pipelineResponse
		Assets []*assetSummary `json:"assets"`
	}

	ps := pipelineSummary{
		pipelineResponse: response,
		Assets:           make([]*assetSummary, len(foundPipeline.Assets)),
	}

	for i, asset := range foundPipeline.Assets {
		ps.Assets[i] = &assetSummary{
			ID:             asset.ID,
			Name:           asset.Name,
			Type:           asset.Type,
			ExecutableFile: &asset.ExecutableFile,
			DefinitionFile: &asset.DefinitionFile,
			Upstreams:      asset.Upstreams,
		}
	}

	js, err := json.Marshal(ps)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	fmt.Println(string(js))

	return err
}

func (r *ParseCommand) Run(ctx context.Context, assetPath string, lineage bool, variantName string) error {
	defer RecoverFromPanic()

	var lineageWg conc.WaitGroup
	var sqlParser *sqlparser.SQLParser

	if lineage {
		lineageWg.Go(func() {
			var err error
			sqlParser, err = sqlparser.NewSQLParser(false)
			if err != nil {
				printErrorJSON(err)
				panic(err)
			}

			err = sqlParser.Start()
			if err != nil {
				printErrorJSON(err)
				panic(err)
			}
		})
	}

	if assetPath == "" {
		errorPrinter.Printf("Please give an asset path to parse: bruin render <path to the asset file>)\n")
		return cli.Exit("", 1)
	}

	absoluteAssetPath, err := filepath.Abs(assetPath)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	pipelinePath, err := path.GetPipelineRootFromTask(absoluteAssetPath, PipelineDefinitionFiles)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	repoRoot, err := git.FindRepoFromPath(absoluteAssetPath)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	pipelineDefinitionPath, err := getPipelineDefinitionFullPath(pipelinePath)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	var foundPipeline *pipeline.Pipeline
	asset, err := DefaultPipelineBuilder.CreateAssetFromFile(absoluteAssetPath, nil)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	// Resolve the variant ahead of building the pipeline. Default to the first
	// variant so existing consumers that don't pass --variant still see a
	// materialized pipeline. We probe the raw pipeline.yml to discover variants
	// (no asset construction needed at this stage).
	rawPipe, err := pipeline.PipelineFromPath(pipelineDefinitionPath, afero.NewOsFs())
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}
	if variantName == "" && len(rawPipe.Variants) > 0 {
		variantName = rawPipe.Variants.Names()[0]
	}
	if variantName != "" && len(rawPipe.Variants) == 0 {
		err := fmt.Errorf("pipeline %q does not declare any variants but --variant=%q was provided", rawPipe.Name, variantName)
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	// column-level lineage requires the whole pipeline to be parsed by nature, therefore we need to use the default pipeline builder.
	// however, since the primary usecase of this command requires speed, we'll use a faster alternative if there's no lineage requested.
	if lineage {
		loadOpts := []pipeline.CreatePipelineOption{pipeline.WithMutate()}
		if variantName != "" {
			loadOpts = append(loadOpts, pipeline.WithVariant(variantName))
		}
		foundPipeline, err = DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelineDefinitionPath, loadOpts...)
	} else {
		foundPipeline = rawPipe
		if variantName != "" {
			if err := foundPipeline.ApplyVariantVariables(variantName); err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
		}
		err = DefaultPipelineBuilder.SetAssetColumnFromGlossary(asset, pipelineDefinitionPath)
	}

	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	asset, err = DefaultPipelineBuilder.MutateAsset(ctx, asset, foundPipeline)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	// Render the standalone asset's templated fields against the variant's
	// variables. The pipeline-level rendering already happened inside
	// CreatePipelineFromPath for the lineage path; here we ensure the loose
	// asset (CreateAssetFromFile) also reflects the variant.
	if variantName != "" {
		render := jinja.VariantRendererFactory(foundPipeline.Variables.Value(), variantName)
		if err := pipeline.RenderAssetTemplatedFields(asset, render); err != nil {
			printErrorJSON(err)
			return cli.Exit("", 1)
		}
	}

	var inferredUpstreams *[]string
	if asset.NeedsSQLDependencyInference(nil) {
		// Matching the query's tables to assets requires the siblings too.
		graph := foundPipeline
		if !lineage {
			loadOpts := []pipeline.CreatePipelineOption{pipeline.WithMutate()}
			if variantName != "" {
				loadOpts = append(loadOpts, pipeline.WithVariant(variantName))
			}
			// The editor can still inspect this asset while a sibling is invalid.
			graph, _ = DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelineDefinitionPath, loadOpts...)
		}
		names := addInferredUpstreams(asset, graph, absoluteAssetPath)
		inferredUpstreams = &names
	}

	lineageIssues := make([]*lineageIssueSummary, 0)

	if lineage {
		panics := lineageWg.WaitAndRecover()
		if panics != nil {
			return cli.Exit("", 1)
		}
		defer sqlParser.Close()

		processedAssets := make(map[string]bool)
		lineageExtractor := lineagepackage.NewLineageExtractor(sqlParser).
			WithAssetDatabases(buildAssetDatabaseMap(assetPath, foundPipeline))
		lineageErrors := lineageExtractor.ColumnLineage(foundPipeline, asset, processedAssets)
		if lineageErrors != nil {
			for _, issue := range lineageErrors.Issues {
				lineageIssues = append(lineageIssues, &lineageIssueSummary{
					Asset: issue.Task.Name,
					Error: issue.Description,
				})
			}
		}
	}

	type pipelineSummary struct {
		Name      string            `json:"name"`
		Schedule  pipeline.Schedule `json:"schedule"`
		StartDate string            `json:"start_date"`
	}

	// A sibling can be added or removed between inspecting the asset and
	// saving it. Let the editor echo the original inferred names, even if empty.
	type editorAsset struct {
		*pipeline.Asset
		InferredUpstreams *[]string `json:"inferred_upstreams,omitempty"`
	}
	response := editorAsset{Asset: asset, InferredUpstreams: inferredUpstreams}
	js, err := json.Marshal(struct {
		Asset         editorAsset            `json:"asset"`
		Pipeline      pipelineSummary        `json:"pipeline"`
		Repo          *git.Repo              `json:"repo"`
		LineageIssues []*lineageIssueSummary `json:"lineage_issues,omitempty"`
	}{
		Asset: response,
		Pipeline: pipelineSummary{
			Name:      foundPipeline.Name,
			Schedule:  foundPipeline.Schedule,
			StartDate: foundPipeline.StartDate,
		},
		LineageIssues: lineageIssues,
		Repo:          repoRoot,
	})
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}

	fmt.Println(string(js))

	return err
}

func PatchAsset() *cli.Command {
	return &cli.Command{
		Name:      "patch-asset",
		Usage:     "patch a single Bruin asset with the given fields",
		ArgsUsage: "[path to the asset definition]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "body",
				Usage:    "the JSON patch body (set upstreams to [] and explicit_empty_depends to true to disable SQL dependency inference)",
				Required: false,
			},
			&cli.BoolFlag{
				Name:        "convert",
				Usage:       "convert a SQL or Python file into a Bruin asset",
				Required:    false,
				DefaultText: "false",
			},
			&cli.StringFlag{
				Name:     "variant",
				Usage:    "the pipeline variant that produced the patch payload, when patching an asset in a variant pipeline",
				Required: false,
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			assetPath := c.Args().Get(0)
			if assetPath == "" {
				printErrorJSON(errors2.New("empty asset path given, you must provide an existing asset path"))
				return cli.Exit("", 1)
			}

			if c.Bool("convert") {
				return convertToBruinAsset(afero.NewOsFs(), assetPath) //nolint:contextcheck
			}

			asset, err := DefaultPipelineBuilder.CreateAssetFromFile(assetPath, nil)
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to create asset from the given path"))
				return cli.Exit("", 1)
			}

			asset, err = DefaultPipelineBuilder.MutateAsset(ctx, asset, nil)
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to patch the asset with the given json body"))
				return cli.Exit("", 1)
			}

			if asset == nil {
				printErrorJSON(errors2.New("the file in the given path does not seem to be an asset"))
				return cli.Exit("", 1)
			}

			body := []byte(c.String("body"))
			err = applyAssetPatch(ctx, assetPath, asset, body, c.String("variant"))
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to patch the asset with the given json body"))
				return cli.Exit("", 1)
			}

			err = asset.Persist(afero.NewOsFs())
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to save the asset to the file"))
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}

// addInferredUpstreams copies the edges inferred for the asset in the loaded
// pipeline, and returns the names an editor has to echo to keep them inferred.
func addInferredUpstreams(asset *pipeline.Asset, graph *pipeline.Pipeline, assetPath string) []string {
	if graph != nil {
		if inGraph := graph.GetAssetByPath(assetPath); inGraph != nil {
			for _, dep := range inGraph.Upstreams {
				known := slices.ContainsFunc(asset.Upstreams, func(u pipeline.Upstream) bool {
					return u.Type == dep.Type && u.Value == dep.Value
				})
				if dep.Implicit && !known {
					asset.Upstreams = append(asset.Upstreams, dep)
				}
			}
		}
	}
	names := []string{}
	for _, dep := range asset.Upstreams {
		if dep.Type == "asset" && dep.Mode == pipeline.UpstreamModeFull {
			names = append(names, dep.Value)
		}
	}
	return names
}

func findRawPipelineForAsset(assetPath string) (string, string, *pipeline.Pipeline, bool) {
	absoluteAssetPath, err := filepath.Abs(assetPath)
	if err != nil {
		return "", "", nil, false
	}
	pipelinePath, err := path.GetPipelineRootFromTask(absoluteAssetPath, PipelineDefinitionFiles)
	if err != nil {
		return "", "", nil, false
	}
	pipelineDefinitionPath, err := getPipelineDefinitionFullPath(pipelinePath)
	if err != nil {
		return "", "", nil, false
	}
	rawPipe, err := pipeline.PipelineFromPath(pipelineDefinitionPath, afero.NewOsFs())
	if err != nil {
		return "", "", nil, false
	}
	return absoluteAssetPath, pipelineDefinitionPath, rawPipe, true
}

func inferredUpstreamsForNonVariant(ctx context.Context, pipelineDefinitionPath, absoluteAssetPath string) ([]pipeline.Upstream, bool) {
	foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelineDefinitionPath, pipeline.WithMutate())
	if err != nil || foundPipeline == nil {
		return nil, false
	}
	graphAsset := foundPipeline.GetAssetByPath(absoluteAssetPath)
	if graphAsset == nil {
		return nil, false
	}
	var inferred []pipeline.Upstream
	for _, u := range graphAsset.Upstreams {
		if u.Implicit {
			inferred = append(inferred, u)
		}
	}
	return inferred, true
}

func applyAssetPatch(ctx context.Context, assetPath string, asset *pipeline.Asset, body []byte, variantName string) error {
	var patch map[string]json.RawMessage
	if err := json.Unmarshal(body, &patch); err != nil {
		return err
	}
	upstreams, present := patch["upstreams"]
	if !present {
		return asset.ApplyJSONPatch(body)
	}

	var baseDefaults []pipeline.Upstream
	if asset.Type == pipeline.AssetTypeInference && asset.Parameters != nil {
		if inputAsset, ok := asset.Parameters.GetString("input_asset"); ok && strings.TrimSpace(inputAsset) != "" {
			baseDefaults = append(baseDefaults, pipeline.Upstream{
				Type:  "asset",
				Value: strings.TrimSpace(inputAsset),
				Mode:  pipeline.UpstreamModeFull,
			})
		}
	}

	fallback := pipeline.JSONPatchContext{DefaultUpstreams: baseDefaults}
	absoluteAssetPath, pipelineDefinitionPath, rawPipe, ok := findRawPipelineForAsset(assetPath)
	if !ok {
		return asset.ApplyJSONPatch(body, fallback)
	}

	if variantName != "" && len(rawPipe.Variants) == 0 {
		return fmt.Errorf("pipeline %q does not declare any variants but --variant=%q was provided", rawPipe.Name, variantName)
	}

	// A targeted clear or reset needs no sibling graph. A full editor payload
	// with an empty list may instead be an unchanged metadata round trip.
	if len(patch) == 1 || (len(patch) == 2 && patch["explicit_empty_depends"] != nil) {
		var entries []json.RawMessage
		if json.Unmarshal(upstreams, &entries) == nil && len(entries) == 0 {
			if variantName != "" {
				if err := rawPipe.ApplyVariantVariables(variantName); err != nil {
					return err
				}
			}
			return asset.ApplyJSONPatch(body)
		}
	}

	needsInference := asset.NeedsSQLDependencyInference(rawPipe.DefaultValues)
	hasDefaults := rawPipe.DefaultValues != nil && len(rawPipe.DefaultValues.Upstreams) > 0

	if len(rawPipe.Variants) == 0 {
		defaults := append([]pipeline.Upstream(nil), baseDefaults...)
		if hasDefaults {
			defaults = append(defaults, rawPipe.DefaultValues.Upstreams...)
		}
		patchCtx := pipeline.JSONPatchContext{DefaultUpstreams: defaults}
		if needsInference {
			if inferred, ok := inferredUpstreamsForNonVariant(ctx, pipelineDefinitionPath, absoluteAssetPath); ok {
				patchCtx.InferredUpstreams = inferred
				patchCtx.HasInferredSet = true
			}
		}
		return asset.ApplyJSONPatch(body, patchCtx)
	}

	variantsToCheck := rawPipe.Variants.Names()
	if variantName != "" {
		variantsToCheck = []string{variantName}
	}

	var patchedName string
	if raw, ok := patch["name"]; ok {
		_ = json.Unmarshal(raw, &patchedName) // Applying the patch reports invalid values.
	}

	// The snapshot tells whether the payload changes the dependencies. If it
	// doesn't, a broken sibling must not block saving the other fields.
	hasSnapshot := needsInference && patch["inferred_upstreams"] != nil && string(patch["inferred_upstreams"]) != "null"
	var unresolved error

	var resolved pipeline.JSONPatchContext
	var selected *patchVariant
	variants := make([]*patchVariant, 0, len(variantsToCheck))
	for _, variant := range variantsToCheck {
		current, err := loadPatchVariant(ctx, pipelineDefinitionPath, absoluteAssetPath, variant, asset.Name, needsInference)
		if err == nil && needsInference {
			err = current.loadErr
		}
		if err != nil {
			err = fmt.Errorf("failed to resolve variant %q for asset %q: %w", variant, asset.Name, err)
			if current == nil || !hasSnapshot {
				return err
			}
			unresolved = cmp.Or(unresolved, err)
		}
		variants = append(variants, current)
		currentCtx := fallback
		if defaults := current.pipeline.DefaultValues; defaults != nil {
			currentCtx.DefaultUpstreams = append(slices.Clone(fallback.DefaultUpstreams), defaults.Upstreams...)
		}
		if graphAsset := current.pipeline.GetAssetByPath(absoluteAssetPath); needsInference && graphAsset != nil {
			currentCtx.HasInferredSet = true
			for _, u := range graphAsset.Upstreams {
				if u.Implicit {
					currentCtx.InferredUpstreams = append(currentCtx.InferredUpstreams, u)
				}
			}
		}
		if selected == nil {
			selected, resolved = current, currentCtx
			continue
		}
		// Without --variant, the rendered name tells which variant the editor showed.
		if patchedName != "" && selected.assetName != patchedName && current.assetName == patchedName {
			selected = current
		}
		if !needsInference {
			// Any variant's defaults can be in the payload, and none belong in the file.
			resolved.DefaultUpstreams = append(resolved.DefaultUpstreams, currentCtx.DefaultUpstreams...)
			continue
		}
		// A broken variant has no inferred set to compare.
		sameInferred := unresolved != nil || (resolved.HasInferredSet == currentCtx.HasInferredSet &&
			pipeline.UpstreamsMatchSet(resolved.InferredUpstreams, currentCtx.InferredUpstreams))
		if !sameInferred || !pipeline.UpstreamsMatchSet(resolved.DefaultUpstreams, currentCtx.DefaultUpstreams) {
			return fmt.Errorf("pipeline %q has variant-specific dependencies for asset %q; pass --variant to patch upstreams", rawPipe.Name, asset.Name)
		}
	}

	// The definition is shared by all variants, so write source expressions
	// instead of the values one variant renders. The selected variant goes last
	// to win when an expression of another variant renders the same value.
	originalName := asset.Name
	originalValues := make(map[string]string, len(asset.Upstreams))
	variants = append(slices.DeleteFunc(variants, func(v *patchVariant) bool { return v == selected }), selected)
	declared := slices.Clone(asset.Upstreams)
	if hasDefaults {
		declared = append(slices.Clone(rawPipe.DefaultValues.Upstreams), declared...)
	}
	for _, variant := range variants {
		for _, dep := range declared {
			if rendered, err := variant.render(dep.Value); err == nil {
				originalValues[dep.Type+"\x00"+rendered] = dep.Value
			}
		}
	}
	for i := range asset.Upstreams {
		if rendered, err := selected.render(asset.Upstreams[i].Value); err == nil {
			asset.Upstreams[i].Value = rendered
		}
	}
	if err := asset.ApplyJSONPatch(body, resolved); err != nil {
		return err
	}
	if unresolved != nil && (asset.OptsOutOfSQLDependencies() || slices.ContainsFunc(asset.Upstreams, func(u pipeline.Upstream) bool { return !u.Implicit })) {
		return unresolved
	}
	if selected.assetName != "" && selected.assetName == asset.Name {
		asset.Name = originalName
	}
	for i := range asset.Upstreams {
		dep := &asset.Upstreams[i]
		if dep.Implicit {
			continue
		}
		if value, ok := originalValues[dep.Type+"\x00"+dep.Value]; ok {
			dep.Value = value
		} else if dep.Type == "asset" || dep.Type == "" {
			for _, variant := range slices.Backward(variants) {
				if source := variant.pipeline.GetAssetByName(dep.Value); source != nil {
					dep.Value = source.DeclarationName()
					break
				}
			}
		}
	}
	return nil
}

// patchVariant is one variant's view of the asset being patched.
type patchVariant struct {
	pipeline  *pipeline.Pipeline
	render    pipeline.RenderFunc
	assetName string
	loadErr   error // Set when an asset in the pipeline is broken.
}

func loadPatchVariant(ctx context.Context, pipelinePath, assetPath, variant, nameTemplate string, needsInference bool) (*patchVariant, error) {
	opts := []pipeline.CreatePipelineOption{pipeline.WithMutate(), pipeline.WithVariant(variant)}
	if !needsInference {
		// New dependencies still need the variant's rendered asset index.
		opts = append(opts, pipeline.WithoutSQLDependencyInference())
	}
	pl, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, opts...)
	loadErr := err
	if loadErr != nil {
		// A broken sibling must not block saves that don't need it. The
		// variant's variables are enough to recognize the asset's own templates.
		pl, err = pipeline.PipelineFromPath(pipelinePath, afero.NewOsFs())
		if err != nil {
			return nil, err
		}
		if err := pl.ApplyVariantVariables(variant); err != nil {
			return nil, err
		}
	}
	v := &patchVariant{pipeline: pl, loadErr: loadErr, render: jinja.VariantRendererFactory(pl.Variables.Value(), variant)}
	if loadErr != nil && pl.DefaultValues != nil {
		for i := range pl.DefaultValues.Upstreams {
			dep := &pl.DefaultValues.Upstreams[i]
			if rendered, err := v.render(dep.Value); err == nil {
				dep.Value = rendered
			}
		}
	}
	// The graph also resolves names derived from templated directory paths.
	if graphAsset := pl.GetAssetByPath(assetPath); graphAsset != nil {
		v.assetName = graphAsset.Name
	} else if rendered, err := v.render(nameTemplate); err == nil {
		v.assetName = rendered
	}
	return v, nil
}

func PatchPipeline() *cli.Command {
	return &cli.Command{
		Name:      "patch-pipeline",
		Usage:     "patch a single Bruin pipeline with the given fields",
		ArgsUsage: "[path to the pipeline definition]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "body",
				Usage:    "the JSON object containing the patch body",
				Required: false,
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			pipelinePath := c.Args().Get(0)
			if pipelinePath == "" {
				printErrorJSON(errors2.New("empty pipeline path given, you must provide an existing pipeline path"))
				return cli.Exit("", 1)
			}

			p, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithMutate(), pipeline.WithOnlyPipeline())
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to load pipeline"))
				return cli.Exit("", 1)
			}

			if err := json.Unmarshal([]byte(c.String("body")), &p); err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to apply patch to pipeline"))
				return cli.Exit("", 1)
			}

			p.DefinitionFile.Path = pipelinePath

			fs := afero.NewOsFs()
			err = p.Persist(fs)
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to save the pipeline to the file"))
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}

func convertToBruinAsset(fs afero.Fs, filePath string) error {
	// Check if file exists
	exists, err := afero.Exists(fs, filePath)
	if err != nil {
		printErrorJSON(errors2.Wrap(err, "failed to check if file exists"))
		return cli.Exit("", 1)
	}
	if !exists {
		printErrorJSON(errors2.New("file does not exist"))
		return cli.Exit("", 1)
	}

	content, err := afero.ReadFile(fs, filePath)
	if err != nil {
		printErrorJSON(errors2.Wrap(err, "failed to read file"))
		return cli.Exit("", 1)
	}

	fileName := filepath.Base(filePath)
	ext := strings.ToLower(filepath.Ext(filePath))

	// Try to determine the majority asset type from the pipeline
	assetType := pipeline.AssetTypeBigqueryQuery // default fallback
	pipelineRootPath, err := path.GetPipelineRootFromTask(filePath, PipelineDefinitionFiles)
	if err != nil {
		printErrorJSON(errors2.Wrap(err, "failed to get pipeline root path"))
	}
	if foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(context.Background(), pipelineRootPath); err == nil {
		assetType = foundPipeline.GetMajorityAssetTypesFromSQLAssets(pipeline.AssetTypeBigqueryQuery)
	}
	if err != nil {
		printErrorJSON(errors2.Wrap(err, "failed to create asset"))
	}

	if ext != ".sql" && ext != ".py" {
		return nil
	}
	asset := &pipeline.Asset{
		Type: assetType,
		ExecutableFile: pipeline.ExecutableFile{
			Name:    fileName,
			Path:    filePath,
			Content: string(content),
		},
		Materialization: pipeline.Materialization{
			Type: "table",
		},
	}

	if ext == ".py" {
		asset.Type = ""
		asset.Description = "this is a python asset"
		asset.Materialization = pipeline.Materialization{} // Clear materialization for Python assets
	}

	err = asset.Persist(fs)
	if err != nil {
		printErrorJSON(errors2.Wrap(err, "failed to persist asset"))
		return cli.Exit("", 1)
	}

	return nil
}

func FetchDatabases() *cli.Command {
	return &cli.Command{
		Name:   "fetch-databases",
		Usage:  "Fetch available databases/datasets for a specified connection",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml. Specifies the configuration environment for the database fetch.",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			fs := afero.NewOsFs()
			connectionName := c.String("connection")
			environment := c.String("environment")
			output := c.String("output")

			// Get connection from config
			conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, c.String("config-file"))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to get database connection"))
			}

			// Check if connection supports GetDatabases
			fetcher, ok := conn.(interface {
				GetDatabases(ctx context.Context) ([]string, error)
			})
			if !ok {
				return handleError(output, fmt.Errorf("connection type '%s' does not support database fetching", connectionName))
			}

			// Get databases
			// ctx is already available from function signature
			databases, err := fetcher.GetDatabases(query.WithQueryType(ctx, query.QueryTypeSchema))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to retrieve databases"))
			}

			// Output result based on format specified
			switch output {
			case outputFormatPlain:
				printDatabases(databases)
			case "json":
				type jsonResponse struct {
					Databases []string `json:"databases"`
					ConnName  string   `json:"connection_name"`
					Count     int      `json:"count"`
				}

				finalOutput := jsonResponse{
					Databases: databases,
					ConnName:  connectionName,
					Count:     len(databases),
				}

				jsonData, err := json.Marshal(finalOutput)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
				}
				fmt.Println(string(jsonData))
			default:
				return handleError(output, fmt.Errorf("invalid output type: %s", output))
			}

			return nil
		},
	}
}

func printDatabases(databases []string) {
	if len(databases) == 0 {
		fmt.Println("No databases found")
		return
	}

	fmt.Printf("Found %d database(s):\n", len(databases))
	fmt.Println(strings.Repeat("=", 30))

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Database"})

	for _, db := range databases {
		t.AppendRow(table.Row{db})
	}

	t.SetStyle(table.StyleLight)
	t.Render()
}

func FetchTables() *cli.Command {
	return &cli.Command{
		Name:   "fetch-tables",
		Usage:  "Fetch table names for a specified database/dataset",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "database",
				Aliases:  []string{"d"},
				Usage:    "the name of the database/dataset to fetch columns from",
				Required: true,
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml. Specifies the configuration environment for the table fetch.",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			fs := afero.NewOsFs()
			connectionName := c.String("connection")
			databaseName := c.String("database")
			environment := c.String("environment")
			output := c.String("output")

			conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, c.String("config-file"))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to get database connection"))
			}

			if fetcherWithSchemas, ok := conn.(interface {
				GetTablesWithSchemas(ctx context.Context, databaseName string) (map[string][]string, error)
			}); ok {
				tables, err := fetcherWithSchemas.GetTablesWithSchemas(ctx, databaseName)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to retrieve tables"))
				}

				switch output {
				case outputFormatPlain:
					printTableNamesWithSchemas(databaseName, tables)
				case "json":
					type jsonResponse struct {
						Database   string              `json:"database"`
						Schemas    map[string][]string `json:"schemas"`
						ConnName   string              `json:"connection_name"`
						TableCount int                 `json:"table_count"`
					}

					totalTables := 0
					for _, schemaTables := range tables {
						totalTables += len(schemaTables)
					}

					finalOutput := jsonResponse{
						Database:   databaseName,
						Schemas:    tables,
						ConnName:   connectionName,
						TableCount: totalTables,
					}

					jsonData, err := json.Marshal(finalOutput)
					if err != nil {
						return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
					}
					fmt.Println(string(jsonData))
				default:
					return handleError(output, fmt.Errorf("invalid output type: %s", output))
				}
				return nil
			}

			if fetcher, ok := conn.(interface {
				GetTables(ctx context.Context, databaseName string) ([]string, error)
			}); ok {
				tables, err := fetcher.GetTables(query.WithQueryType(ctx, query.QueryTypeSchema), databaseName)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to retrieve tables"))
				}

				switch output {
				case outputFormatPlain:
					printTableNames(databaseName, tables)
				case "json":
					type jsonResponse struct {
						Database   string   `json:"database"`
						Tables     []string `json:"tables"`
						ConnName   string   `json:"connection_name"`
						TableCount int      `json:"table_count"`
					}

					finalOutput := jsonResponse{
						Database:   databaseName,
						Tables:     tables,
						ConnName:   connectionName,
						TableCount: len(tables),
					}

					jsonData, err := json.Marshal(finalOutput)
					if err != nil {
						return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
					}
					fmt.Println(string(jsonData))
				default:
					return handleError(output, fmt.Errorf("invalid output type: %s", output))
				}
				return nil
			}

			return handleError(output, fmt.Errorf("connection type '%s' does not support table fetching", connectionName))
		},
	}
}

func printTableNames(databaseName string, tables []string) {
	if len(tables) == 0 {
		fmt.Printf("No tables found in database '%s'\n", databaseName)
		return
	}

	fmt.Printf("Database: %s\n", databaseName)
	fmt.Printf("Found %d table(s):\n", len(tables))
	fmt.Println(strings.Repeat("=", 30))

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Table"})

	for _, tableName := range tables {
		t.AppendRow(table.Row{tableName})
	}

	t.SetStyle(table.StyleLight)
	t.Render()
}

func printTableNamesWithSchemas(databaseName string, tables map[string][]string) {
	if len(tables) == 0 {
		fmt.Printf("No tables found in database '%s'\n", databaseName)
		return
	}

	totalTables := 0
	for _, schemaTables := range tables {
		totalTables += len(schemaTables)
	}

	fmt.Printf("Database: %s\n", databaseName)
	fmt.Printf("Found %d table(s) in %d schema(s):\n", totalTables, len(tables))
	fmt.Println(strings.Repeat("=", 50))

	schemaNames := make([]string, 0, len(tables))
	for schemaName := range tables {
		schemaNames = append(schemaNames, schemaName)
	}
	sort.Strings(schemaNames)

	for _, schemaName := range schemaNames {
		schemaTables := tables[schemaName]
		fmt.Printf("\nSchema: %s (%d table(s))\n", schemaName, len(schemaTables))

		t := table.NewWriter()
		t.SetOutputMirror(os.Stdout)
		t.AppendHeader(table.Row{"Table"})

		for _, tableName := range schemaTables {
			t.AppendRow(table.Row{tableName})
		}

		t.SetStyle(table.StyleLight)
		t.Render()
	}
}

func FetchColumns() *cli.Command {
	return &cli.Command{
		Name:   "fetch-columns",
		Usage:  "Fetch column information for a specified table in a database/dataset",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "database",
				Aliases:  []string{"d"},
				Usage:    "the name of the database/dataset",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "table",
				Aliases:  []string{"t"},
				Usage:    "the name of the table to fetch columns from",
				Required: true,
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml. Specifies the configuration environment for the column fetch.",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			fs := afero.NewOsFs()
			connectionName := c.String("connection")
			databaseName := c.String("database")
			tableName := c.String("table")
			environment := c.String("environment")
			output := c.String("output")

			// Get connection from config
			conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, c.String("config-file"))
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to get database connection"))
			}

			// Check if connection supports GetColumns
			fetcher, ok := conn.(interface {
				GetColumns(ctx context.Context, databaseName, tableName string) ([]*ansisql.DBColumn, error)
			})
			if !ok {
				return handleError(output, fmt.Errorf("connection type '%s' does not support column fetching", connectionName))
			}

			// Get columns
			// ctx is already available from function signature
			columns, err := fetcher.GetColumns(query.WithQueryType(ctx, query.QueryTypeSchema), databaseName, tableName)
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to retrieve columns"))
			}

			// Output result based on format specified
			switch output {
			case outputFormatPlain:
				printColumns(databaseName, tableName, columns)
			case "json":
				type jsonResponse struct {
					Database    string              `json:"database"`
					Table       string              `json:"table"`
					Columns     []*ansisql.DBColumn `json:"columns"`
					ConnName    string              `json:"connection_name"`
					ColumnCount int                 `json:"column_count"`
				}

				finalOutput := jsonResponse{
					Database:    databaseName,
					Table:       tableName,
					Columns:     columns,
					ConnName:    connectionName,
					ColumnCount: len(columns),
				}

				jsonData, err := json.Marshal(finalOutput)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
				}
				fmt.Println(string(jsonData))
			default:
				return handleError(output, fmt.Errorf("invalid output type: %s", output))
			}

			return nil
		},
	}
}

func printColumns(databaseName, tableName string, columns []*ansisql.DBColumn) {
	if len(columns) == 0 {
		fmt.Printf("No columns found in table '%s.%s'\n", databaseName, tableName)
		return
	}

	fmt.Printf("Database: %s\n", databaseName)
	fmt.Printf("Table: %s\n", tableName)
	fmt.Printf("Found %d column(s):\n", len(columns))
	fmt.Println(strings.Repeat("=", 60))

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Column", "Type", "Nullable", "Primary Key", "Unique"})

	for _, col := range columns {
		nullable := "NO"
		if col.Nullable {
			nullable = "YES"
		}
		primaryKey := "NO"
		if col.PrimaryKey {
			primaryKey = "YES"
		}
		unique := "NO"
		if col.Unique {
			unique = "YES"
		}

		t.AppendRow(table.Row{col.Name, col.Type, nullable, primaryKey, unique})
	}

	t.SetStyle(table.StyleLight)
	t.Render()
}

func ListTemplates() *cli.Command {
	return &cli.Command{
		Name:   "list-templates",
		Usage:  "List all available Bruin templates",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			output := c.String("output")

			folders, err := templates.Templates.ReadDir(".")
			if err != nil {
				return handleError(output, errors2.Wrap(err, "failed to read templates directory"))
			}

			templateList := make([]string, 0)
			for _, entry := range folders {
				if entry.IsDir() {
					templateList = append(templateList, entry.Name())
				}
			}

			// Output result based on format specified
			switch output {
			case outputFormatPlain:
				printTemplates(templateList)
			case "json":
				type jsonResponse struct {
					Templates []string `json:"templates"`
					Count     int      `json:"count"`
				}

				finalOutput := jsonResponse{
					Templates: templateList,
					Count:     len(templateList),
				}

				jsonData, err := json.Marshal(finalOutput)
				if err != nil {
					return handleError(output, errors2.Wrap(err, "failed to marshal result to JSON"))
				}
				fmt.Println(string(jsonData))
			default:
				return handleError(output, fmt.Errorf("invalid output type: %s", output))
			}

			return nil
		},
	}
}

func printTemplates(templates []string) {
	if len(templates) == 0 {
		fmt.Println("No templates found")
		return
	}

	fmt.Printf("Found %d template(s):\n", len(templates))
	fmt.Println(strings.Repeat("=", 30))

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Template"})

	for _, template := range templates {
		t.AppendRow(table.Row{template})
	}

	t.SetStyle(table.StyleLight)
	t.Render()
}

func AssetMetadata() *cli.Command {
	return &cli.Command{
		Name:      "asset-metadata",
		Usage:     "run a dry-run for a BigQuery asset or sensor and return query metadata",
		ArgsUsage: "[path to the asset sql file or sensor yaml file]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the environment to use",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.StringFlag{
				Name:        "start-date",
				Usage:       "the start date of the range the asset will run for in YYYY-MM-DD, YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.ffffff format",
				DefaultText: "beginning of the previous UTC day, e.g. " + defaultStartDate.Format("2006-01-02 15:04:05.000000"),
				Value:       defaultStartDate.Format("2006-01-02 15:04:05.000000"),
				Sources:     cli.EnvVars("BRUIN_START_DATE"),
			},
			&cli.StringFlag{
				Name:        "end-date",
				Usage:       "the end date of the range the asset will run for in YYYY-MM-DD, YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.ffffff format",
				DefaultText: "end of the previous UTC day, e.g. " + defaultEndDate.Format("2006-01-02 15:04:05") + ".999999",
				Value:       defaultEndDate.Format("2006-01-02 15:04:05") + ".999999",
				Sources:     cli.EnvVars("BRUIN_END_DATE"),
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			assetPath := c.Args().Get(0)
			if assetPath == "" {
				return cli.Exit("asset path is required", 1)
			}

			environment := c.String("environment")

			fs := afero.NewOsFs()

			pp, err := GetPipelineAndAsset(ctx, assetPath, fs, c.String("config-file"))
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			// Load config and switch environment if specified
			cm := pp.Config
			if environment != "" {
				err = switchEnvironment(environment, false, cm, os.Stdin)
				if err != nil {
					return err
				}
			}

			ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, cm.Path())
			ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, cm.SelectedEnvironmentName)
			manager, errs := connectionManagerFromConfig(ctx, cm, makeLogger(false))
			if len(errs) > 0 {
				printErrorJSON(errs[0])
				return cli.Exit("", 1)
			}

			startDateStr := c.String("start-date")
			endDateStr := c.String("end-date")

			startDate, endDate, err := ParseDate(startDateStr, endDateStr, makeLogger(false))
			if err != nil {
				return cli.Exit("", 1)
			}

			// Load macros from the pipeline's macros directory
			macroContent, err := jinja.LoadMacros(afero.NewOsFs(), pp.Pipeline.MacrosPath)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			renderer := jinja.NewRendererWithStartEndDatesAndMacros(&startDate, &endDate, &defaultExecutionDate, pp.Pipeline.Name, "asset-metadata-run", pp.Pipeline.Variables.Value(), macroContent)
			whole := &query.WholeFileExtractor{Fs: afero.NewOsFs(), Renderer: renderer}
			extractor, err := whole.CloneForAsset(ctx, pp.Pipeline, pp.Asset)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			dryRunner := bigquery.DryRunner{
				ConnectionGetter: manager,
				QueryExtractor:   extractor,
			}

			response, err := dryRunner.DryRun(ctx, *pp.Pipeline, *pp.Asset, pp.Config)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			out, err := json.Marshal(response)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}
			fmt.Println(string(out))
			return nil
		},
	}
}

// IngestrSources returns a CLI command that lists available tables for ingestr sources.
func IngestrSources() *cli.Command {
	return &cli.Command{
		Name:   "ingestr-sources",
		Usage:  "List available tables for ingestr sources",
		Before: telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "source",
				Aliases: []string{"s"},
				Usage:   "the name of the source to get tables for (e.g., stripe, shopify, hubspot)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			sourceName := c.String("source")

			// If source is specified, get tables for that source only
			if sourceName != "" {
				source, err := ingestr.GetSourceTables(sourceName)
				if err != nil {
					printErrorJSON(errors2.Wrapf(err, "failed to get tables for source '%s'", sourceName))
					return cli.Exit("", 1)
				}

				jsonData, err := json.Marshal(source)
				if err != nil {
					printErrorJSON(errors2.Wrap(err, "failed to marshal result to JSON"))
					return cli.Exit("", 1)
				}
				fmt.Println(string(jsonData))
				return nil
			}

			// Get all sources
			sources := ingestr.GetAllSources()

			type jsonResponse struct {
				Sources []*ingestr.Source `json:"sources"`
				Count   int               `json:"count"`
			}

			finalOutput := jsonResponse{
				Sources: sources,
				Count:   len(sources),
			}

			jsonData, err := json.Marshal(finalOutput)
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to marshal result to JSON"))
				return cli.Exit("", 1)
			}
			fmt.Println(string(jsonData))
			return nil
		},
	}
}

// LockDependenciesCommand handles locking Python dependencies for assets.
type LockDependenciesCommand struct {
	builder taskCreator
}

// LockDependenciesResult contains the result of locking dependencies.
type LockDependenciesResult struct {
	RequirementsPath string
	PythonVersion    string
	InputPath        string
	DependencyType   python.DependencyType
	ProjectRoot      string
}

// FindDependencyPath finds the dependency configuration for the given input.
// It handles direct requirements.txt files, pyproject.toml projects, and Python assets.
func (l *LockDependenciesCommand) FindDependencyPath(inputPath string) (*LockDependenciesResult, error) {
	// Get absolute path
	absolutePath, err := filepath.Abs(inputPath)
	if err != nil {
		return nil, errors2.Wrap(err, "failed to get absolute path")
	}

	// Find the git repo
	repo, err := git.FindRepoFromPath(absolutePath)
	if err != nil {
		return nil, errors2.Wrap(err, "failed to find repository")
	}

	// Check if input is a requirements.txt file directly
	if strings.HasSuffix(inputPath, "requirements.txt") {
		return &LockDependenciesResult{
			RequirementsPath: absolutePath,
			InputPath:        absolutePath,
			DependencyType:   python.DependencyTypeRequirementsTxt,
			ProjectRoot:      filepath.Dir(absolutePath),
		}, nil
	}

	// Check if input is a pyproject.toml file directly
	if strings.HasSuffix(inputPath, "pyproject.toml") {
		return &LockDependenciesResult{
			InputPath:      absolutePath,
			DependencyType: python.DependencyTypePyproject,
			ProjectRoot:    filepath.Dir(absolutePath),
		}, nil
	}

	switch strings.ToLower(filepath.Ext(inputPath)) {
	case ".sql", ".r":
		return nil, errors2.New("asset is not a Python asset")
	}

	// Parse the asset
	asset, err := l.builder.CreateAssetFromFile(absolutePath, nil)
	if err != nil {
		return nil, errors2.Wrap(err, "failed to parse asset")
	}

	if asset == nil {
		return nil, errors2.New("file is not a valid asset")
	}

	// Check if asset is a Python asset
	if asset.Type != pipeline.AssetTypePython && !strings.HasSuffix(asset.ExecutableFile.Path, ".py") {
		return nil, errors2.New("asset is not a Python asset")
	}

	// Find dependency configuration
	moduleFinder := &python.ModulePathFinder{}
	depConfig, err := moduleFinder.FindDependencyConfig(repo.Path, &asset.ExecutableFile)
	if err != nil {
		return nil, errors2.Wrap(err, "failed to find dependency configuration")
	}

	if depConfig.Type == python.DependencyTypeNone {
		return nil, errors2.New("no dependency configuration found for this asset (no requirements.txt or pyproject.toml)")
	}

	return &LockDependenciesResult{
		RequirementsPath: depConfig.RequirementsTxt,
		InputPath:        absolutePath,
		DependencyType:   depConfig.Type,
		ProjectRoot:      depConfig.ProjectRoot,
	}, nil
}

// InstallDuckDBDrivers installs the DuckDB drivers, so images can include them
// instead of downloading them on every run.
func InstallDuckDBDrivers() *cli.Command {
	return installDuckDBDriversCommand(duck.InstallDrivers)
}

func installDuckDBDriversCommand(install func(context.Context) error) *cli.Command {
	return &cli.Command{
		Name:  "install-duckdb-drivers",
		Usage: "install the DuckDB ADBC drivers",
		Action: func(ctx context.Context, c *cli.Command) error {
			if err := install(ctx); err != nil {
				return cli.Exit(err.Error(), 1)
			}
			return nil
		},
	}
}

// LockAssetDependencies returns a CLI command that locks Python dependencies for an asset.
// It finds the asset's dependency configuration and locks versions using either
// uv pip compile (for requirements.txt) or uv lock (for pyproject.toml).
func LockAssetDependencies() *cli.Command {
	return &cli.Command{
		Name:      "lock-asset-dependencies",
		Usage:     "Lock Python dependencies for a Bruin asset using uv",
		ArgsUsage: "[path to the asset definition, requirements.txt, or pyproject.toml]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:        "python-version",
				Aliases:     []string{"p"},
				Usage:       "Python version to use for dependency resolution (e.g., 3.11, 3.12)",
				DefaultText: "3.11",
				Value:       "3.11",
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Value:       "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			assetPath := c.Args().Get(0)
			if assetPath == "" {
				printErrorJSON(errors2.New("asset path is required"))
				return cli.Exit("", 1)
			}

			pythonVersion := c.String("python-version")
			output := c.String("output")

			// Validate Python version
			if !python.AvailablePythonVersions[pythonVersion] {
				printErrorJSON(errors2.Errorf("unsupported Python version: %s. Supported versions: %s", pythonVersion, strings.Join(python.SortedPythonVersions, ", ")))
				return cli.Exit("", 1)
			}

			// Find dependency configuration
			cmd := &LockDependenciesCommand{
				builder: DefaultPipelineBuilder,
			}

			result, err := cmd.FindDependencyPath(assetPath)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			result.PythonVersion = pythonVersion

			// Ensure uv is installed
			uvChecker := &uv.Checker{}
			uvBinaryPath, err := uvChecker.EnsureUvInstalled(ctx)
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to ensure uv is installed"))
				return cli.Exit("", 1)
			}

			var execCmd *exec.Cmd
			switch result.DependencyType { //nolint:exhaustive
			case python.DependencyTypePyproject:
				// uv lock --python <version>
				execCmd = exec.CommandContext(ctx, uvBinaryPath, "lock", "--python", pythonVersion) //nolint:gosec
				execCmd.Dir = result.ProjectRoot

			case python.DependencyTypeRequirementsTxt:
				// uv pip compile requirements.txt -o requirements.txt --python-version X.Y --no-header
				execCmd = exec.CommandContext(ctx, uvBinaryPath, "pip", "compile", result.RequirementsPath, "-o", result.RequirementsPath, "--python-version", pythonVersion, "--quiet", "--no-header") //nolint:gosec
				execCmd.Dir = result.ProjectRoot

			default:
				printErrorJSON(errors2.New("no supported dependency configuration found"))
				return cli.Exit("", 1)
			}

			execCmd.Env, err = uv.Environment()
			if err != nil {
				printErrorJSON(errors2.Wrap(err, "failed to configure uv environment"))
				return cli.Exit("", 1)
			}
			execCmd.Stdout = os.Stdout
			execCmd.Stderr = os.Stderr

			err = execCmd.Run()
			if err != nil {
				if result.DependencyType == python.DependencyTypePyproject {
					printErrorJSON(errors2.Wrap(err, "failed to lock dependencies with uv lock"))
				} else {
					printErrorJSON(errors2.Wrap(err, "failed to lock dependencies with uv pip compile"))
				}
				return cli.Exit("", 1)
			}

			// Output result
			switch output {
			case outputFormatPlain:
				if result.DependencyType == python.DependencyTypePyproject {
					fmt.Printf("Successfully locked dependencies in %s\n", filepath.Join(result.ProjectRoot, "uv.lock"))
				} else {
					fmt.Printf("Successfully locked dependencies in %s\n", result.RequirementsPath)
				}
			case "json":
				type jsonResponse struct {
					RequirementsPath string `json:"requirements_path,omitempty"`
					LockFilePath     string `json:"lock_file_path,omitempty"`
					PythonVersion    string `json:"python_version"`
					AssetPath        string `json:"asset_path"`
					DependencyType   string `json:"dependency_type"`
					Success          bool   `json:"success"`
				}

				finalOutput := jsonResponse{
					PythonVersion: pythonVersion,
					AssetPath:     result.InputPath,
					Success:       true,
				}

				if result.DependencyType == python.DependencyTypePyproject {
					finalOutput.DependencyType = "pyproject"
					finalOutput.LockFilePath = filepath.Join(result.ProjectRoot, "uv.lock")
				} else {
					finalOutput.DependencyType = "requirements_txt"
					finalOutput.RequirementsPath = result.RequirementsPath
				}

				jsonData, err := json.Marshal(finalOutput)
				if err != nil {
					printErrorJSON(errors2.Wrap(err, "failed to marshal result to JSON"))
					return cli.Exit("", 1)
				}
				fmt.Println(string(jsonData))
			default:
				printErrorJSON(errors2.Errorf("invalid output type: %s", output))
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}
