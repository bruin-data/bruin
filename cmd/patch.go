package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

const (
	fillStatusUpdated = "updated"
	fillStatusSkipped = "skipped"
	fillStatusFailed  = "failed"
)

func updateAssetDependencies(ctx context.Context, asset *pipeline.Asset, p *pipeline.Pipeline, otherVariants ...*pipeline.Pipeline) error {
	missingDeps, err := p.MissingSQLDependenciesForAsset(ctx, asset, jinja.RenderSQLForDependencies, true)
	if err != nil {
		return fmt.Errorf("failed to get missing dependencies for asset '%s': %w", asset.Name, err)
	}

	if len(missingDeps) == 0 {
		return nil
	}

	// The declaration will apply to every variant. A name template can follow
	// one source file across variants, but cannot choose between different files.
	sourcePaths := func(pl *pipeline.Pipeline, names []string) []string {
		paths := make([]string, 0, len(names))
		for _, name := range names {
			paths = append(paths, pl.GetAssetByName(name).DefinitionFile.Path)
		}
		slices.Sort(paths)
		return paths
	}
	for _, variant := range otherVariants {
		other, err := dependencyAssetForFile(ctx, variant, asset.DefinitionFile.Path)
		if err != nil {
			return err
		}
		deps, err := variant.MissingSQLDependenciesForAsset(ctx, other, jinja.RenderSQLForDependencies, true)
		if err != nil {
			return fmt.Errorf("checking dependencies in variant %q: %w", variant.SelectedVariant, err)
		}
		if !slices.Equal(sourcePaths(p, missingDeps), sourcePaths(variant, deps)) {
			return fmt.Errorf("asset %q reads different upstreams in variants %q and %q; keep SQL inference or declare dependencies using a template", asset.Name, p.SelectedVariant, variant.SelectedVariant)
		}
	}

	// Write only the new declarations to the source definition. The graph
	// asset may already contain rendered names and other inherited fields.
	definition, err := readDependencyDefinition(asset, p)
	if err != nil {
		return err
	}
	for _, dep := range missingDeps {
		if p.SelectedVariant != "" {
			upstream, err := readDependencyDefinition(p.GetAssetByName(dep), p)
			if err != nil {
				return err
			}
			upstream, err = DefaultPipelineBuilder.SetNameFromPath(ctx, upstream, p)
			if err != nil {
				return err
			}
			dep = upstream.Name
		}
		definition.Upstreams = append(definition.Upstreams, pipeline.Upstream{Value: dep, Type: "asset", Mode: pipeline.UpstreamModeFull})
	}

	err = definition.Persist(afero.NewOsFs())
	if err != nil {
		return fmt.Errorf("failed to persist asset '%s': %w", asset.Name, err)
	}

	return nil
}

func dependencyAssetForFile(ctx context.Context, p *pipeline.Pipeline, path string) (*pipeline.Asset, error) {
	if asset := p.GetAssetByPath(path); asset != nil {
		return asset, nil
	}
	// Standalone assets outside the assets directory have no graph entry.
	asset, err := DefaultPipelineBuilder.CreateAssetFromFile(path, p)
	if err != nil {
		return nil, err
	}
	if asset == nil {
		return nil, fmt.Errorf("no asset definition in %q", path)
	}
	asset, err = DefaultPipelineBuilder.MutateAsset(ctx, asset, p)
	if err == nil && p.SelectedVariant != "" {
		render := jinja.VariantRendererFactory(p.Variables.Value(), p.SelectedVariant)
		err = pipeline.RenderAssetTemplatedFields(asset, render)
	}
	return asset, err
}

func readDependencyDefinition(asset *pipeline.Asset, p *pipeline.Pipeline) (*pipeline.Asset, error) {
	file := asset.DefinitionFile.Path
	definition, err := DefaultPipelineBuilder.CreateAssetFromFile(file, p)
	if err != nil {
		return nil, err
	}
	if definition == nil {
		return nil, fmt.Errorf("could not find an asset definition in %q", file)
	}
	return definition, nil
}

// buildOverrideManager builds a connection manager scoped to the given environment.
// It's invoked once per `bruin patch fill-columns-from-db --connection ...` invocation
// (before any per-asset loop) so that we don't re-initialise every configured connection
// for each asset in a pipeline.
func buildOverrideManager(ctx context.Context, cfg *config.Config, environment string) (config.ConnectionGetter, error) {
	if environment != "" {
		if err := cfg.SelectEnvironment(environment); err != nil {
			return nil, errors.Wrapf(err, "failed to use the environment '%s'", environment)
		}
	}
	ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, cfg.Path())
	ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, cfg.SelectedEnvironmentName)
	m, errs := connectionManagerFromConfig(ctx, cfg, makeLogger(false))
	if len(errs) > 0 {
		return nil, errors.Wrap(errs[0], "failed to create connection manager")
	}
	return m, nil
}

// Returns: status ("updated", "skipped", "failed").
func fillColumnsFromDB(ctx context.Context, pp *ppInfo, fs afero.Fs, environment, connectionOverride string, manager config.ConnectionGetter) (string, error) {
	if pp != nil && pp.Config != nil {
		ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, pp.Config.Path())
		ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, pp.Config.SelectedEnvironmentName)
	}

	var conn interface{}
	var err error

	if manager != nil {
		connName := connectionOverride
		if connName == "" {
			connName, err = pp.Pipeline.GetConnectionNameForAsset(pp.Asset)
			if err != nil {
				return fillStatusFailed, err
			}
		}

		conn = manager.GetConnection(connName)
		if conn == nil {
			return fillStatusFailed, fmt.Errorf(
				"failed to get connection for asset '%s': %w",
				pp.Asset.Name,
				config.NewConnectionNotFoundError(ctx, "", connName),
			)
		}
	} else {
		_, conn, err = getConnectionFromPipelineInfoWithContext(ctx, pp, environment)
		if err != nil {
			return fillStatusFailed, fmt.Errorf("failed to get connection for asset '%s': %w", pp.Asset.Name, err)
		}
	}

	querier, ok := conn.(schemaQuerier)
	if !ok {
		return fillStatusFailed, fmt.Errorf("connection for asset '%s' does not support schema introspection", pp.Asset.Name)
	}
	tableName := pp.Asset.Name

	// For PostgreSQL, quote the table name to handle case-sensitive names
	if _, ok := conn.(*postgres.Client); ok {
		tableName = postgres.QuoteIdentifier(tableName)
	}

	queryStr := buildSchemaProbeQuery(conn, tableName)
	q := &query.Query{Query: queryStr}
	result, err := querier.SelectWithSchema(query.WithQueryType(ctx, query.QueryTypePatch), q)
	if err != nil {
		return fillStatusFailed, fmt.Errorf("failed to query columns for asset '%s': %w", pp.Asset.Name, err)
	}
	if len(result.Columns) == 0 {
		return fillStatusFailed, fmt.Errorf("no columns found for asset '%s' (table may not exist)", pp.Asset.Name)
	}

	// Skip special column names
	skipColumns := map[string]bool{
		"_is_current":  true,
		"_valid_until": true,
		"_valid_from":  true,
	}

	existingColumns := make(map[string]pipeline.Column)
	for _, col := range pp.Asset.Columns {
		existingColumns[strings.ToLower(col.Name)] = col
	}

	if len(existingColumns) == 0 {
		columns := make([]pipeline.Column, 0, len(result.Columns))
		for i, colName := range result.Columns {
			if skipColumns[colName] {
				continue
			}
			columns = append(columns, pipeline.Column{
				Name:      colName,
				Type:      result.ColumnTypes[i],
				Checks:    []pipeline.ColumnCheck{},
				Upstreams: []*pipeline.UpstreamColumn{},
			})
		}
		pp.Asset.Columns = columns
		err = pp.Asset.Persist(fs, pp.Pipeline)
		if err != nil {
			return fillStatusFailed, fmt.Errorf("failed to persist asset '%s': %w", pp.Asset.Name, err)
		}
		return fillStatusUpdated, nil
	}

	hasChanges := false
	for i, colName := range result.Columns {
		if skipColumns[colName] {
			continue
		}
		lowerColName := strings.ToLower(colName)
		if existingCol, exists := existingColumns[lowerColName]; exists {
			if existingCol.Type != result.ColumnTypes[i] {
				for j := range pp.Asset.Columns {
					if strings.ToLower(pp.Asset.Columns[j].Name) == lowerColName {
						pp.Asset.Columns[j].Type = result.ColumnTypes[i]
						hasChanges = true
						break
					}
				}
			}
		} else {
			// Add new column
			pp.Asset.Columns = append(pp.Asset.Columns, pipeline.Column{
				Name:      colName,
				Type:      result.ColumnTypes[i],
				Checks:    []pipeline.ColumnCheck{},
				Upstreams: []*pipeline.UpstreamColumn{},
			})
			hasChanges = true
		}
	}

	if !hasChanges {
		return fillStatusSkipped, nil
	}

	err = pp.Asset.Persist(fs, pp.Pipeline)
	if err != nil {
		return fillStatusFailed, fmt.Errorf("failed to persist asset '%s': %w", pp.Asset.Name, err)
	}
	return fillStatusUpdated, nil
}

func buildSchemaProbeQuery(conn interface{}, tableName string) string {
	switch conn.(type) {
	case *mssql.DB:
		return "SELECT TOP 0 * FROM " + tableName
	case *fabric.DB:
		return "SELECT TOP 0 * FROM " + fabric.QuoteIdentifier(tableName)
	case *oracle.Client:
		return "SELECT * FROM " + tableName + " WHERE 1=0"
	default:
		return fmt.Sprintf("SELECT * FROM %s WHERE 1=0 LIMIT 0", tableName)
	}
}

func Patch() *cli.Command {
	return &cli.Command{
		Name:      "patch",
		ArgsUsage: "[path to the asset or pipeline]",
		Commands: []*cli.Command{
			{
				Name:      "fill-asset-dependencies",
				Usage:     "Fills missing asset dependencies based on the query. Accepts a path to an asset file or a pipeline directory.",
				ArgsUsage: "[path to the asset or pipeline]",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output",
						Aliases: []string{"o"},
						Usage:   "Output format. Possible values: plain, json",
						Value:   "plain",
					},
					&cli.StringFlag{
						Name:  "variant",
						Usage: "variant name to materialize for variant pipelines",
					},
				},
				Action: func(ctx context.Context, c *cli.Command) error {
					inputPath := c.Args().First()
					if inputPath == "" {
						fmt.Println("Please provide a path to an asset or a pipeline.")
						return nil
					}

					output := c.String("output")
					variantName := c.String("variant")
					variantOpts := []pipeline.CreatePipelineOption{pipeline.WithoutSQLDependencyInference()}
					if variantName != "" {
						variantOpts = append(variantOpts, pipeline.WithVariant(variantName))
					}

					singleAsset := isPathReferencingAsset(inputPath)
					pipelinePath := inputPath
					if singleAsset {
						var err error
						pipelinePath, err = path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles)
						if err != nil {
							printErrorForOutput(output, err)
							return cli.Exit("", 1)
						}
					}
					foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, append(variantOpts, pipeline.WithMutate())...)
					if err != nil {
						printErrorForOutput(output, err)
						return cli.Exit("", 1)
					}
					var otherVariants []*pipeline.Pipeline
					for _, name := range foundPipeline.Variants.Names() {
						if name == foundPipeline.SelectedVariant {
							continue
						}
						pl, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithVariant(name), pipeline.WithMutate(), pipeline.WithoutSQLDependencyInference())
						if err != nil {
							printErrorForOutput(output, err)
							return cli.Exit("", 1)
						}
						otherVariants = append(otherVariants, pl)
					}

					if singleAsset {
						asset, err := dependencyAssetForFile(ctx, foundPipeline, inputPath)
						if err != nil {
							printErrorForOutput(output, err)
							return cli.Exit("", 1)
						}

						err = updateAssetDependencies(ctx, asset, foundPipeline, otherVariants...)
						if err != nil {
							printErrorForOutput(output, fmt.Errorf("failed to update asset dependencies: %w", err))
							return cli.Exit("", 1)
						}

						if output == "json" {
							fmt.Println(`{"status": "success", "message": "Asset dependencies updated successfully"}`)
							return nil
						}

						successPrinter.Printf("Asset dependencies updated successfully for asset '%s'\n", asset.Name)
						return nil
					} else {
						failedAssets := make(map[string]error)
						processedAssets := 0
						successfulAssets := 0
						for _, asset := range foundPipeline.Assets {
							processedAssets++
							err := updateAssetDependencies(ctx, asset, foundPipeline, otherVariants...)
							if err != nil {
								failedAssets[asset.Name] = err
							} else {
								successfulAssets++
							}
						}

						if len(failedAssets) == 0 {
							if output == "json" {
								fmt.Println(`{"status": "success", "message": "Asset dependencies updated successfully"}`)
								return nil
							} else {
								successPrinter.Printf("Successfully updated dependencies for %d assets in pipeline '%s'.\n", successfulAssets, foundPipeline.Name)
								return nil
							}
						}

						if successfulAssets == 0 {
							printErrorForOutput(output, fmt.Errorf("encountered errors while processing pipeline '%s' with %d assets", foundPipeline.Name, len(failedAssets)))
							return cli.Exit("", 1)
						}

						if output == "json" {
							resp := map[string]interface{}{
								"status":            "failed",
								"message":           fmt.Sprintf("Asset dependencies updated successfully for %d assets in pipeline '%s'", successfulAssets, foundPipeline.Name),
								"successful_assets": successfulAssets,
								"failed_assets":     len(failedAssets),
								"processed_assets":  processedAssets,
							}
							jsonResp, err := json.Marshal(resp)
							if err != nil {
								printErrorForOutput(output, fmt.Errorf("failed to marshal json: %w", err))
								return cli.Exit("", 1)
							}
							fmt.Println(string(jsonResp))
							return nil
						}
						errorPrinter.Println("Summary:")
						errorPrinter.Printf("Processed %d assets in pipeline '%s'\n", processedAssets, foundPipeline.Name)
						errorPrinter.Printf("Successfully updated dependencies for %d assets\n", successfulAssets)
						errorPrinter.Printf("Failed to update dependencies for %d assets\n", len(failedAssets))
						for assetName, err := range failedAssets {
							errorPrinter.Printf("- '%s': %s\n", assetName, err)
						}

						return nil
					}
				},
			},
			{
				Name:      "fill-columns-from-db",
				Usage:     "Fills the asset's columns from the database schema. Accepts a path to an asset file or a pipeline directory.",
				ArgsUsage: "[path to the asset or pipeline]",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output",
						Aliases: []string{"o"},
						Usage:   "Output format. Possible values: plain, json",
						Value:   "plain",
					},
					&cli.StringFlag{
						Name:    "environment",
						Aliases: []string{"env"},
						Usage:   "Target environment name as defined in .bruin.yml.",
					},
					&cli.StringFlag{
						Name:    "connection",
						Aliases: []string{"c"},
						Usage:   "Override the connection used to read the schema (defaults to the asset's destination connection).",
					},
				},
				Action: func(ctx context.Context, c *cli.Command) error {
					inputPath := c.Args().First()
					if inputPath == "" {
						return errors.New("please provide a path to an asset or a pipeline")
					}

					output := c.String("output")
					environment := c.String("environment")
					connectionOverride := c.String("connection")
					fs := afero.NewOsFs()
					// ctx is already available from function signature

					if isPathReferencingAsset(inputPath) { //nolint:nestif
						// Single asset
						pp, err := GetPipelineAndAsset(ctx, inputPath, fs, "")
						if err != nil {
							printErrorForOutput(output, err)
							return cli.Exit("", 1)
						}
						var overrideManager config.ConnectionGetter
						if connectionOverride != "" {
							overrideManager, err = buildOverrideManager(ctx, pp.Config, environment)
							if err != nil {
								printErrorForOutput(output, err)
								return cli.Exit("", 1)
							}
						}
						status, err := fillColumnsFromDB(ctx, pp, fs, environment, connectionOverride, overrideManager)
						if err != nil {
							printErrorForOutput(output, fmt.Errorf("failed to fill columns from DB for asset '%s': %w", pp.Asset.Name, err))
							return cli.Exit("", 1)
						}
						switch status {
						case fillStatusUpdated:
							printSuccessForOutput(output, fmt.Sprintf("Columns filled from DB for asset '%s'", pp.Asset.Name))
							return nil
						case fillStatusSkipped:
							printWarningForOutput(output, fmt.Sprintf("No changes needed for asset '%s'", pp.Asset.Name))
							return nil
						case fillStatusFailed:
							printErrorForOutput(output, fmt.Errorf("failed to fill columns from DB for asset '%s'", pp.Asset.Name))
							return cli.Exit("", 1)
						}
						return nil
					} else {
						// Pipeline path passed : fill for all assets
						pipelinePath := inputPath
						foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithMutate())
						if err != nil {
							printErrorForOutput(output, fmt.Errorf("failed to build pipeline at '%s': %w", pipelinePath, err))
							return cli.Exit("", 1)
						}
						repoRoot, err := git.FindRepoFromPath(pipelinePath)
						if err != nil {
							printErrorForOutput(output, fmt.Errorf("failed to find the git repository root: %w", err))
							return cli.Exit("", 1)
						}
						cm, err := config.LoadOrCreate(fs, filepath.Join(repoRoot.Path, ".bruin.yml"))
						if err != nil {
							printErrorForOutput(output, fmt.Errorf("failed to load the config file: %w", err))
							return cli.Exit("", 1)
						}
						var overrideManager config.ConnectionGetter
						if connectionOverride != "" {
							overrideManager, err = buildOverrideManager(ctx, cm, environment)
							if err != nil {
								printErrorForOutput(output, err)
								return cli.Exit("", 1)
							}
						}
						updatedAssets := []string{}
						skippedAssets := []string{}
						failedAssets := []string{}
						failedAssetErrors := map[string]error{}
						processedAssets := 0

						for _, asset := range foundPipeline.Assets {
							pp := &ppInfo{Pipeline: foundPipeline, Asset: asset, Config: cm}
							status, err := fillColumnsFromDB(ctx, pp, fs, environment, connectionOverride, overrideManager)
							processedAssets++
							assetName := asset.Name
							switch status {
							case fillStatusUpdated:
								updatedAssets = append(updatedAssets, assetName)
							case fillStatusSkipped:
								skippedAssets = append(skippedAssets, assetName)
							case fillStatusFailed:
								failedAssets = append(failedAssets, assetName)
								failedAssetErrors[assetName] = err
							}
						}

						status := "success"
						switch {
						case len(failedAssets) > 0 && len(updatedAssets) == 0:
							status = "failed"
						case len(failedAssets) > 0:
							status = "partial"
						case len(updatedAssets) == 0:
							status = "skipped"
						}

						summaryMsg := fmt.Sprintf(
							"Processed %d assets: %d updated, %d required no changes, %d failed.",
							processedAssets, len(updatedAssets), len(skippedAssets), len(failedAssets),
						)

						if output == "json" {
							resp := map[string]interface{}{
								"status":              status,
								"updated_assets":      len(updatedAssets),
								"skipped_assets":      len(skippedAssets),
								"failed_assets":       len(failedAssets),
								"processed_assets":    processedAssets,
								"updated_asset_names": updatedAssets,
								"skipped_asset_names": skippedAssets,
								"failed_asset_names":  failedAssets,
								"message":             summaryMsg,
							}
							jsonResp, _ := json.Marshal(resp)
							fmt.Println(string(jsonResp))
							if status == "failed" {
								return cli.Exit("", 1)
							}
							return nil
						}

						// Plain output
						switch status {
						case "failed":
							errorPrinter.Printf("%s\n", summaryMsg)
							return cli.Exit("", 1)
						case "skipped":
							warningPrinter.Printf("%s\n", summaryMsg)
							return nil
						case "success", "partial":
							successPrinter.Printf("%s\n", summaryMsg)
							return nil
						}
						return nil
					}
				},
			},
		},
	}
}
