package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	datatransfer "cloud.google.com/go/bigquery/datatransfer/apiv1"
	"cloud.google.com/go/bigquery/datatransfer/apiv1/datatransferpb"
	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/ingestruri"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/mongo"
	mongoatlas "github.com/bruin-data/bruin/pkg/mongo_atlas"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/tableau"
	"github.com/bruin-data/bruin/pkg/telemetry"
	"github.com/charmbracelet/bubbles/list"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	errors2 "github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
	"google.golang.org/api/iterator"
)

func Import(isDebug *bool) *cli.Command {
	return &cli.Command{
		Name: "import",
		Commands: []*cli.Command{
			ImportDatabase(isDebug),
			ImportScheduledQueries(),
			ImportSnowflakeTasks(),
			ImportODI(),
			ImportSSIS(),
			ImportTableauDashboards(),
			ImportQuickSightAssets(),
		},
	}
}

func ImportDatabase(isDebug *bool) *cli.Command {
	return &cli.Command{
		Name:      "database",
		Usage:     "Import database tables as Bruin assets",
		ArgsUsage: "[pipeline path]",
		Before:    telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "connection",
				Aliases: []string{"c"},
				Usage:   "the name of the connection to use (if omitted, launches interactive TUI)",
			},
			&cli.StringFlag{
				Name:    "schema",
				Aliases: []string{"s"},
				Usage:   "filter by specific schema name",
			},
			&cli.StringSliceFlag{
				Name:  "schemas",
				Usage: "filter by multiple schema names, only supported for BigQuery (e.g., --schemas public --schemas analytics)",
			},
			&cli.BoolFlag{
				Name:    "no-columns",
				Aliases: []string{"n"},
				Usage:   "skip filling column metadata from database schema",
			},
			&cli.BoolFlag{
				Name:    "ingestr",
				Aliases: []string{"as-ingestr"},
				Usage:   "generate runnable ingestr assets that replicate the source instead of source placeholders",
			},
			&cli.StringFlag{
				Name:  "destination",
				Usage: "destination platform for --ingestr assets (e.g. duckdb, postgres, bigquery)",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			ctx = query.WithQueryType(ctx, query.QueryTypeImport)
			pipelinePath := c.Args().Get(0)
			if pipelinePath == "" {
				return cli.Exit("pipeline path is required", 1)
			}

			connectionName := c.String("connection")
			noColumns := c.Bool("no-columns")
			ingestrImport := c.Bool("ingestr")
			destination := c.String("destination")
			environment := c.String("environment")
			configFile := c.String("config-file")
			var err error

			if validationErr := validateIngestrImportFlags(ingestrImport, destination); validationErr != nil {
				return cli.Exit(validationErr.Error(), 1)
			}

			if connectionName == "" {
				err = runImportDatabaseTUI(ctx, pipelinePath, environment, configFile, !noColumns, ingestrImport, destination)
			} else {
				schema := c.String("schema")
				schemas := c.StringSlice("schemas")
				if schema != "" && len(schemas) > 0 {
					return cli.Exit("cannot use both --schema and --schemas flags together", 1)
				}

				log := makeLogger(*isDebug)
				err = runImport(ctx, log, pipelinePath, connectionName, schema, schemas, !noColumns, environment, configFile, ingestrImport, destination)
			}

			if err != nil {
				errorPrinter.Printf("Failed to import database: %s\n", err)
				return cli.Exit("", 1)
			}
			return nil
		},
	}
}

// validateIngestrImportFlags validates the --ingestr / --destination flag
// combination. The destination is required (and must be a known ingestr
// destination platform) so the generated ingestr assets are runnable, and it
// is rejected without --ingestr so a forgotten --ingestr does not
// silently fall back to plain source placeholders.
func validateIngestrImportFlags(ingestrImport bool, destination string) error {
	if !ingestrImport {
		if destination != "" {
			return errors.New("--destination has no effect without --ingestr")
		}
		return nil
	}

	if destination == "" {
		return errors.New("--destination is required when using --ingestr")
	}

	if _, ok := pipeline.IngestrTypeConnectionMapping[destination]; !ok {
		valid := make([]string, 0, len(pipeline.IngestrTypeConnectionMapping))
		for name := range pipeline.IngestrTypeConnectionMapping {
			valid = append(valid, name)
		}
		sort.Strings(valid)
		return fmt.Errorf("invalid --destination %q; valid destinations are: %s", destination, strings.Join(valid, ", "))
	}

	return nil
}

func ImportScheduledQueries() *cli.Command {
	return &cli.Command{
		Name:  "bq-scheduled-queries",
		Usage: "Import BigQuery scheduled queries as Bruin assets",
		Description: `Import BigQuery scheduled queries from the Data Transfer Service as individual Bruin assets.

This command connects to BigQuery Data Transfer Service, lists all scheduled queries,
and presents them in an interactive terminal UI where you can:
- Navigate with arrow keys or j/k
- Select/deselect queries with space bar
- Toggle preview mode with 'p' to see query details in a dual-pane view
- Press Enter to import selected queries
- Press 'q' to quit without importing

Selected queries will be imported as .sql files in the current pipeline's assets folder.
Each imported asset will contain the original SQL query and appropriate metadata.

Example:
  bruin import scheduledqueries ./my-pipeline --connection my-bq-conn --env prod`,
		ArgsUsage: "[pipeline path]",
		Before:    telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the BigQuery connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.StringFlag{
				Name:    "project-id",
				Aliases: []string{"p"},
				Usage:   "BigQuery project ID (uses connection config if not specified)",
			},
			&cli.StringFlag{
				Name:    "location",
				Aliases: []string{"l"},
				Usage:   "BigQuery location/region (uses connection config if not specified)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			ctx = query.WithQueryType(ctx, query.QueryTypeImport)
			pipelinePath := c.Args().Get(0)
			if pipelinePath == "" {
				return cli.Exit("pipeline path is required", 1)
			}

			connectionName := c.String("connection")
			environment := c.String("environment")
			configFile := c.String("config-file")
			projectID := c.String("project-id")
			location := c.String("location")

			if err := runScheduledQueriesImport(ctx, pipelinePath, connectionName, environment, configFile, projectID, location); err != nil {
				errorPrinter.Printf("Failed to import scheduled queries: %s\n", err)
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}

func ImportSnowflakeTasks() *cli.Command {
	return &cli.Command{
		Name:  "snowflake-tasks",
		Usage: "Import Snowflake tasks as Bruin assets",
		Description: `Import Snowflake tasks as individual Bruin SQL assets.

This command connects to Snowflake, lists the tasks in the configured or specified database,
and writes each task definition as a .sql asset. After importing, it updates the imported
assets' dependencies using the same logic as "bruin patch fill-asset-dependencies".`,
		ArgsUsage: "[pipeline path]",
		Before:    telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the Snowflake connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.StringFlag{
				Name:  "database",
				Usage: "Snowflake database to scan (uses the connection's current database if omitted)",
			},
			&cli.StringFlag{
				Name:    "schema",
				Aliases: []string{"s"},
				Usage:   "filter by a specific Snowflake schema",
			},
			&cli.StringFlag{
				Name:  "task",
				Usage: "Snowflake task name pattern to import (uses Snowflake LIKE syntax)",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			ctx = query.WithQueryType(ctx, query.QueryTypeImport)
			pipelinePath := c.Args().Get(0)
			if pipelinePath == "" {
				return cli.Exit("pipeline path is required", 1)
			}

			connectionName := c.String("connection")
			environment := c.String("environment")
			configFile := c.String("config-file")
			database := c.String("database")
			schema := c.String("schema")
			taskPattern := c.String("task")

			if err := runSnowflakeTasksImport(ctx, pipelinePath, connectionName, environment, configFile, database, schema, taskPattern); err != nil {
				errorPrinter.Printf("Failed to import Snowflake tasks: %s\n", err)
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}

type importWarning struct {
	tableName string
	message   string
}

func runImport(ctx context.Context, log logger.Logger, pipelinePath, connectionName, schema string, schemas []string, fillColumns bool, environment, configFile string, ingestrImport bool, destination string) error {
	fs := afero.NewOsFs()

	log.Debugf("starting database import: connection=%s, schema=%q, schemas=%v, fillColumns=%v, environment=%q, ingestr=%v, destination=%q",
		connectionName, schema, schemas, fillColumns, environment, ingestrImport, destination)

	conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, configFile)
	if err != nil {
		return errors2.Wrap(err, "failed to get database connection")
	}

	log.Debugf("resolved connection type: %T", conn)

	if ingestrImport && !supportsIngestrSource(conn) {
		return fmt.Errorf("connection '%s' cannot be used as an ingestr source", connectionName)
	}

	var summary *ansisql.DBDatabase

	schemaList := schemas
	if schema != "" {
		schemaList = []string{schema}
	}

	pipelinePath = resolvePipelinePath(pipelinePath)

	log.Debugf("resolved pipeline path: %s", pipelinePath)

	pipelineFound, err := GetPipelinefromPath(ctx, pipelinePath)
	if err != nil {
		return errors2.Wrap(err, "failed to get pipeline from path")
	}

	log.Debugf("found pipeline with %d existing assets", len(pipelineFound.Assets))

	existingAssets := make(map[string]*pipeline.Asset, len(pipelineFound.Assets))
	for _, asset := range pipelineFound.Assets {
		existingAssets[strings.ToLower(asset.Name)] = asset
	}

	if len(schemaList) > 0 {
		log.Debugf("attempting GetDatabaseSummaryForSchemas with schemas: %v", schemaList)
		if schemaSummarizer, ok := conn.(interface {
			GetDatabaseSummaryForSchemas(ctx context.Context, schemas []string) (*ansisql.DBDatabase, error)
		}); ok {
			log.Debugf("connection supports GetDatabaseSummaryForSchemas, calling it")
			summary, err = schemaSummarizer.GetDatabaseSummaryForSchemas(ctx, schemaList)
			if err != nil {
				return errors2.Wrap(err, "failed to retrieve database summary for specified schemas")
			}
		} else {
			log.Debugf("connection does not support GetDatabaseSummaryForSchemas, will fall back to GetDatabaseSummary")
		}
	}

	if summary == nil {
		log.Debugf("attempting GetDatabaseSummary on connection type %T", conn)
		summarizer, ok := conn.(interface {
			GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error)
		})
		if !ok {
			log.Debugf("connection type %T does not implement GetDatabaseSummary", conn)
			return fmt.Errorf("connection type '%s' does not support database summary", connectionName)
		}

		log.Debugf("calling GetDatabaseSummary")
		summary, err = summarizer.GetDatabaseSummary(ctx)
		if err != nil {
			log.Debugf("GetDatabaseSummary failed: %v", err)
			return errors2.Wrap(err, "failed to retrieve database summary")
		}
		log.Debugf("GetDatabaseSummary returned successfully")
	}

	log.Debugf("database summary retrieved: name=%s, schemas=%d", summary.Name, len(summary.Schemas))

	assetsPath := filepath.Join(pipelinePath, "assets")
	assetType := determineAssetTypeFromConnection(connectionName, conn)
	log.Debugf("determined asset type: %s", assetType)

	totalTables := 0
	mergedTableCount := 0
	var warnings []importWarning

	for _, schemaObj := range summary.Schemas {
		if schema != "" && !strings.EqualFold(schemaObj.Name, schema) {
			continue
		}
		for _, table := range schemaObj.Tables {
			fullName := fmt.Sprintf("%s.%s", schemaObj.Name, table.Name)
			var createdAsset *pipeline.Asset
			var warning string
			if ingestrImport {
				createdAsset = createIngestrAsset(assetsPath, schemaObj.Name, table.Name, connectionName, destination, table)
			} else {
				createdAsset, warning = createAsset(ctx, assetsPath, schemaObj.Name, table.Name, assetType, conn, fillColumns, table)
			}
			if warning != "" {
				warnings = append(warnings, importWarning{tableName: fullName, message: warning})
			}

			if createdAsset == nil {
				continue
			}

			assetName := fmt.Sprintf("%s.%s", strings.ToLower(schemaObj.Name), strings.ToLower(table.Name))
			switch {
			case existingAssets[assetName] == nil:
				schemaFolder := filepath.Join(assetsPath, strings.ToLower(schemaObj.Name))
				if err := fs.MkdirAll(schemaFolder, 0o755); err != nil {
					return errors2.Wrapf(err, "failed to create schema directory %s", schemaFolder)
				}

				err = createdAsset.Persist(fs, pipelineFound)
				if err != nil {
					return err
				}
				existingAssets[assetName] = createdAsset
				totalTables++
			case ingestrImport:
				existingAsset := existingAssets[assetName]
				mergeImportMetadata(existingAsset, createdAsset)
				if err = existingAsset.Persist(fs, pipelineFound); err != nil {
					return err
				}
				mergedTableCount++
			default:
				existingAsset := existingAssets[assetName]

				// Merge new columns — only add columns that don't already exist
				existingColumns := make(map[string]pipeline.Column, len(existingAsset.Columns))
				for _, column := range existingAsset.Columns {
					existingColumns[column.Name] = column
				}
				for _, c := range createdAsset.Columns {
					if _, ok := existingColumns[c.Name]; !ok {
						existingAsset.Columns = append(existingAsset.Columns, c)
					}
				}
				// Refresh metadata and owner so they stay current on re-import
				mergeImportMetadata(existingAsset, createdAsset)

				err = existingAsset.Persist(fs, pipelineFound)
				mergedTableCount++
				if err != nil {
					return err
				}
			}
		}
	}

	filterDesc := ""
	if schema != "" {
		filterDesc = fmt.Sprintf(" (schema: %s)", schema)
	} else if len(schemas) > 0 {
		filterDesc = fmt.Sprintf(" (schemas: %s)", strings.Join(schemas, ", "))
	}

	fmt.Printf("Imported %d tables and Merged %d from data warehouse '%s'%s into pipeline '%s'\n",
		totalTables, mergedTableCount, summary.Name, filterDesc, pipelinePath)

	if len(warnings) > 0 {
		fmt.Printf("\nWarnings encountered during import (%d tables affected):\n", len(warnings))
		for _, w := range warnings {
			warningPrinter.Printf("  - %s: %s\n", w.tableName, w.message)
		}
		fmt.Println()
	}

	return nil
}

func resolvePipelinePath(pipelinePath string) string {
	pathParts := strings.Split(pipelinePath, "/")
	last := pathParts[len(pathParts)-1]
	if last != "pipeline.yml" && last != "pipeline.yaml" {
		return pipelinePath
	}

	if len(pathParts) == 1 {
		return "."
	}

	return strings.Join(pathParts[:len(pathParts)-1], "/")
}

func fillAssetColumnsFromDB(ctx context.Context, asset *pipeline.Asset, conn interface{}, schemaName, tableName string) error {
	// MongoDB collections are schemaless, so there is no column metadata to import.
	// Skip silently rather than falling through to SelectWithSchema, which would
	// receive a SQL string it cannot parse and surface a confusing warning.
	switch conn.(type) {
	case *mongo.DB, *mongoatlas.DB:
		return nil
	}

	// Prefer database-native column metadata when available. PostgreSQL supports
	// this through information_schema, which avoids relying on SELECT field
	// descriptions that are not always returned by the driver.
	if columnFetcher, ok := conn.(interface {
		GetColumnsForTable(ctx context.Context, schemaName, tableName string) ([]*ansisql.DBColumn, error)
	}); ok {
		dbColumns, err := columnFetcher.GetColumnsForTable(ctx, schemaName, tableName)
		if err != nil {
			return errors2.Wrapf(err, "failed to query columns for table %s.%s", schemaName, tableName)
		}
		if len(dbColumns) == 0 {
			return fmt.Errorf("no columns found for table %s.%s", schemaName, tableName)
		}

		columnDescriptions := fetchColumnDescriptions(ctx, conn, schemaName, tableName)
		asset.Columns = buildPipelineColumns(dbColumns, columnDescriptions)
		return nil
	}

	// Check if connection supports schema introspection
	querier, ok := conn.(schemaQuerier)
	if !ok {
		return errors2.New("connection does not support schema introspection")
	}

	// Build fully qualified table name
	fullTableName := schemaName + "." + tableName

	// For PostgreSQL, quote the schema and table names to handle case-sensitive names
	if _, ok := conn.(*postgres.Client); ok {
		fullTableName = postgres.QuoteIdentifier(fullTableName)
	}

	// For MSSQL, quote the schema and table names to handle special characters
	if _, ok := conn.(*mssql.DB); ok {
		fullTableName = mssql.QuoteIdentifier(fullTableName)
	}

	// Query to get column information
	queryStr := fmt.Sprintf("SELECT * FROM %s WHERE 1=0 LIMIT 0", fullTableName)

	if _, ok := conn.(*mssql.DB); ok {
		queryStr = "SELECT TOP 0 * FROM " + fullTableName
	} else if _, ok := conn.(*oracle.Client); ok {
		queryStr = "SELECT * FROM " + fullTableName + " WHERE 1=0"
	}
	q := &query.Query{Query: queryStr}
	result, err := querier.SelectWithSchema(ctx, q)
	if err != nil {
		return errors2.Wrapf(err, "failed to query columns for table %s.%s", schemaName, tableName)
	}

	if len(result.Columns) == 0 {
		return fmt.Errorf("no columns found for table %s.%s", schemaName, tableName)
	}

	// Skip special column names (from patch.go)
	skipColumns := map[string]bool{
		"_IS_CURRENT":  true,
		"_VALID_UNTIL": true,
		"_VALID_FROM":  true,
	}

	// Try to fetch column descriptions from the database
	columnDescriptions := fetchColumnDescriptions(ctx, conn, schemaName, tableName)

	// Create column definitions
	columns := make([]pipeline.Column, 0, len(result.Columns))
	for i, colName := range result.Columns {
		if skipColumns[colName] {
			continue
		}
		columns = append(columns, pipeline.Column{
			Name:        colName,
			Type:        result.ColumnTypes[i],
			Description: columnDescriptions[colName],
			Checks:      []pipeline.ColumnCheck{},
			Upstreams:   []*pipeline.UpstreamColumn{},
		})
	}

	asset.Columns = columns
	return nil
}

func buildPipelineColumns(dbColumns []*ansisql.DBColumn, columnDescriptions map[string]string) []pipeline.Column {
	skipColumns := map[string]bool{
		"_IS_CURRENT":  true,
		"_VALID_UNTIL": true,
		"_VALID_FROM":  true,
	}

	columns := make([]pipeline.Column, 0, len(dbColumns))
	for _, col := range dbColumns {
		if skipColumns[col.Name] {
			continue
		}

		description := col.Description
		if description == "" {
			description = columnDescriptions[col.Name]
		}

		columns = append(columns, pipeline.Column{
			Name:        col.Name,
			Type:        col.Type,
			Description: description,
			Checks:      []pipeline.ColumnCheck{},
			Upstreams:   []*pipeline.UpstreamColumn{},
		})
	}

	return columns
}

// fetchColumnDescriptions fetches column descriptions from the database's information schema.
// Returns a map of column name to description. If descriptions can't be fetched, returns an empty map.
func fetchColumnDescriptions(ctx context.Context, conn interface{}, schemaName, tableName string) map[string]string {
	descriptions := make(map[string]string)

	// Check if connection supports Select
	selector, ok := conn.(interface {
		Select(ctx context.Context, q *query.Query) ([][]interface{}, error)
	})
	if !ok {
		return descriptions
	}

	queryObj, ok := columnDescriptionQuery(conn, schemaName, tableName)
	if !ok {
		// For other databases, we don't have a standard way to fetch column descriptions
		return descriptions
	}

	result, err := selector.Select(ctx, queryObj)
	if err != nil {
		// Silently ignore errors - column descriptions are optional
		return descriptions
	}

	for _, row := range result {
		if len(row) >= 2 && row[0] != nil && row[1] != nil {
			if colName, ok := row[0].(string); ok {
				if desc, ok := row[1].(string); ok {
					descriptions[colName] = desc
				}
			}
		}
	}

	return descriptions
}

func columnDescriptionQuery(conn interface{}, schemaName, tableName string) (*query.Query, bool) {
	// Build database-specific query for column descriptions
	switch conn.(type) {
	case *postgres.Client:
		// PostgreSQL: Query pg_description for column comments
		return &query.Query{
			Query: `
SELECT 
    a.attname as column_name,
    pg_catalog.col_description(a.attrelid, a.attnum) as column_description
FROM 
    pg_catalog.pg_attribute a
JOIN 
    pg_catalog.pg_class c ON a.attrelid = c.oid
JOIN 
    pg_catalog.pg_namespace n ON c.relnamespace = n.oid
WHERE 
    n.nspname = $1
    AND c.relname = $2
    AND a.attnum > 0
    AND NOT a.attisdropped
    AND pg_catalog.col_description(a.attrelid, a.attnum) IS NOT NULL
`,
			Args: []any{schemaName, tableName},
		}, true

	case *mssql.DB:
		// MSSQL: Query extended properties for column descriptions
		return &query.Query{
			Query: `
SELECT 
    c.name AS column_name,
    CAST(ep.value AS NVARCHAR(MAX)) AS column_description
FROM 
    sys.columns c
JOIN 
    sys.tables t ON c.object_id = t.object_id
JOIN 
    sys.schemas s ON t.schema_id = s.schema_id
LEFT JOIN 
    sys.extended_properties ep ON c.object_id = ep.major_id 
    AND c.column_id = ep.minor_id 
    AND ep.name = 'MS_Description'
WHERE 
    s.name = @p1
    AND t.name = @p2
    AND ep.value IS NOT NULL
`,
			Args: []any{schemaName, tableName},
		}, true

	default:
		return nil, false
	}
}

func createAsset(ctx context.Context, assetsPath, schemaName, tableName string, assetType pipeline.AssetType, conn interface{}, fillColumns bool, table *ansisql.DBTable) (*pipeline.Asset, string) {
	schemaFolder := filepath.Join(assetsPath, strings.ToLower(schemaName))

	// Check if this is a view with a view definition
	isView := table.Type == ansisql.DBTableTypeView && table.ViewDefinition != ""

	var fileName, filePath string
	var materializationType pipeline.MaterializationType
	var content string

	if isView {
		// For views, create a .sql file with the view definition
		fileName = strings.ToLower(tableName) + ".sql"
		filePath = filepath.Join(schemaFolder, fileName)
		content = table.ViewDefinition
		materializationType = pipeline.MaterializationTypeView
	} else {
		// For tables, create a .asset.yml file
		fileName = strings.ToLower(tableName) + ".asset.yml"
		filePath = filepath.Join(schemaFolder, fileName)
	}

	// Determine the asset type for views - convert source types to query types
	actualAssetType := assetType
	if isView {
		actualAssetType = convertSourceTypeToQueryType(assetType)
	}

	// Extract structured metadata from the table — metadata goes to the Metadata field
	// so it can be refreshed on re-import, while description holds only the DB comment.
	description, metadata, owner := buildImportMetadata(table)

	// Build asset name as <schema>.<table>
	assetName := fmt.Sprintf("%s.%s", strings.ToLower(schemaName), strings.ToLower(tableName))

	asset := &pipeline.Asset{
		Name: assetName,
		Type: actualAssetType,
		ExecutableFile: pipeline.ExecutableFile{
			Name:    fileName,
			Path:    filePath,
			Content: content,
		},
		Description: description,
		Metadata:    metadata,
		Owner:       owner,
	}

	// Set materialization for views
	if isView {
		asset.Materialization = pipeline.Materialization{
			Type: materializationType,
		}
	}

	if !fillColumns {
		return asset, ""
	}

	// Use pre-fetched columns from GetDatabaseSummary if available (e.g., BigQuery)
	if len(table.Columns) > 0 {
		columns := make([]pipeline.Column, 0, len(table.Columns))
		for _, col := range table.Columns {
			columns = append(columns, pipeline.Column{
				Name:        col.Name,
				Type:        col.Type,
				Description: col.Description,
				Checks:      []pipeline.ColumnCheck{},
				Upstreams:   []*pipeline.UpstreamColumn{},
			})
		}
		asset.Columns = columns
		return asset, ""
	}

	// Fall back to querying the database directly for databases that don't
	// populate columns in GetDatabaseSummary (e.g., Postgres, Snowflake)
	err := fillAssetColumnsFromDB(ctx, asset, conn, schemaName, tableName)
	if err != nil {
		return asset, fmt.Sprintf("Could not fill columns: %v", err)
	}

	return asset, ""
}

func supportsIngestrSource(conn any) bool {
	_, ok := conn.(ingestruri.Connection)
	return ok
}

// createIngestrAsset builds a runnable ingestr asset for a single database
// table. Running the generated asset replicates the table into the
// chosen destination. The asset name and file path follow the same lowercased
// convention as createAsset, but source_table preserves the original database
// identifiers because some sources use case-sensitive names.
func createIngestrAsset(assetsPath, schemaName, tableName, sourceConnection, destination string, table *ansisql.DBTable) *pipeline.Asset {
	schemaFolder := filepath.Join(assetsPath, strings.ToLower(schemaName))
	fileName := strings.ToLower(tableName) + ".asset.yml"
	description, metadata, owner := buildImportMetadata(table)

	return &pipeline.Asset{
		Name: fmt.Sprintf("%s.%s", strings.ToLower(schemaName), strings.ToLower(tableName)),
		Type: pipeline.AssetTypeIngestr,
		ExecutableFile: pipeline.ExecutableFile{
			Name: fileName,
			Path: filepath.Join(schemaFolder, fileName),
		},
		Description: description,
		Metadata:    metadata,
		Owner:       owner,
		Parameters: pipeline.ParameterMap{
			"source_connection": sourceConnection,
			"source_table":      fmt.Sprintf("%s.%s", schemaName, tableName),
			"destination":       destination,
		},
	}
}

// buildImportMetadata extracts structured metadata from a database table for import.
// Returns the DB description, a metadata map for the Metadata field, and the table owner.
// This keeps operational data (timestamps, sizes) in metadata where it can be refreshed
// on re-import, while the description holds only the actual database comment.
func buildImportMetadata(table *ansisql.DBTable) (string, map[string]string, string) {
	metadata := make(map[string]string)

	// Always record when this import was performed
	metadata["extracted_at"] = time.Now().UTC().Format(time.RFC3339)

	if table.CreatedAt != nil {
		metadata["created_at"] = table.CreatedAt.UTC().Format(time.RFC3339)
	}

	if table.LastModified != nil {
		metadata["last_modified"] = table.LastModified.UTC().Format(time.RFC3339)
	}

	if table.RowCount != nil {
		metadata["row_count"] = strconv.FormatInt(*table.RowCount, 10)
	}

	if table.SizeBytes != nil {
		metadata["size"] = formatBytes(*table.SizeBytes)
	}

	return table.Description, metadata, table.Owner
}

// importMetadataKeys are the keys written by buildImportMetadata.
// These are cleared before re-merging so that absent metrics don't linger.
var importMetadataKeys = []string{"extracted_at", "created_at", "last_modified", "row_count", "size"}

// mergeImportMetadata refreshes the import-generated metadata on an existing asset.
// It clears known import keys first (so absent metrics are removed), then copies
// all keys from src. Any user-added custom keys on dst are preserved.
func mergeImportMetadata(dst, src *pipeline.Asset) {
	if src.Metadata != nil {
		if dst.Metadata == nil {
			dst.Metadata = make(pipeline.EmptyStringMap)
		}
		for _, k := range importMetadataKeys {
			delete(dst.Metadata, k)
		}
		for k, v := range src.Metadata {
			dst.Metadata[k] = v
		}
	}

	if src.Owner != "" {
		dst.Owner = src.Owner
	}
}

// formatNumber formats a number with commas for readability.
func formatNumber(n int64) string {
	if n < 1000 {
		return strconv.FormatInt(n, 10)
	}

	s := strconv.FormatInt(n, 10)
	var result strings.Builder

	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			result.WriteRune(',')
		}
		result.WriteRune(c)
	}

	return result.String()
}

// formatBytes formats a byte count into a human-readable string.
func formatBytes(bytes int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
		TB = GB * 1024
	)

	switch {
	case bytes >= TB:
		return fmt.Sprintf("%.2f TB", float64(bytes)/TB)
	case bytes >= GB:
		return fmt.Sprintf("%.2f GB", float64(bytes)/GB)
	case bytes >= MB:
		return fmt.Sprintf("%.2f MB", float64(bytes)/MB)
	case bytes >= KB:
		return fmt.Sprintf("%.2f KB", float64(bytes)/KB)
	default:
		return fmt.Sprintf("%d bytes", bytes)
	}
}

// convertSourceTypeToQueryType converts a source asset type to its corresponding query type.
// This is needed because views need to be executable queries, not source definitions.
// nolint:exhaustive
func convertSourceTypeToQueryType(sourceType pipeline.AssetType) pipeline.AssetType {
	switch sourceType {
	case pipeline.AssetTypeBigquerySource:
		return pipeline.AssetTypeBigqueryQuery
	case pipeline.AssetTypeSnowflakeSource:
		return pipeline.AssetTypeSnowflakeQuery
	case pipeline.AssetTypePostgresSource:
		return pipeline.AssetTypePostgresQuery
	case pipeline.AssetTypeDorisSource:
		return pipeline.AssetTypeDorisQuery
	case pipeline.AssetTypeStarRocksSource:
		return pipeline.AssetTypeStarRocksQuery
	case pipeline.AssetTypeRedshiftSource:
		return pipeline.AssetTypeRedshiftQuery
	case pipeline.AssetTypeMsSQLSource:
		return pipeline.AssetTypeMsSQLQuery
	case pipeline.AssetTypeFabricSource:
		return pipeline.AssetTypeFabricQuery
	case pipeline.AssetTypeSynapseSource:
		return pipeline.AssetTypeSynapseQuery
	case pipeline.AssetTypeDatabricksSource:
		return pipeline.AssetTypeDatabricksQuery
	case pipeline.AssetTypeSparkSource:
		return pipeline.AssetTypeSparkQuery
	case pipeline.AssetTypeAthenaSource:
		return pipeline.AssetTypeAthenaQuery
	case pipeline.AssetTypeDuckDBSource:
		return pipeline.AssetTypeDuckDBQuery
	case pipeline.AssetTypeClickHouseSource:
		return pipeline.AssetTypeClickHouse
	case pipeline.AssetTypeOracleSource:
		return pipeline.AssetTypeOracleQuery
	case pipeline.AssetTypeDremioSource:
		return pipeline.AssetTypeDremioQuery
	default:
		// For types without a query equivalent, return the original
		return sourceType
	}
}

// maxInt returns the larger of two integers.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func determineAssetTypeFromConnection(connectionName string, conn interface{}) pipeline.AssetType {
	// First, try to determine from the actual connection type
	if _, ok := conn.(interface {
		GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error)
	}); ok {
		connType := fmt.Sprintf("%T", conn)
		if strings.Contains(connType, "snowflake") {
			return pipeline.AssetTypeSnowflakeSource
		}
		if strings.Contains(connType, "bigquery") {
			return pipeline.AssetTypeBigquerySource
		}
		if strings.Contains(connType, "postgres") {
			return pipeline.AssetTypePostgresSource
		}
		if strings.Contains(connType, "doris") {
			return pipeline.AssetTypeDorisSource
		}
		if strings.Contains(connType, "starrocks") {
			return pipeline.AssetTypeStarRocksSource
		}
		if strings.Contains(connType, "athena") {
			return pipeline.AssetTypeAthenaSource
		}
		if strings.Contains(connType, "databricks") {
			return pipeline.AssetTypeDatabricksSource
		}
		if strings.Contains(connType, "spark") {
			return pipeline.AssetTypeSparkSource
		}
		if strings.Contains(connType, "duckdb") {
			return pipeline.AssetTypeDuckDBSource
		}
		if strings.Contains(connType, "clickhouse") {
			return pipeline.AssetTypeClickHouseSource
		}
		if strings.Contains(connType, "oracle") {
			return pipeline.AssetTypeOracleSource
		}
		if strings.Contains(connType, "mssql") {
			return pipeline.AssetTypeMsSQLSource
		}
		if strings.Contains(connType, "fabric") {
			return pipeline.AssetTypeFabricSource
		}
		if strings.Contains(connType, "dremio") {
			return pipeline.AssetTypeDremioSource
		}
		if strings.Contains(connType, "synapse") {
			return pipeline.AssetTypeSynapseSource
		}
		if strings.Contains(connType, "mongo") {
			return pipeline.AssetTypeMongoSource
		}
	}

	// Fallback: try to detect the connection type from the connection name
	connectionLower := strings.ToLower(connectionName)

	if strings.Contains(connectionLower, "snowflake") || strings.Contains(connectionLower, "sf") {
		return pipeline.AssetTypeSnowflakeSource
	}
	if strings.Contains(connectionLower, "bigquery") || strings.Contains(connectionLower, "bq") {
		return pipeline.AssetTypeBigquerySource
	}
	if strings.Contains(connectionLower, "postgres") || strings.Contains(connectionLower, "pg") {
		return pipeline.AssetTypePostgresSource
	}
	if strings.Contains(connectionLower, "doris") {
		return pipeline.AssetTypeDorisSource
	}
	if strings.Contains(connectionLower, "starrocks") {
		return pipeline.AssetTypeStarRocksSource
	}
	if strings.Contains(connectionLower, "redshift") || strings.Contains(connectionLower, "rs") {
		return pipeline.AssetTypeRedshiftSource
	}
	if strings.Contains(connectionLower, "athena") {
		return pipeline.AssetTypeAthenaSource
	}
	if strings.Contains(connectionLower, "databricks") {
		return pipeline.AssetTypeDatabricksSource
	}
	if strings.Contains(connectionLower, "spark") {
		return pipeline.AssetTypeSparkSource
	}
	if strings.Contains(connectionLower, "duckdb") {
		return pipeline.AssetTypeDuckDBSource
	}
	if strings.Contains(connectionLower, "clickhouse") {
		return pipeline.AssetTypeClickHouseSource
	}
	if strings.Contains(connectionLower, "synapse") {
		return pipeline.AssetTypeSynapseSource
	}
	if strings.Contains(connectionLower, "mssql") || strings.Contains(connectionLower, "sqlserver") {
		return pipeline.AssetTypeMsSQLSource
	}
	if strings.Contains(connectionLower, "fabric") {
		return pipeline.AssetTypeFabricSource
	}
	if strings.Contains(connectionLower, "dremio") {
		return pipeline.AssetTypeDremioSource
	}
	if strings.Contains(connectionLower, "oracle") {
		return pipeline.AssetTypeOracleSource
	}
	if strings.Contains(connectionLower, "mongo") {
		return pipeline.AssetTypeMongoSource
	}

	// Default to empty if we can't determine the type
	return pipeline.AssetTypeEmpty
}

func GetPipelinefromPath(ctx context.Context, inputPath string) (*pipeline.Pipeline, error) {
	pipelinePath, err := path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles)
	if err != nil {
		errorPrinter.Printf("Failed to find the pipeline this task belongs to: '%s'\n", inputPath)
		return nil, err
	}

	foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithMutate())
	if err != nil {
		errorPrinter.Println("failed to get the pipeline this asset belongs to, are you sure you have referred the right path?")
		errorPrinter.Println("\nHint: You need to run this command with a path to the asset file itself directly.")
		return nil, err
	}
	return foundPipeline, nil
}

// Scheduled query data structures.
type ScheduledQuery struct {
	Name        string
	DisplayName string
	Query       string
	Schedule    string
	Dataset     string
	Config      *datatransferpb.TransferConfig
}

// scheduledQueryItem implements list.Item interface.
type scheduledQueryItem struct {
	query    ScheduledQuery
	selected bool
}

func (i scheduledQueryItem) Title() string {
	if i.query.DisplayName != "" {
		return i.query.DisplayName
	}
	if i.query.Name != "" {
		return i.query.Name
	}
	return "Unnamed Query"
}

func (i scheduledQueryItem) Description() string {
	var parts []string
	if i.query.Schedule != "" {
		parts = append(parts, "Schedule: "+i.query.Schedule)
	}
	if i.query.Dataset != "" {
		parts = append(parts, "Dataset: "+i.query.Dataset)
	}
	if len(parts) == 0 {
		return "No additional details"
	}
	return strings.Join(parts, " | ")
}

func (i scheduledQueryItem) FilterValue() string {
	return i.Title()
}

// customDelegate implements list.ItemDelegate with selection indicators.
type customDelegate struct {
	list.DefaultDelegate
	selectedItems map[int]bool
}

func (d customDelegate) Render(w io.Writer, m list.Model, index int, listItem list.Item) {
	// Try to render as scheduledQueryItem
	if sqItem, ok := listItem.(scheduledQueryItem); ok {
		d.renderScheduledQueryItem(w, m, index, sqItem)
		return
	}

	// Try to render as tableauDashboardItem
	if tdItem, ok := listItem.(tableauDashboardItem); ok {
		d.renderTableauDashboardItem(w, m, index, tdItem)
		return
	}

	// Try to render as quickSightListItem
	if qsItem, ok := listItem.(quickSightListItem); ok {
		d.renderQuickSightListItem(w, m, index, qsItem)
		return
	}

	// Fallback to default rendering
	d.DefaultDelegate.Render(w, m, index, listItem)
}

func (d customDelegate) renderScheduledQueryItem(w io.Writer, m list.Model, index int, item scheduledQueryItem) {
	// Check if this item is selected
	isSelected := d.selectedItems[index]
	isCurrent := index == m.Index()

	// Create selection indicator with better styling
	checkbox := "[ ]"
	if isSelected {
		checkbox = "[x]"
	}

	// Create clean title and description
	title := item.Title()
	desc := item.Description()

	// Apply consistent styling
	if isCurrent {
		// Current item - purple background
		styledLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFFFFF")).
			Background(lipgloss.Color("#7C3AED")).
			Width(m.Width()-4).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#9CA3AF")).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", styledLine, descLine)
	} else {
		// Non-current item
		titleColor := colorGray
		if isSelected {
			titleColor = colorSuccess
		}

		titleLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color(titleColor)).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#9CA3AF")).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", titleLine, descLine)
	}
}

func (d customDelegate) renderTableauDashboardItem(w io.Writer, m list.Model, index int, item tableauDashboardItem) {
	// Check if this item is selected
	isSelected := d.selectedItems[index]
	isCurrent := index == m.Index()

	// Create selection indicator with better styling
	checkbox := "[ ]"
	if isSelected {
		checkbox = "[x]"
	}

	// Create clean title and description
	title := item.Title()
	desc := item.Description()

	// Apply consistent styling
	if isCurrent {
		// Current item - purple background
		styledLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFFFFF")).
			Background(lipgloss.Color("#7C3AED")).
			Width(m.Width()-4).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#D8B4FE")).
			Background(lipgloss.Color("#7C3AED")).
			Width(m.Width()-4).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", styledLine, descLine)
	} else {
		// Non-current item
		titleColor := colorGray
		if isSelected {
			titleColor = colorSuccess
		}

		titleLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color(titleColor)).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#9CA3AF")).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", titleLine, descLine)
	}
}

func (d customDelegate) renderQuickSightListItem(w io.Writer, m list.Model, index int, item quickSightListItem) {
	isSelected := d.selectedItems[index]
	isCurrent := index == m.Index()

	checkbox := "[ ]"
	if isSelected {
		checkbox = "[x]"
	}

	title := item.Title()
	desc := item.Description()

	if isCurrent {
		styledLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFFFFF")).
			Background(lipgloss.Color("#7C3AED")).
			Width(m.Width()-4).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#D8B4FE")).
			Background(lipgloss.Color("#7C3AED")).
			Width(m.Width()-4).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", styledLine, descLine)
	} else {
		titleColor := colorGray
		if isSelected {
			titleColor = colorSuccess
		}

		titleLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color(titleColor)).
			Padding(0, 1).
			MarginTop(1).
			Render(fmt.Sprintf("%s %s", checkbox, title))

		descLine := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#9CA3AF")).
			Padding(0, 5).
			Render(desc)

		fmt.Fprintf(w, "%s\n%s", titleLine, descLine)
	}
}

// Bubbletea model for scheduled query selection.
type scheduledQueryModel struct {
	queries       []ScheduledQuery
	list          list.Model
	delegate      customDelegate
	rightViewport viewport.Model
	selected      map[int]bool
	windowWidth   int
	windowHeight  int
	quitting      bool
	confirmed     bool // true if user pressed Enter, false if they pressed q
	err           error
	focusedPane   int // 0 for left pane, 1 for right pane
}

// Color constants for UI styling.
const (
	colorGray      = "#374151"
	colorBlue      = "#4F46E5"
	colorOrange    = "#FF6B35"
	colorGreen     = "#10B981"
	colorPurple    = "#A78BFA"
	colorLightGray = "#9CA3AF"
	colorDarkGray  = "#6B7280"
	colorDarkBg    = "#1F2937"
	colorSuccess   = "#059669"
)

// Styles for the UI.
var (
	titleStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color(colorOrange)).
			MarginTop(1).
			MarginBottom(1)

	// Panel styles.
	leftPanelStyle = lipgloss.NewStyle().
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color(colorBlue)).
			Padding(1)

	rightPanelStyle = lipgloss.NewStyle().
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color(colorOrange)).
			Padding(0, 1)

	// Status bar style.
	statusBarStyle = lipgloss.NewStyle().
			Background(lipgloss.Color(colorDarkBg)).
			Foreground(lipgloss.Color(colorLightGray)).
			Padding(0, 1)
)

func (m *scheduledQueryModel) Init() tea.Cmd {
	return nil
}

func (m *scheduledQueryModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case keyCtrlC, "q", "esc":
			m.quitting = true
			return m, tea.Quit
		case "tab":
			// Switch focus between left and right panes
			m.focusedPane = (m.focusedPane + 1) % 2
		case " ":
			// Only allow selection when focused on left pane
			if m.focusedPane == 0 {
				currentIndex := m.list.Index()
				if m.selected == nil {
					m.selected = make(map[int]bool)
				}
				m.selected[currentIndex] = !m.selected[currentIndex]

				// Update the delegate's selected items map for visual feedback
				m.delegate.selectedItems[currentIndex] = m.selected[currentIndex]
				m.list.SetDelegate(m.delegate)

				m.updateRightPanelContent()
			}
		case keyEnter:
			// Finish selection
			m.confirmed = true
			m.quitting = true
			return m, tea.Quit
		case "a":
			// Select all queries
			if m.selected == nil {
				m.selected = make(map[int]bool)
			}
			for i := range m.queries {
				m.selected[i] = true
				m.delegate.selectedItems[i] = true
			}
			m.list.SetDelegate(m.delegate)
			m.updateRightPanelContent()
		case "n":
			// Deselect all queries
			if m.selected == nil {
				m.selected = make(map[int]bool)
			}
			for i := range m.queries {
				m.selected[i] = false
				m.delegate.selectedItems[i] = false
			}
			m.list.SetDelegate(m.delegate)
			m.updateRightPanelContent()
		}

	case tea.WindowSizeMsg:
		m.windowWidth = msg.Width
		m.windowHeight = msg.Height

		// Calculate sizes for split-pane layout
		leftWidth := m.windowWidth/2 - 4
		rightWidth := m.windowWidth - leftWidth - 8
		viewportHeight := m.windowHeight - 14 // Account for all header content, extra spacing, and status bar

		if leftWidth < 30 {
			leftWidth = 30
		}
		if rightWidth < 40 {
			rightWidth = 40
		}
		if viewportHeight < 10 {
			viewportHeight = 10
		}

		// Update list size
		m.list.SetSize(leftWidth, viewportHeight)

		// Initialize or update right viewport
		if m.rightViewport.Width == 0 {
			m.rightViewport = viewport.New(rightWidth, viewportHeight)
			m.updateRightPanelContent()
		} else {
			m.rightViewport.Width = rightWidth
			m.rightViewport.Height = viewportHeight
			m.updateRightPanelContent()
		}
	}

	// Update list only when focused on left pane
	if m.focusedPane == 0 {
		m.list, cmd = m.list.Update(msg)
		cmds = append(cmds, cmd)
	}

	// Update right viewport only when focused on right pane
	if m.focusedPane == 1 {
		m.rightViewport, cmd = m.rightViewport.Update(msg)
		cmds = append(cmds, cmd)
	}

	// Update right panel when list selection changes
	if msg, ok := msg.(tea.KeyMsg); ok {
		if msg.String() == "up" || msg.String() == "down" || msg.String() == "k" || msg.String() == "j" {
			m.updateRightPanelContent()
		}
	}

	return m, tea.Batch(cmds...)
}

func (m *scheduledQueryModel) updateRightPanelContent() {
	if m.rightViewport.Width == 0 {
		return // Viewport not initialized yet
	}

	currentIndex := m.list.Index()
	if currentIndex >= len(m.queries) {
		m.rightViewport.SetContent(lipgloss.NewStyle().
			Foreground(lipgloss.Color(colorDarkGray)).
			Render("No query selected"))
		return
	}

	query := m.queries[currentIndex]
	var content strings.Builder

	sectionHeaderStyle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color(colorPurple))

	regularTextStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(colorLightGray))

	if query.DisplayName != "" {
		content.WriteString(sectionHeaderStyle.Render("Name: "))
		content.WriteString(regularTextStyle.Render(query.DisplayName))
		content.WriteString("\n")
	}

	// Internal Name Section
	if query.Name != "" {
		content.WriteString(sectionHeaderStyle.Render("ID: "))
		content.WriteString(regularTextStyle.Render(query.Name))
		content.WriteString("\n")
	}

	// Dataset Section
	if query.Dataset != "" {
		content.WriteString(sectionHeaderStyle.Render("Target Dataset: "))
		content.WriteString(regularTextStyle.Render(query.Dataset))
		content.WriteString("\n")
	}

	// Schedule Section
	if query.Schedule != "" {
		content.WriteString(sectionHeaderStyle.Render("Schedule: "))
		content.WriteString(regularTextStyle.Render(query.Schedule))
		content.WriteString("\n")
	}

	if strings.TrimSpace(query.Query) == "" {
		noQueryStyle := lipgloss.NewStyle().
			Foreground(lipgloss.Color(colorDarkGray)).
			Italic(true).
			Padding(1, 2).
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color(colorGray))

		content.WriteString(noQueryStyle.Render("-- No SQL query available --"))
	} else {
		highlightedSQL := highlightCode(query.Query, "sql")

		content.WriteString("\n")
		content.WriteString(sectionHeaderStyle.Render("Query"))
		content.WriteString("\n\n")

		// Wrap highlighted SQL in a styled code block
		content.WriteString(regularTextStyle.Render(highlightedSQL))
	}

	m.rightViewport.SetContent(content.String())
}

func (m *scheduledQueryModel) View() string {
	if m.quitting {
		return ""
	}

	if m.err != nil {
		return fmt.Sprintf("Error: %v\n", m.err)
	}

	if len(m.queries) == 0 {
		return titleStyle.Render("No scheduled queries found.") + "\n"
	}

	// If viewports aren't initialized yet, show a loading message
	if m.rightViewport.Width == 0 {
		return titleStyle.Render("Loading...") + "\n"
	}

	// Selection summary
	selectedCount := 0
	for _, selected := range m.selected {
		if selected {
			selectedCount++
		}
	}

	summaryText := fmt.Sprintf("Selected: %d/%d queries", selectedCount, len(m.queries))
	if selectedCount > 0 {
		summaryText += " ✓"
	}

	summary := lipgloss.NewStyle().
		Foreground(lipgloss.Color(colorGreen)).
		Bold(true).
		Render(summaryText)

	// Left panel title with focus indicator
	leftPanelTitle := "📋 Scheduled Queries"
	if m.focusedPane == 0 {
		leftPanelTitle += " •"
	}

	leftTitle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color(colorBlue)).
		Padding(0, 1).
		Render(leftPanelTitle)

	// Panel styles with dynamic border colors based on focus
	leftBorderColor := colorGray
	rightBorderColor := colorGray

	switch m.focusedPane {
	case 0:
		leftBorderColor = colorBlue
	case 1:
		rightBorderColor = colorOrange
	}

	// Use the same height for both panels to ensure alignment
	panelHeight := maxInt(m.list.Height()+4, m.rightViewport.Height+4) // +4 for borders and padding

	currentLeftPanelStyle := leftPanelStyle.
		BorderForeground(lipgloss.Color(leftBorderColor)).
		Width(m.list.Width() + 2).
		Height(panelHeight)

	currentRightPanelStyle := rightPanelStyle.
		BorderForeground(lipgloss.Color(rightBorderColor)).
		Width(m.rightViewport.Width + 2).
		Height(panelHeight)

	// Left panel content
	leftContent := lipgloss.JoinVertical(
		lipgloss.Left,
		leftTitle,
		"",
		m.list.View(),
	)

	// Right panel content
	rightContent := lipgloss.JoinVertical(
		lipgloss.Left,
		m.rightViewport.View(),
	)

	leftPane := currentLeftPanelStyle.Render(leftContent)
	rightPane := currentRightPanelStyle.Render(rightContent)

	content := lipgloss.JoinHorizontal(
		lipgloss.Top,
		leftPane,
		rightPane,
	)

	// Enhanced status bar with more helpful shortcuts
	var statusParts []string

	// Navigation
	statusParts = append(statusParts, "↑/↓/j/k: Navigate")
	statusParts = append(statusParts, "Tab: Switch Panes")

	// Selection
	statusParts = append(statusParts, "Space: Select")
	statusParts = append(statusParts, "a: Select All")
	statusParts = append(statusParts, "n: Select None")

	// Scrolling hint
	if m.focusedPane == 1 {
		statusParts = append(statusParts, "↑/↓: Scroll Details")
	}

	// Actions
	statusParts = append(statusParts, "Enter: Import")
	statusParts = append(statusParts, "q/Esc: Quit")

	statusText := strings.Join(statusParts, " • ")
	statusBar := statusBarStyle.
		Width(m.windowWidth).
		Render(statusText)

	// Calculate remaining space and add it before status bar to push it to bottom
	usedHeight := 2 + 1 + 2 + panelHeight + 1 // summary + spacing + content + spacing for status bar
	remainingHeight := m.windowHeight - usedHeight
	if remainingHeight < 0 {
		remainingHeight = 0
	}

	fillerLines := make([]string, remainingHeight)
	for i := range remainingHeight {
		fillerLines[i] = ""
	}

	elements := make([]string, 0, 3+len(fillerLines)+1)
	elements = append(elements, summary, "", content)
	elements = append(elements, fillerLines...)
	elements = append(elements, statusBar)

	return lipgloss.JoinVertical(lipgloss.Left, elements...)
}

func runScheduledQueriesImport(ctx context.Context, pipelinePath, connectionName, environment, configFile, projectID, location string) error {
	fs := afero.NewOsFs()

	// Get BigQuery connection
	conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, configFile)
	if err != nil {
		return errors2.Wrap(err, "failed to get BigQuery connection")
	}

	// Ensure it's a BigQuery connection
	bqClient, ok := conn.(*bigquery.Client)
	if !ok {
		return fmt.Errorf("connection '%s' is not a BigQuery connection", connectionName)
	}

	// Use project ID from connection config if not provided
	if projectID == "" {
		// Access the project ID from the client's config
		if bqClient != nil {
			projectID = bqClient.ProjectID()
		}
		if projectID == "" {
			return errors.New("could not determine project ID from connection, please specify --project-id")
		}
	}

	if location == "" {
		location = bqClient.Location()
	}

	// Create Data Transfer Service client using the same credentials as BigQuery
	dtClient, err := bqClient.NewDataTransferClient(ctx)
	if err != nil {
		return errors2.Wrap(err, "failed to create BigQuery Data Transfer Service client")
	}
	defer dtClient.Close()

	// List scheduled queries
	queries, err := listScheduledQueries(ctx, dtClient, projectID, location)
	if err != nil {
		return errors2.Wrap(err, "failed to list scheduled queries")
	}

	if len(queries) == 0 {
		fmt.Println("No scheduled queries found in the project.")
		return nil
	}

	// Show interactive selection UI
	selected, err := showScheduledQuerySelector(queries)
	if err != nil {
		return errors2.Wrap(err, "failed to show query selector")
	}

	if len(selected) == 0 {
		fmt.Println("No queries selected.")
		return nil
	}

	// Import selected queries
	return importSelectedQueries(ctx, pipelinePath, selected, fs)
}

func listScheduledQueries(ctx context.Context, client *datatransfer.Client, projectID, location string) ([]ScheduledQuery, error) {
	var allQueries []ScheduledQuery

	// If location is specified, only search in that location
	if location != "" {
		fmt.Printf("Looking for scheduled queries in location: %s\n", location)
		queries, err := listScheduledQueriesInLocation(ctx, client, projectID, location, true)
		if err != nil {
			return nil, err
		}
		allQueries = append(allQueries, queries...)
	} else {
		// If no location specified, search in all common BigQuery locations
		fmt.Println("🔍 Searching for scheduled queries across all BigQuery regions...")

		locations := getCommonBigQueryLocations()
		allQueries = searchLocationsInParallel(ctx, client, projectID, locations)
	}

	fmt.Printf("Total scheduled queries found across all locations: %d\n", len(allQueries))
	return allQueries, nil
}

// searchLocationsInParallel searches all locations in parallel with a beautiful loader.
func searchLocationsInParallel(ctx context.Context, client *datatransfer.Client, projectID string, locations []string) []ScheduledQuery {
	var allQueries []ScheduledQuery
	var mu sync.Mutex
	var wg sync.WaitGroup

	// Results channel to collect findings
	type locationResult struct {
		location string
		queries  []ScheduledQuery
		err      error
	}

	results := make(chan locationResult, len(locations))

	// Start the animated loader
	done := make(chan bool)
	go showAnimatedLoader(done, len(locations))

	// Launch goroutines for each location
	for _, loc := range locations {
		wg.Add(1)
		go func(location string) {
			defer wg.Done()
			queries, err := listScheduledQueriesInLocation(ctx, client, projectID, location, false)
			results <- locationResult{
				location: location,
				queries:  queries,
				err:      err,
			}
		}(loc)
	}

	// Wait for all goroutines to complete
	go func() {
		wg.Wait()
		close(results)
		done <- true
	}()

	// Collect results
	locationsWithQueries := 0
	totalQueries := 0

	for result := range results {
		if result.err != nil {
			// Silently skip locations with errors (common for disabled regions)
			continue
		}
		if len(result.queries) > 0 {
			locationsWithQueries++
			totalQueries += len(result.queries)

			mu.Lock()
			allQueries = append(allQueries, result.queries...)
			mu.Unlock()

			// Show real-time findings with beautiful styling
			successStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#059669")).Bold(true)
			locationStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#7C3AED"))

			queryWord := "query"
			if len(result.queries) > 1 {
				queryWord = "queries"
			}

			message := fmt.Sprintf("✨ Found %d %s in %s",
				len(result.queries),
				queryWord,
				locationStyle.Render(result.location))

			fmt.Printf("\r%s%s\n",
				successStyle.Render(message),
				strings.Repeat(" ", 20)) // Clear any remaining chars
		}
	}

	// Final summary
	if totalQueries > 0 {
		summaryStyle := lipgloss.NewStyle().
			Foreground(lipgloss.Color("#059669")).
			Bold(true).
			MarginTop(1)

		regionWord := "region"
		if locationsWithQueries > 1 {
			regionWord = "regions"
		}

		queryWord := "query"
		if totalQueries > 1 {
			queryWord = "queries"
		}

		message := fmt.Sprintf("🎉 Search complete! Found %d %s across %d %s",
			totalQueries, queryWord, locationsWithQueries, regionWord)

		fmt.Printf("\n%s\n", summaryStyle.Render(message))
	} else {
		emptyStyle := lipgloss.NewStyle().
			Foreground(lipgloss.Color(colorDarkGray)).
			MarginTop(1)

		fmt.Printf("\n%s\n", emptyStyle.Render("📭 No scheduled queries found in any region"))
	}

	return allQueries
}

// showAnimatedLoader displays a beautiful animated loader.
func showAnimatedLoader(done chan bool, totalLocations int) {
	frames := []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
	frameIndex := 0

	// Color styles
	spinnerStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#7C3AED")).Bold(true)
	textStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#374151"))

	ticker := time.NewTicker(80 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			// Clear the line completely
			fmt.Printf("\r%s\r", strings.Repeat(" ", 60))
			return
		case <-ticker.C:
			spinner := spinnerStyle.Render(frames[frameIndex])
			text := textStyle.Render(fmt.Sprintf("Scanning %d regions in parallel...", totalLocations))
			fmt.Printf("\r%s %s", spinner, text)
			frameIndex = (frameIndex + 1) % len(frames)
		}
	}
}

// getCommonBigQueryLocations returns a list of common BigQuery locations to search.
func getCommonBigQueryLocations() []string {
	return []string{
		"us",                      // Multi-regional US
		"eu",                      // Multi-regional EU
		"asia",                    // Multi-regional Asia
		"us-central1",             // Iowa
		"us-east1",                // South Carolina
		"us-east4",                // Northern Virginia
		"us-west1",                // Oregon
		"us-west2",                // Los Angeles
		"us-west3",                // Salt Lake City
		"us-west4",                // Las Vegas
		"europe-north1",           // Finland
		"europe-west1",            // Belgium
		"europe-west2",            // London
		"europe-west3",            // Frankfurt
		"europe-west4",            // Netherlands
		"europe-west6",            // Zurich
		"asia-east1",              // Taiwan
		"asia-east2",              // Hong Kong
		"asia-northeast1",         // Tokyo
		"asia-northeast2",         // Osaka
		"asia-northeast3",         // Seoul
		"asia-south1",             // Mumbai
		"asia-southeast1",         // Singapore
		"asia-southeast2",         // Jakarta
		"australia-southeast1",    // Sydney
		"northamerica-northeast1", // Montreal
		"southamerica-east1",      // São Paulo
	}
}

// listScheduledQueriesInLocation searches for scheduled queries in a specific location.
func listScheduledQueriesInLocation(ctx context.Context, client *datatransfer.Client, projectID, location string, debug bool) ([]ScheduledQuery, error) {
	parent := fmt.Sprintf("projects/%s/locations/%s", projectID, location)

	req := &datatransferpb.ListTransferConfigsRequest{
		Parent:        parent,
		DataSourceIds: []string{"scheduled_query"}, // Filter for scheduled queries only
	}

	var queries []ScheduledQuery
	it := client.ListTransferConfigs(ctx, req)

	queryCount := 0
	for {
		config, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, err
		}

		// Only process scheduled queries (double-check in case the filter didn't work)
		if config.GetDataSourceId() != "scheduled_query" {
			continue
		}

		queryCount++
		if debug {
			fmt.Printf("  Found scheduled query #%d: %s (Display Name: %s)\n", queryCount, config.GetName(), config.GetDisplayName())
		}

		// Extract query parameters
		queryText := ""
		if config.GetParams() != nil && config.GetParams().GetFields() != nil {
			if queryField, ok := config.GetParams().GetFields()["query"]; ok {
				queryText = queryField.GetStringValue()
			}
		}

		query := ScheduledQuery{
			Name:        config.GetName(),
			DisplayName: config.GetDisplayName(),
			Query:       queryText,
			Schedule:    config.GetSchedule(),
			Dataset:     config.GetDestinationDatasetId(),
			Config:      config,
		}

		queries = append(queries, query)
	}

	if debug && len(queries) > 0 {
		fmt.Printf("Total scheduled queries found in %s: %d\n", location, len(queries))
	}

	return queries, nil
}

func showScheduledQuerySelector(queries []ScheduledQuery) ([]ScheduledQuery, error) {
	// Convert queries to list items
	items := make([]list.Item, len(queries))
	for i, query := range queries {
		items[i] = scheduledQueryItem{
			query:    query,
			selected: false,
		}
	}

	// Create list with custom delegate
	delegate := customDelegate{
		selectedItems: make(map[int]bool),
	}
	delegate.ShowDescription = true
	delegate.SetHeight(3)

	queryList := list.New(items, delegate, 0, 0)
	queryList.Title = ""
	queryList.SetShowStatusBar(false)
	queryList.SetFilteringEnabled(true)
	queryList.SetShowHelp(false)
	queryList.SetShowTitle(false)

	model := &scheduledQueryModel{
		queries:     queries,
		list:        queryList,
		delegate:    delegate,
		selected:    make(map[int]bool),
		focusedPane: 0,
	}

	p := tea.NewProgram(model, tea.WithAltScreen())
	finalModel, err := p.Run()
	if err != nil {
		return nil, err
	}

	final := finalModel.(*scheduledQueryModel)
	if final.confirmed {
		var selected []ScheduledQuery
		for i, isSelected := range final.selected {
			if isSelected && i < len(queries) {
				selected = append(selected, queries[i])
			}
		}
		return selected, nil
	}

	return nil, nil
}

func showTableauDashboardSelector(dashboards []TableauDashboard) ([]TableauDashboard, error) {
	// Convert dashboards to list items
	items := make([]list.Item, len(dashboards))
	for i, dashboard := range dashboards {
		items[i] = tableauDashboardItem{
			dashboard: dashboard,
			selected:  false,
		}
	}

	// Create list with custom delegate
	delegate := customDelegate{
		selectedItems: make(map[int]bool),
	}
	delegate.ShowDescription = true
	delegate.SetHeight(3)

	dashboardList := list.New(items, delegate, 0, 0)
	dashboardList.Title = ""
	dashboardList.SetShowStatusBar(false)
	dashboardList.SetFilteringEnabled(true)
	dashboardList.SetShowHelp(false)
	dashboardList.SetShowTitle(false)

	model := &tableauDashboardModel{
		dashboards:  dashboards,
		list:        dashboardList,
		delegate:    delegate,
		selected:    make(map[int]bool),
		focusedPane: 0,
	}

	p := tea.NewProgram(model, tea.WithAltScreen())
	finalModel, err := p.Run()
	if err != nil {
		return nil, err
	}

	final := finalModel.(*tableauDashboardModel)
	if final.confirmed {
		var selected []TableauDashboard
		for i, isSelected := range final.selected {
			if isSelected && i < len(dashboards) {
				selected = append(selected, dashboards[i])
			}
		}
		return selected, nil
	}

	return nil, nil
}

func importSelectedQueries(ctx context.Context, pipelinePath string, queries []ScheduledQuery, fs afero.Fs) error {
	// Ensure pipeline path and get pipeline info
	pathParts := strings.Split(pipelinePath, "/")
	if pathParts[len(pathParts)-1] == "pipeline.yml" || pathParts[len(pathParts)-1] == "pipeline.yaml" {
		if len(pathParts) == 1 {
			pipelinePath = "."
		} else {
			pipelinePath = strings.Join(pathParts[:len(pathParts)-1], "/")
		}
	}

	pipelineFound, err := GetPipelinefromPath(ctx, pipelinePath)
	if err != nil {
		return errors2.Wrap(err, "failed to get pipeline from path")
	}

	existingAssets := make(map[string]*pipeline.Asset, len(pipelineFound.Assets))
	for _, asset := range pipelineFound.Assets {
		existingAssets[asset.Name] = asset
	}

	assetsPath := filepath.Join(pipelinePath, "assets")
	importedCount := 0

	for _, query := range queries {
		// Create asset from scheduled query
		asset := createAssetFromScheduledQuery(query, assetsPath)

		// Check if asset already exists
		if existingAssets[asset.Name] != nil {
			fmt.Printf("Asset '%s' already exists, skipping...\n", asset.Name)
			continue
		}

		// Create directory for the asset
		assetDir := filepath.Dir(asset.ExecutableFile.Path)
		if err := fs.MkdirAll(assetDir, 0o755); err != nil {
			return errors2.Wrapf(err, "failed to create directory %s", assetDir)
		}

		// Save the asset
		err = asset.Persist(fs)
		if err != nil {
			return errors2.Wrapf(err, "failed to save asset '%s'", asset.Name)
		}

		importedCount++
		fmt.Printf("Imported scheduled query '%s' as asset '%s'\n", query.DisplayName, asset.Name)
	}

	fmt.Printf("\nSuccessfully imported %d scheduled queries into pipeline '%s'\n", importedCount, pipelinePath)
	return nil
}

func createAssetFromScheduledQuery(query ScheduledQuery, assetsPath string) *pipeline.Asset {
	// Generate a safe filename from the display name or use a default
	assetName := query.DisplayName
	if assetName == "" {
		assetName = "scheduled_query"
	}

	// Sanitize the asset name for filename use
	assetName = strings.ToLower(assetName)
	assetName = strings.ReplaceAll(assetName, " ", "_")
	assetName = strings.ReplaceAll(assetName, "-", "_")
	// Remove any characters that aren't alphanumeric or underscore
	var sanitized strings.Builder
	for _, r := range assetName {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			sanitized.WriteRune(r)
		}
	}
	assetName = sanitized.String()

	if assetName == "" {
		assetName = "scheduled_query"
	}

	fileName := assetName + ".sql"
	filePath := filepath.Join(assetsPath, fileName)

	// Create the asset
	asset := &pipeline.Asset{
		Name: assetName,
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Name:    fileName,
			Path:    filePath,
			Content: query.Query, // Add the SQL query content
		},
		Description: "Imported from scheduled query: " + query.DisplayName,
	}

	// Set the materialization if we have dataset info
	if query.Dataset != "" {
		asset.Materialization = pipeline.Materialization{
			Type: pipeline.MaterializationTypeTable,
		}
	}

	return asset
}

type SnowflakeTask struct {
	Database                  string
	Schema                    string
	Name                      string
	Owner                     string
	Comment                   string
	Warehouse                 string
	Schedule                  string
	Predecessors              string
	State                     string
	Definition                string
	Condition                 string
	AllowOverlappingExecution *bool
}

func runSnowflakeTasksImport(ctx context.Context, pipelinePath, connectionName, environment, configFile, database, schema, taskPattern string) error {
	fs := afero.NewOsFs()

	conn, err := getConnectionFromConfigWithContext(ctx, environment, connectionName, fs, configFile)
	if err != nil {
		return errors2.Wrap(err, "failed to get Snowflake connection")
	}

	if determineAssetTypeFromConnection(connectionName, conn) != pipeline.AssetTypeSnowflakeSource {
		return fmt.Errorf("connection '%s' is not a Snowflake connection", connectionName)
	}

	selector, ok := conn.(schemaQuerier)
	if !ok {
		return fmt.Errorf("connection '%s' does not support Snowflake task metadata queries", connectionName)
	}

	if database == "" {
		database, err = getCurrentSnowflakeDatabase(ctx, selector)
		if err != nil {
			return errors2.Wrap(err, "failed to determine current Snowflake database")
		}
	}

	if database == "" {
		return errors.New("could not determine Snowflake database, please specify --database")
	}

	tasks, err := listSnowflakeTasks(ctx, selector, database, schema, taskPattern)
	if err != nil {
		return errors2.Wrap(err, "failed to list Snowflake tasks")
	}

	if len(tasks) == 0 {
		fmt.Println("No Snowflake tasks found.")
		return nil
	}

	return importSelectedSnowflakeTasks(ctx, pipelinePath, tasks, fs)
}

func getCurrentSnowflakeDatabase(ctx context.Context, selector schemaQuerier) (string, error) {
	result, err := selector.SelectWithSchema(ctx, &query.Query{Query: "SELECT CURRENT_DATABASE()"})
	if err != nil {
		return "", err
	}

	if result == nil || len(result.Rows) == 0 || len(result.Rows[0]) == 0 {
		return "", errors.New("snowflake did not return a current database")
	}

	return snowflakeValueAsString(result.Rows[0][0]), nil
}

func listSnowflakeTasks(ctx context.Context, selector schemaQuerier, database, schema, taskPattern string) ([]SnowflakeTask, error) {
	queryString, err := buildShowSnowflakeTasksQuery(database, schema, taskPattern)
	if err != nil {
		return nil, err
	}

	result, err := selector.SelectWithSchema(ctx, &query.Query{Query: queryString})
	if err != nil {
		return nil, err
	}

	return snowflakeTasksFromQueryResult(result), nil
}

func buildShowSnowflakeTasksQuery(database, schema, taskPattern string) (string, error) {
	var queryParts []string
	queryParts = append(queryParts, "SHOW TASKS")

	if taskPattern != "" {
		queryParts = append(queryParts, "LIKE", quoteSnowflakeString(taskPattern))
	}

	if schema != "" {
		if database == "" {
			return "", errors.New("database is required when filtering Snowflake tasks by schema")
		}
		queryParts = append(queryParts, "IN SCHEMA", quoteSnowflakeIdentifier(database)+"."+quoteSnowflakeIdentifier(schema))
	} else if database != "" {
		queryParts = append(queryParts, "IN DATABASE", quoteSnowflakeIdentifier(database))
	}

	return strings.Join(queryParts, " "), nil
}

func quoteSnowflakeIdentifier(identifier string) string {
	identifier = strings.TrimSpace(identifier)
	if len(identifier) >= 2 && strings.HasPrefix(identifier, `"`) && strings.HasSuffix(identifier, `"`) {
		return identifier
	}

	return `"` + strings.ReplaceAll(strings.ToUpper(identifier), `"`, `""`) + `"`
}

func quoteSnowflakeString(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func snowflakeTasksFromQueryResult(result *query.QueryResult) []SnowflakeTask {
	if result == nil {
		return nil
	}

	columnIndexes := make(map[string]int, len(result.Columns))
	for i, column := range result.Columns {
		columnIndexes[strings.ToLower(column)] = i
	}

	tasks := make([]SnowflakeTask, 0, len(result.Rows))
	for _, row := range result.Rows {
		task := SnowflakeTask{
			Database:                  snowflakeColumnString(row, columnIndexes, "database_name", "task_database", "database"),
			Schema:                    snowflakeColumnString(row, columnIndexes, "schema_name", "task_schema", "schema"),
			Name:                      snowflakeColumnString(row, columnIndexes, "name", "task_name"),
			Owner:                     snowflakeColumnString(row, columnIndexes, "owner", "task_owner"),
			Comment:                   snowflakeColumnString(row, columnIndexes, "comment"),
			Warehouse:                 snowflakeColumnString(row, columnIndexes, "warehouse"),
			Schedule:                  snowflakeColumnString(row, columnIndexes, "schedule"),
			Predecessors:              snowflakeColumnString(row, columnIndexes, "predecessors"),
			State:                     snowflakeColumnString(row, columnIndexes, "state"),
			Definition:                snowflakeColumnString(row, columnIndexes, "definition", "task_definition"),
			Condition:                 snowflakeColumnString(row, columnIndexes, "condition"),
			AllowOverlappingExecution: snowflakeColumnBool(row, columnIndexes, "allow_overlapping_execution"),
		}

		if task.Name == "" {
			continue
		}

		tasks = append(tasks, task)
	}

	return tasks
}

func snowflakeColumnString(row []interface{}, columnIndexes map[string]int, names ...string) string {
	for _, name := range names {
		index, ok := columnIndexes[strings.ToLower(name)]
		if !ok || index >= len(row) {
			continue
		}

		return snowflakeValueAsString(row[index])
	}

	return ""
}

func snowflakeColumnBool(row []interface{}, columnIndexes map[string]int, names ...string) *bool {
	for _, name := range names {
		index, ok := columnIndexes[strings.ToLower(name)]
		if !ok || index >= len(row) || row[index] == nil {
			continue
		}

		switch value := row[index].(type) {
		case bool:
			return &value
		case string:
			parsed, err := strconv.ParseBool(strings.ToLower(value))
			if err == nil {
				return &parsed
			}
		}
	}

	return nil
}

func snowflakeValueAsString(value interface{}) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case []byte:
		return string(typed)
	case time.Time:
		return typed.UTC().Format(time.RFC3339)
	default:
		return fmt.Sprint(typed)
	}
}

func importSelectedSnowflakeTasks(ctx context.Context, pipelinePath string, tasks []SnowflakeTask, fs afero.Fs) error {
	pipelinePath = resolvePipelinePath(pipelinePath)

	pipelineFound, err := GetPipelinefromPath(ctx, pipelinePath)
	if err != nil {
		return errors2.Wrap(err, "failed to get pipeline from path")
	}

	existingAssets := make(map[string]*pipeline.Asset, len(pipelineFound.Assets))
	for _, asset := range pipelineFound.Assets {
		existingAssets[strings.ToLower(asset.Name)] = asset
	}

	assetsPath := filepath.Join(pipelinePath, "assets")
	importedCount := 0
	skippedWithoutDefinition := 0
	importedAssetPaths := make([]string, 0, len(tasks))

	for _, task := range tasks {
		asset := createAssetFromSnowflakeTask(task, assetsPath)
		if strings.TrimSpace(asset.ExecutableFile.Content) == "" {
			skippedWithoutDefinition++
			fmt.Printf("Snowflake task '%s' has no definition, skipping...\n", task.FullyQualifiedName())
			continue
		}

		existingKey := strings.ToLower(asset.Name)
		if existingAssets[existingKey] != nil {
			fmt.Printf("Asset '%s' already exists, skipping...\n", asset.Name)
			continue
		}

		exists, err := afero.Exists(fs, asset.ExecutableFile.Path)
		if err != nil {
			return errors2.Wrapf(err, "failed to check if asset file '%s' exists", asset.ExecutableFile.Path)
		}
		if exists {
			fmt.Printf("Asset file '%s' already exists, skipping...\n", asset.ExecutableFile.Path)
			continue
		}

		assetDir := filepath.Dir(asset.ExecutableFile.Path)
		if err := fs.MkdirAll(assetDir, 0o755); err != nil {
			return errors2.Wrapf(err, "failed to create directory %s", assetDir)
		}

		if err := asset.Persist(fs); err != nil {
			return errors2.Wrapf(err, "failed to save asset '%s'", asset.Name)
		}

		existingAssets[existingKey] = asset
		importedAssetPaths = append(importedAssetPaths, asset.ExecutableFile.Path)
		importedCount++
		fmt.Printf("Imported Snowflake task '%s' as asset '%s'\n", task.FullyQualifiedName(), asset.Name)
	}

	if err := fillDependenciesForImportedAssets(ctx, pipelinePath, importedAssetPaths); err != nil {
		return errors2.Wrap(err, "failed to update dependencies for imported Snowflake task assets")
	}

	fmt.Printf("\nSuccessfully imported %d Snowflake tasks into pipeline '%s'\n", importedCount, pipelinePath)
	if skippedWithoutDefinition > 0 {
		fmt.Printf("Skipped %d Snowflake tasks without definitions.\n", skippedWithoutDefinition)
	}
	if importedCount > 0 {
		fmt.Println("Updated dependencies for imported Snowflake task assets.")
	}

	return nil
}

func fillDependenciesForImportedAssets(ctx context.Context, pipelinePath string, importedAssetPaths []string) error {
	if len(importedAssetPaths) == 0 {
		return nil
	}

	foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, pipeline.WithMutate(), pipeline.WithoutSQLDependencyInference())
	if err != nil {
		return errors2.Wrapf(err, "failed to build pipeline at '%s'", pipelinePath)
	}

	sqlParserInstance, err := sqlparser.NewSQLParser(false)
	if err != nil {
		return errors2.Wrap(err, "failed to create sql parser")
	}
	defer sqlParserInstance.Close()

	jinjaRenderer := jinja.NewRendererWithYesterday("test-pipeline", "test-run-id")

	for _, assetPath := range importedAssetPaths {
		asset := foundPipeline.GetAssetByPath(assetPath)
		if asset == nil {
			return fmt.Errorf("failed to find imported asset at '%s' in pipeline '%s'", assetPath, pipelinePath)
		}

		if err := updateAssetDependencies(ctx, asset, foundPipeline, sqlParserInstance, jinjaRenderer); err != nil {
			return err
		}
	}

	return nil
}

func createAssetFromSnowflakeTask(task SnowflakeTask, assetsPath string) *pipeline.Asset {
	schemaName := sanitizeAssetNamePart(task.Schema, "snowflake")
	taskName := sanitizeAssetNamePart(task.Name, "task")
	assetName := fmt.Sprintf("%s.%s", schemaName, taskName)
	fileName := taskName + ".sql"
	filePath := filepath.Join(assetsPath, schemaName, fileName)

	return &pipeline.Asset{
		Name: assetName,
		Type: pipeline.AssetTypeSnowflakeQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Name:    fileName,
			Path:    filePath,
			Content: strings.TrimSpace(task.Definition),
		},
		Description: buildSnowflakeTaskDescription(task),
		Upstreams:   snowflakeTaskPredecessorUpstreams(task.Predecessors, task.Schema),
	}
}

func snowflakeTaskPredecessorUpstreams(predecessors, defaultSchema string) []pipeline.Upstream {
	assetNames := snowflakeTaskPredecessorAssetNames(predecessors, defaultSchema)
	upstreams := make([]pipeline.Upstream, 0, len(assetNames))
	for _, assetName := range assetNames {
		upstreams = append(upstreams, pipeline.Upstream{
			Type:  "asset",
			Value: assetName,
			Mode:  pipeline.UpstreamModeFull,
		})
	}

	return upstreams
}

func snowflakeTaskPredecessorAssetNames(predecessors, defaultSchema string) []string {
	refs := parseSnowflakeTaskPredecessors(predecessors)
	assetNames := make([]string, 0, len(refs))
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		assetName := snowflakeTaskReferenceToAssetName(ref, defaultSchema)
		if assetName == "" {
			continue
		}

		assetKey := strings.ToLower(assetName)
		if seen[assetKey] {
			continue
		}
		seen[assetKey] = true
		assetNames = append(assetNames, assetName)
	}

	return assetNames
}

func parseSnowflakeTaskPredecessors(predecessors string) []string {
	predecessors = strings.TrimSpace(predecessors)
	if predecessors == "" {
		return nil
	}

	var refs []string
	if err := json.Unmarshal([]byte(predecessors), &refs); err == nil {
		return cleanSnowflakeTaskPredecessorRefs(refs)
	}

	predecessors = strings.Trim(predecessors, "[]")
	return cleanSnowflakeTaskPredecessorRefs(strings.Split(predecessors, ","))
}

func cleanSnowflakeTaskPredecessorRefs(refs []string) []string {
	cleaned := make([]string, 0, len(refs))
	for _, ref := range refs {
		ref = strings.TrimSpace(ref)
		if ref == "" {
			continue
		}
		cleaned = append(cleaned, ref)
	}

	return cleaned
}

func snowflakeTaskReferenceToAssetName(ref, defaultSchema string) string {
	parts := splitSnowflakeIdentifierParts(ref)
	if len(parts) == 0 {
		return ""
	}

	taskName := parts[len(parts)-1]
	schemaName := defaultSchema
	if len(parts) >= 2 {
		schemaName = parts[len(parts)-2]
	}

	schemaName = sanitizeAssetNamePart(schemaName, "")
	taskName = sanitizeAssetNamePart(taskName, "")
	if schemaName == "" || taskName == "" {
		return ""
	}

	return fmt.Sprintf("%s.%s", schemaName, taskName)
}

func splitSnowflakeIdentifierParts(ref string) []string {
	var parts []string
	var part strings.Builder
	inQuotes := false
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if c == '"' {
			if inQuotes && i+1 < len(ref) && ref[i+1] == '"' {
				part.WriteByte('"')
				i++
				continue
			}
			inQuotes = !inQuotes
			continue
		}
		if c == '.' && !inQuotes {
			parts = append(parts, strings.TrimSpace(part.String()))
			part.Reset()
			continue
		}
		part.WriteByte(c)
	}
	parts = append(parts, strings.TrimSpace(part.String()))

	cleaned := parts[:0]
	for _, p := range parts {
		if p == "" {
			continue
		}
		cleaned = append(cleaned, p)
	}

	return cleaned
}

func sanitizeAssetNamePart(value, fallback string) string {
	value = strings.Trim(strings.TrimSpace(value), `"`)
	value = strings.ToLower(value)

	var sanitized strings.Builder
	previousWasUnderscore := false
	for _, r := range value {
		isSafe := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if isSafe {
			sanitized.WriteRune(r)
			previousWasUnderscore = false
			continue
		}

		if r == '_' {
			sanitized.WriteRune(r)
			previousWasUnderscore = true
			continue
		}

		if !previousWasUnderscore {
			sanitized.WriteRune('_')
			previousWasUnderscore = true
		}
	}

	result := strings.Trim(sanitized.String(), "_")
	if result == "" {
		return fallback
	}

	return result
}

func buildSnowflakeTaskDescription(task SnowflakeTask) string {
	var parts []string
	if task.Comment != "" {
		parts = append(parts, task.Comment)
		parts = append(parts, "")
	}

	parts = append(parts, "Imported Snowflake task: "+task.FullyQualifiedName())
	parts = append(parts, "Extracted at: "+time.Now().UTC().Format(time.RFC3339))

	if task.Warehouse != "" {
		parts = append(parts, "Warehouse: "+task.Warehouse)
	}
	if task.Schedule != "" {
		parts = append(parts, "Schedule: "+task.Schedule)
	}
	if task.State != "" {
		parts = append(parts, "State: "+task.State)
	}
	if task.Condition != "" {
		parts = append(parts, "Condition: "+task.Condition)
	}
	if task.Predecessors != "" {
		parts = append(parts, "Predecessors: "+task.Predecessors)
	}
	if task.Owner != "" {
		parts = append(parts, "Owner: "+task.Owner)
	}
	if task.AllowOverlappingExecution != nil {
		parts = append(parts, fmt.Sprintf("Allow overlapping execution: %t", *task.AllowOverlappingExecution))
	}

	return strings.Join(parts, "\n")
}

func (task SnowflakeTask) FullyQualifiedName() string {
	parts := make([]string, 0, 3)
	if task.Database != "" {
		parts = append(parts, task.Database)
	}
	if task.Schema != "" {
		parts = append(parts, task.Schema)
	}
	if task.Name != "" {
		parts = append(parts, task.Name)
	}

	return strings.Join(parts, ".")
}

func ImportTableauDashboards() *cli.Command {
	return &cli.Command{
		Name:  "tableau",
		Usage: "Import Tableau dashboards and views as Bruin assets",
		Description: `Import Tableau dashboards and views from Tableau Cloud/Server as individual Bruin assets.

This command connects to Tableau using the REST API, lists all workbooks and their views/dashboards,
and presents them in an interactive terminal UI where you can:
- Navigate with arrow keys or j/k
- Select/deselect items with space bar
- Toggle preview mode with 'p' to see dashboard details in a dual-pane view
- Press Enter to import selected dashboards
- Press 'q' to quit without importing

You can also use the --all flag to import all dashboards without the interactive UI.

Selected dashboards will be imported as .yml files in the current pipeline's assets/tableau folder.
Each imported asset will contain the necessary metadata to reference and refresh the dashboard.

Example:
  bruin import tableau ./my-pipeline --connection my-tableau-conn --env prod
  bruin import tableau ./my-pipeline --connection my-tableau-conn --all`,
		ArgsUsage: "[pipeline path]",
		Before:    telemetry.BeforeCommand,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "connection",
				Aliases:  []string{"c"},
				Usage:    "the name of the Tableau connection to use",
				Required: true,
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "Target environment name as defined in .bruin.yml",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.StringFlag{
				Name:    "workbook",
				Aliases: []string{"w"},
				Usage:   "Filter by specific workbook name (optional)",
			},
			&cli.StringFlag{
				Name:    "project",
				Aliases: []string{"p"},
				Usage:   "Filter by Tableau project name (optional)",
			},
			&cli.BoolFlag{
				Name:    "all",
				Aliases: []string{"a"},
				Usage:   "Import all dashboards without interactive selection",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			pipelinePath := c.Args().Get(0)
			if pipelinePath == "" {
				return cli.Exit("pipeline path is required", 1)
			}

			connectionName := c.String("connection")
			environment := c.String("environment")
			configFile := c.String("config-file")
			workbookFilter := c.String("workbook")
			projectFilter := c.String("project")
			importAll := c.Bool("all")

			if err := runTableauImport(ctx, pipelinePath, connectionName, environment, configFile, workbookFilter, projectFilter, importAll); err != nil {
				errorPrinter.Printf("Failed to import Tableau dashboards: %s\n", err)
				return cli.Exit("", 1)
			}

			return nil
		},
	}
}

// TableauDashboard represents a dashboard/view with its workbook information.
type TableauDashboard struct {
	ViewID       string
	ViewName     string
	WorkbookID   string
	WorkbookName string
	WorkbookURL  string // Added for workbook URL in meta
	ProjectID    string // Added for project hierarchy
	ProjectName  string
	ProjectPath  []string // Added for full project hierarchy path
	OwnerName    string
	ContentURL   string
	ViewURL      string
	UpdatedAt    string
	Tags         []string
	DataSources  []tableau.DataSourceInfo     // Added for data source dependencies
	Connections  []tableau.WorkbookConnection // Added for connection tracking
}

// tableauDashboardItem implements list.Item interface for the TUI.
type tableauDashboardItem struct {
	dashboard TableauDashboard
	selected  bool
}

func (i tableauDashboardItem) Title() string {
	if i.dashboard.ViewName != "" {
		return i.dashboard.ViewName
	}
	return "Unnamed Dashboard"
}

func (i tableauDashboardItem) Description() string {
	var parts []string
	if i.dashboard.WorkbookName != "" {
		parts = append(parts, "Workbook: "+i.dashboard.WorkbookName)
	}
	if i.dashboard.ProjectName != "" {
		parts = append(parts, "Project: "+i.dashboard.ProjectName)
	}
	if len(parts) == 0 {
		return "No additional details"
	}
	return strings.Join(parts, " | ")
}

func (i tableauDashboardItem) FilterValue() string {
	return i.Title() + " " + i.dashboard.WorkbookName + " " + i.dashboard.ProjectName
}

// tableauDashboardModel is the Bubbletea model for dashboard selection.
type tableauDashboardModel struct {
	dashboards    []TableauDashboard
	list          list.Model
	delegate      customDelegate
	rightViewport viewport.Model
	selected      map[int]bool
	windowWidth   int
	windowHeight  int
	quitting      bool
	confirmed     bool
	err           error
	focusedPane   int
}

func (m *tableauDashboardModel) Init() tea.Cmd {
	return nil
}

func (m *tableauDashboardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case keyCtrlC, "q", "esc":
			m.quitting = true
			return m, tea.Quit
		case "tab":
			m.focusedPane = (m.focusedPane + 1) % 2
		case " ":
			if m.focusedPane == 0 {
				currentIndex := m.list.Index()
				if m.selected == nil {
					m.selected = make(map[int]bool)
				}
				m.selected[currentIndex] = !m.selected[currentIndex]
				m.delegate.selectedItems[currentIndex] = m.selected[currentIndex]
				m.list.SetDelegate(m.delegate)
				m.updateRightPanelContent()
			}
		case keyEnter:
			m.confirmed = true
			m.quitting = true
			return m, tea.Quit
		case "a":
			if m.selected == nil {
				m.selected = make(map[int]bool)
			}
			for i := range m.dashboards {
				m.selected[i] = true
				m.delegate.selectedItems[i] = true
			}
			m.list.SetDelegate(m.delegate)
			m.updateRightPanelContent()
		case "n":
			if m.selected == nil {
				m.selected = make(map[int]bool)
			}
			for i := range m.dashboards {
				m.selected[i] = false
				m.delegate.selectedItems[i] = false
			}
			m.list.SetDelegate(m.delegate)
			m.updateRightPanelContent()
		}

	case tea.WindowSizeMsg:
		m.windowWidth = msg.Width
		m.windowHeight = msg.Height

		leftWidth := m.windowWidth/2 - 4
		rightWidth := m.windowWidth - leftWidth - 8
		viewportHeight := m.windowHeight - 14

		if leftWidth < 30 {
			leftWidth = 30
		}
		if rightWidth < 40 {
			rightWidth = 40
		}
		if viewportHeight < 10 {
			viewportHeight = 10
		}

		m.list.SetSize(leftWidth, viewportHeight)

		if m.rightViewport.Width == 0 {
			m.rightViewport = viewport.New(rightWidth, viewportHeight)
			m.updateRightPanelContent()
		} else {
			m.rightViewport.Width = rightWidth
			m.rightViewport.Height = viewportHeight
			m.updateRightPanelContent()
		}
	}

	if m.focusedPane == 0 {
		m.list, cmd = m.list.Update(msg)
		cmds = append(cmds, cmd)
	}

	if m.focusedPane == 1 {
		m.rightViewport, cmd = m.rightViewport.Update(msg)
		cmds = append(cmds, cmd)
	}

	if msg, ok := msg.(tea.KeyMsg); ok {
		if msg.String() == "up" || msg.String() == "down" || msg.String() == "k" || msg.String() == "j" {
			m.updateRightPanelContent()
		}
	}

	return m, tea.Batch(cmds...)
}

func (m *tableauDashboardModel) updateRightPanelContent() {
	if m.rightViewport.Width == 0 {
		return
	}

	currentIndex := m.list.Index()
	if currentIndex >= len(m.dashboards) {
		m.rightViewport.SetContent(lipgloss.NewStyle().
			Foreground(lipgloss.Color(colorDarkGray)).
			Render("No dashboard selected"))
		return
	}

	dashboard := m.dashboards[currentIndex]
	var content strings.Builder

	sectionHeaderStyle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color(colorPurple))

	regularTextStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(colorLightGray))

	content.WriteString(sectionHeaderStyle.Render("Dashboard Details"))
	content.WriteString("\n\n")

	if dashboard.ViewName != "" {
		content.WriteString(sectionHeaderStyle.Render("Name: "))
		content.WriteString(regularTextStyle.Render(dashboard.ViewName))
		content.WriteString("\n")
	}

	if dashboard.ViewID != "" {
		content.WriteString(sectionHeaderStyle.Render("View ID: "))
		content.WriteString(regularTextStyle.Render(dashboard.ViewID))
		content.WriteString("\n")
	}

	if dashboard.WorkbookName != "" {
		content.WriteString(sectionHeaderStyle.Render("Workbook: "))
		content.WriteString(regularTextStyle.Render(dashboard.WorkbookName))
		content.WriteString("\n")
	}

	if dashboard.ProjectName != "" {
		content.WriteString(sectionHeaderStyle.Render("Project: "))
		content.WriteString(regularTextStyle.Render(dashboard.ProjectName))
		content.WriteString("\n")
	}

	if dashboard.OwnerName != "" {
		content.WriteString(sectionHeaderStyle.Render("Owner: "))
		content.WriteString(regularTextStyle.Render(dashboard.OwnerName))
		content.WriteString("\n")
	}

	if dashboard.UpdatedAt != "" {
		content.WriteString(sectionHeaderStyle.Render("Last Updated: "))
		content.WriteString(regularTextStyle.Render(dashboard.UpdatedAt))
		content.WriteString("\n")
	}

	if len(dashboard.Tags) > 0 {
		content.WriteString(sectionHeaderStyle.Render("Tags: "))
		content.WriteString(regularTextStyle.Render(strings.Join(dashboard.Tags, ", ")))
		content.WriteString("\n")
	}

	if dashboard.ContentURL != "" {
		content.WriteString("\n")
		content.WriteString(sectionHeaderStyle.Render("Content URL: "))
		content.WriteString(regularTextStyle.Render(dashboard.ContentURL))
		content.WriteString("\n")
	}

	m.rightViewport.SetContent(content.String())
}

func (m *tableauDashboardModel) View() string {
	if m.quitting {
		return ""
	}

	if m.err != nil {
		return fmt.Sprintf("Error: %v\n", m.err)
	}

	if len(m.dashboards) == 0 {
		return titleStyle.Render("No Tableau dashboards found.") + "\n"
	}

	if m.rightViewport.Width == 0 {
		return titleStyle.Render("Loading...") + "\n"
	}

	selectedCount := 0
	for _, selected := range m.selected {
		if selected {
			selectedCount++
		}
	}

	summaryText := fmt.Sprintf("Selected: %d/%d dashboards", selectedCount, len(m.dashboards))
	if selectedCount > 0 {
		summaryText += " ✓"
	}

	summary := lipgloss.NewStyle().
		Foreground(lipgloss.Color(colorGreen)).
		Bold(true).
		Render(summaryText)

	leftPanelTitle := "📊 Tableau Dashboards"
	if m.focusedPane == 0 {
		leftPanelTitle += " •"
	}

	leftTitle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color(colorBlue)).
		Padding(0, 1).
		Render(leftPanelTitle)

	leftBorderColor := colorGray
	rightBorderColor := colorGray

	switch m.focusedPane {
	case 0:
		leftBorderColor = colorBlue
	case 1:
		rightBorderColor = colorOrange
	}

	panelHeight := maxInt(m.list.Height()+4, m.rightViewport.Height+4)

	currentLeftPanelStyle := leftPanelStyle.
		BorderForeground(lipgloss.Color(leftBorderColor)).
		Width(m.list.Width() + 2).
		Height(panelHeight)

	currentRightPanelStyle := rightPanelStyle.
		BorderForeground(lipgloss.Color(rightBorderColor)).
		Width(m.rightViewport.Width + 2).
		Height(panelHeight)

	leftContent := lipgloss.JoinVertical(
		lipgloss.Left,
		leftTitle,
		"",
		m.list.View(),
	)

	rightContent := lipgloss.JoinVertical(
		lipgloss.Left,
		m.rightViewport.View(),
	)

	leftPane := currentLeftPanelStyle.Render(leftContent)
	rightPane := currentRightPanelStyle.Render(rightContent)

	content := lipgloss.JoinHorizontal(
		lipgloss.Top,
		leftPane,
		rightPane,
	)

	var statusParts []string
	statusParts = append(statusParts, "↑/↓/j/k: Navigate")
	statusParts = append(statusParts, "Tab: Switch Panes")
	statusParts = append(statusParts, "Space: Select")
	statusParts = append(statusParts, "a: Select All")
	statusParts = append(statusParts, "n: Select None")
	if m.focusedPane == 1 {
		statusParts = append(statusParts, "↑/↓: Scroll Details")
	}
	statusParts = append(statusParts, "Enter: Import")
	statusParts = append(statusParts, "q/Esc: Quit")

	statusText := strings.Join(statusParts, " • ")
	statusBar := statusBarStyle.
		Width(m.windowWidth).
		Render(statusText)

	usedHeight := 2 + 1 + 2 + panelHeight + 1
	remainingHeight := m.windowHeight - usedHeight
	if remainingHeight < 0 {
		remainingHeight = 0
	}

	fillerLines := make([]string, remainingHeight)
	for i := range remainingHeight {
		fillerLines[i] = ""
	}

	elements := make([]string, 0, 3+len(fillerLines)+1)
	elements = append(elements, summary, "", content)
	elements = append(elements, fillerLines...)
	elements = append(elements, statusBar)

	return lipgloss.JoinVertical(lipgloss.Left, elements...)
}
