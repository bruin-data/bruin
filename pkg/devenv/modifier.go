package devenv

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
)

type DevEnvQueryModifier struct {
	Dialect         string
	DialectForAsset func(*pipeline.Asset) string
	Conn            config.ConnectionGetter
	Parser          TableRenamer

	connSchemaCache     map[string]*ansisql.DBDatabase
	connSchemaCacheLock sync.Mutex
}

func (d *DevEnvQueryModifier) resolveDialect(a *pipeline.Asset, conn any) string {
	if a != nil && d.DialectForAsset != nil {
		if dialect := d.DialectForAsset(a); dialect != "" {
			return dialect
		}
	}
	if strings.EqualFold(d.Dialect, "athena") {
		if ep, ok := conn.(interface{ GetEngine() string }); ok && strings.EqualFold(strings.TrimSpace(ep.GetEngine()), "duckdb") {
			return "duckdb"
		}
	}
	return d.Dialect
}

// TableRenamer is the part of the SQL parser that dev environments use.
type TableRenamer interface {
	UsedTables(sql, dialect string) ([]string, error)
	RenameTables(sql, dialect string, tableMapping map[string]string) (string, error)
}

func (d *DevEnvQueryModifier) Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) (*query.Query, error) {
	var err error

	env, ok := ctx.Value(config.EnvironmentContextKey).(*config.Environment)
	if !ok || env == nil {
		return q, nil
	}

	if env.SchemaPrefix == "" {
		return q, nil
	}

	assetNameParts := strings.Split(a.Name, ".")
	if len(assetNameParts) != 2 && len(assetNameParts) != 3 {
		return q, nil
	}

	connName, err := p.GetConnectionNameForAsset(a)
	if err != nil {
		return nil, err
	}

	conn := d.Conn.GetConnection(connName)
	if conn == nil {
		return nil, config.NewConnectionNotFoundError(ctx, "", connName)
	}

	return d.modifyWithConnection(ctx, env.SchemaPrefix, connName, conn, a, q)
}

// ModifyWithConnection is Modify for operators that run the asset on a client other than the one
// the connection getter returns, such as an Athena asset routed to its own workgroup. The schema
// lookups go through conn, while the schema cache stays keyed by the connection name.
func (d *DevEnvQueryModifier) ModifyWithConnection(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, conn any, q *query.Query) (*query.Query, error) {
	env, ok := ctx.Value(config.EnvironmentContextKey).(*config.Environment)
	if !ok || env == nil || env.SchemaPrefix == "" {
		return q, nil
	}

	assetNameParts := strings.Split(a.Name, ".")
	if len(assetNameParts) != 2 && len(assetNameParts) != 3 {
		return q, nil
	}

	connName, err := p.GetConnectionNameForAsset(a)
	if err != nil {
		return nil, err
	}

	return d.modifyWithConnection(ctx, env.SchemaPrefix, connName, conn, a, q)
}

func (d *DevEnvQueryModifier) modifyWithConnection(ctx context.Context, schemaPrefix, connName string, conn any, a *pipeline.Asset, q *query.Query) (*query.Query, error) {
	dbFetcherConn, ok := conn.(databaseSummaryFetcher)
	if !ok {
		return nil, fmt.Errorf("the asset type '%s' does not support developer environments, please create an issue if you'd like that", a.Type)
	}

	return d.rewrite(ctx, schemaPrefix, connName, dbFetcherConn, a.Name, d.resolveDialect(a, conn), q)
}

// ModifyForConnection rewrites a query that does not belong to an asset, such as
// an ad-hoc `bruin query`, the same way Modify does: each schema.table reference
// is pointed at the prefixed schema when that table exists there.
func (d *DevEnvQueryModifier) ModifyForConnection(ctx context.Context, schemaPrefix, connName string, conn any, q *query.Query) (*query.Query, error) {
	if schemaPrefix == "" {
		return q, nil
	}

	dbFetcherConn, ok := conn.(databaseSummaryFetcher)
	if !ok {
		return nil, fmt.Errorf("the connection '%s' does not support developer environments, please create an issue if you'd like that", connName)
	}

	return d.rewrite(ctx, schemaPrefix, connName, dbFetcherConn, "", d.resolveDialect(nil, conn), q)
}

type databaseSummaryFetcher interface {
	GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error)
}

// rewrite renames the tables used by q to their prefixed copies. assetName is
// the already-prefixed name of the asset that owns the query, or empty when
// there is none.
func (d *DevEnvQueryModifier) rewrite(ctx context.Context, schemaPrefix, connName string, dbFetcherConn databaseSummaryFetcher, assetName, dialect string, q *query.Query) (*query.Query, error) {
	var err error
	var wg sync.WaitGroup
	var usedTables []string
	conn := any(dbFetcherConn)

	var usedTablesError error
	wg.Add(1)
	go func() {
		defer wg.Done()
		usedTables, usedTablesError = d.Parser.UsedTables(q.Query, dialect)
	}()

	var dbSummary *ansisql.DBDatabase
	var dbSummaryErr error

	d.connSchemaCacheLock.Lock()
	if d.connSchemaCache == nil {
		d.connSchemaCache = make(map[string]*ansisql.DBDatabase)
	}

	if dbSummary = d.connSchemaCache[connName]; dbSummary != nil {
		d.connSchemaCacheLock.Unlock()
	} else {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dbSummary, dbSummaryErr = dbFetcherConn.GetDatabaseSummary(ctx)
			if dbSummaryErr == nil && dbSummary != nil {
				d.connSchemaCache[connName] = dbSummary
			}
			d.connSchemaCacheLock.Unlock()
		}()
	}

	wg.Wait()
	if usedTablesError != nil {
		return nil, usedTablesError
	}

	if dbSummaryErr != nil {
		return nil, dbSummaryErr
	}
	if dbSummary == nil {
		return nil, fmt.Errorf("database summary for connection '%s' is unavailable", connName)
	}

	crossCatalogTables := make([]string, 0)
	seenCrossCatalogTables := make(map[string]bool)
	for _, tableReference := range usedTables {
		parts := strings.Split(tableReference, ".")
		if len(parts) != 3 || strings.EqualFold(parts[0], dbSummary.Name) {
			continue
		}
		devSchema := schemaPrefix + parts[1]
		if d.databaseSummaryTableExists(dbSummary, parts[0], devSchema, parts[2]) {
			continue
		}
		devTable := fmt.Sprintf("%s.%s.%s", parts[0], devSchema, parts[2])
		if !seenCrossCatalogTables[devTable] {
			crossCatalogTables = append(crossCatalogTables, devTable)
			seenCrossCatalogTables[devTable] = true
		}
	}

	var crossCatalogTableExists map[string]bool
	batchChecker, batchSupported := conn.(interface {
		TablesExist(ctx context.Context, tableNames []string) (map[string]bool, error)
	})
	if batchSupported && len(crossCatalogTables) > 0 {
		crossCatalogTableExists, err = batchChecker.TablesExist(ctx, crossCatalogTables)
		if err != nil {
			return nil, err
		}
	}

	renameMapping := map[string]string{}

	// we modify the asset names globally outside of this function.
	// this means if for some case the asset query queries itself, it would be cool if we handle that as well.
	// this conditional tries to do that.
	maps.Copy(renameMapping, selfReferenceMapping(assetName, schemaPrefix))

	for _, tableReference := range usedTables {
		parts := strings.Split(tableReference, ".")

		switch len(parts) {
		case 2:
			// schema.table -> dev_schema.table
			schema := parts[0]
			table := parts[1]
			devSchema := schemaPrefix + schema
			devTable := fmt.Sprintf("%s.%s", devSchema, table)

			if d.databaseSummaryTableExists(dbSummary, dbSummary.Name, devSchema, table) {
				renameMapping[tableReference] = devTable
			}
		case 3:
			// database.schema.table -> database.dev_schema.table
			database := parts[0]
			schema := parts[1]
			table := parts[2]

			devSchema := schemaPrefix + schema
			devTable := fmt.Sprintf("%s.%s.%s", database, devSchema, table)

			tableExists := d.databaseSummaryTableExists(dbSummary, database, devSchema, table)
			if !strings.EqualFold(database, dbSummary.Name) {
				if batchSupported {
					if batchResult, checked := crossCatalogTableExists[devTable]; checked {
						tableExists = batchResult
					}
				} else {
					tableExists, err = tableExistsInDatabase(ctx, conn, devTable)
					if err != nil {
						return nil, err
					}
				}
			}

			if tableExists {
				renameMapping[tableReference] = devTable
			}
		default:
			continue
		}
	}

	q.Query, err = d.Parser.RenameTables(q.Query, dialect, renameMapping)
	if err != nil {
		return nil, err
	}

	return q, nil
}

// RenameSelfReference points references to an asset's own table at its
// prefixed name, without connecting to the database. assetName is the already
// prefixed name, e.g. "dev_mart.events". Only references written exactly as the
// unprefixed name are renamed, the same rule Modify uses: whether MART.events
// and mart.events are the same table depends on the dialect and on quoting,
// which UsedTables does not report. Other tables are left as written, since
// whether their prefixed copies exist can only be checked on the database.
func RenameSelfReference(renamer TableRenamer, dialect, assetName, schemaPrefix, sql string) (string, error) {
	mapping := selfReferenceMapping(assetName, schemaPrefix)
	if len(mapping) == 0 {
		return sql, nil
	}

	usedTables, err := renamer.UsedTables(sql, dialect)
	if err != nil {
		return "", err
	}
	// Renaming regenerates the SQL, so skip it when there is nothing to rename.
	if !slices.ContainsFunc(usedTables, func(table string) bool { _, ok := mapping[table]; return ok }) {
		return sql, nil
	}

	return renamer.RenameTables(sql, dialect, mapping)
}

// selfReferenceMapping maps the unprefixed name of an asset to its prefixed
// name, or returns nil when the name has no prefixed schema.
func selfReferenceMapping(assetName, schemaPrefix string) map[string]string {
	original, ok := UnprefixedName(assetName, schemaPrefix)
	if !ok {
		return nil
	}
	return map[string]string{original: assetName}
}

// UnprefixedName returns the name an asset had before its schema was prefixed,
// e.g. "mart.table1" for "dev_mart.table1". It reports false when the name is not
// a schema.table or catalog.schema.table name with a prefixed schema.
func UnprefixedName(assetName, schemaPrefix string) (string, bool) {
	parts := strings.Split(assetName, ".")
	if schemaPrefix == "" || (len(parts) != 2 && len(parts) != 3) {
		return "", false
	}

	schemaIndex := len(parts) - 2
	if !strings.HasPrefix(parts[schemaIndex], schemaPrefix) {
		return "", false
	}
	parts[schemaIndex] = strings.TrimPrefix(parts[schemaIndex], schemaPrefix)
	return strings.Join(parts, "."), true
}

func (d *DevEnvQueryModifier) databaseSummaryTableExists(
	database *ansisql.DBDatabase,
	catalog,
	schema,
	table string,
) bool {
	useUnqualifiedSchema := catalog == "" || strings.EqualFold(catalog, database.Name)
	if useUnqualifiedSchema && database.TableExists(schema, table) {
		return true
	}
	if catalog != "" && database.TableExists(catalog+"."+schema, table) {
		return true
	}
	if !strings.EqualFold(d.Dialect, "spark") {
		return false
	}

	schemaNames := make([]string, 0, 2)
	if useUnqualifiedSchema {
		schemaNames = append(schemaNames, schema)
	}
	if catalog != "" {
		schemaNames = append(schemaNames, catalog+"."+schema)
	}
	for _, existingSchema := range database.Schemas {
		schemaMatches := false
		for _, schemaName := range schemaNames {
			if strings.EqualFold(existingSchema.Name, schemaName) {
				schemaMatches = true
				break
			}
		}
		if !schemaMatches {
			continue
		}
		for _, existingTable := range existingSchema.Tables {
			if strings.EqualFold(existingTable.Name, table) {
				return true
			}
		}
	}
	return false
}

func tableExistsInDatabase(ctx context.Context, conn any, tableName string) (bool, error) {
	if metadataChecker, ok := conn.(interface {
		TableExists(ctx context.Context, tableName string) (bool, error)
	}); ok {
		return metadataChecker.TableExists(ctx, tableName)
	}

	tableChecker, ok := conn.(ansisql.TableExistsChecker)
	if !ok {
		return false, nil
	}

	tableExistsQuery, err := tableChecker.BuildTableExistsQuery(tableName)
	if err != nil {
		return false, fmt.Errorf("failed to build existence check for developer environment table '%s': %w", tableName, err)
	}

	result, err := tableChecker.Select(ctx, &query.Query{Query: tableExistsQuery})
	if err != nil {
		return false, fmt.Errorf("failed to check developer environment table '%s': %w", tableName, err)
	}

	count, err := helpers.CastResultToInteger(result, true)
	if err != nil {
		return false, fmt.Errorf("failed to parse existence check for developer environment table '%s': %w", tableName, err)
	}

	return count > 0, nil
}

func (d *DevEnvQueryModifier) RegisterAssetForSchemaCache(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *query.Query) error {
	d.connSchemaCacheLock.Lock()
	defer d.connSchemaCacheLock.Unlock()

	if d.connSchemaCache == nil {
		d.connSchemaCache = make(map[string]*ansisql.DBDatabase)
	}

	connName, err := p.GetConnectionNameForAsset(a)
	if err != nil {
		return nil
	}

	summary, ok := d.connSchemaCache[connName]
	if !ok {
		return nil
	}

	assetNameParts := strings.Split(a.Name, ".")
	if len(assetNameParts) != 2 && len(assetNameParts) != 3 {
		return nil
	}

	assetCatalog := summary.Name
	if len(assetNameParts) == 3 {
		assetCatalog = assetNameParts[0]
	}
	assetSchemaName := assetNameParts[len(assetNameParts)-2]
	assetSchema := assetCatalog + "." + assetSchemaName
	if len(assetNameParts) == 2 || strings.EqualFold(assetCatalog, summary.Name) {
		assetSchema = databaseSummarySchemaName(summary, assetCatalog, assetSchemaName)
	}
	assetTable := assetNameParts[len(assetNameParts)-1]

	schemaIndex := -1
	for i, schema := range summary.Schemas {
		if !strings.EqualFold(schema.Name, assetSchema) {
			continue
		}

		schemaIndex = i
		for _, table := range schema.Tables {
			if strings.EqualFold(table.Name, assetTable) {
				return nil
			}
		}
	}

	if schemaIndex == -1 {
		summary.Schemas = append(summary.Schemas, &ansisql.DBSchema{
			Name:   assetSchema,
			Tables: []*ansisql.DBTable{},
		})
		schemaIndex = len(summary.Schemas) - 1
	}

	summary.Schemas[schemaIndex].Tables = append(summary.Schemas[schemaIndex].Tables, &ansisql.DBTable{
		Name: assetTable,
	})

	return nil
}

func databaseSummarySchemaName(database *ansisql.DBDatabase, catalog, schema string) string {
	qualifiedSchema := catalog + "." + schema
	for _, existingSchema := range database.Schemas {
		if strings.EqualFold(existingSchema.Name, schema) ||
			(catalog != "" && strings.EqualFold(existingSchema.Name, qualifiedSchema)) {
			return existingSchema.Name
		}
	}
	if catalog != "" {
		catalogPrefix := strings.ToLower(catalog) + "."
		for _, existingSchema := range database.Schemas {
			if strings.HasPrefix(strings.ToLower(existingSchema.Name), catalogPrefix) {
				return qualifiedSchema
			}
		}
	}
	return schema
}
