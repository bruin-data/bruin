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

	if env.NamePrefix().IsZero() {
		return q, nil
	}

	if !hasRewritableName(a.Name, env.NamePrefix()) {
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

	return d.modifyWithConnection(ctx, env.NamePrefix(), connName, conn, a, q)
}

// ModifyWithConnection is Modify for operators that run the asset on a client other than the one
// the connection getter returns, such as an Athena asset routed to its own workgroup. The schema
// lookups go through conn, while the schema cache stays keyed by the connection name.
func (d *DevEnvQueryModifier) ModifyWithConnection(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, conn any, q *query.Query) (*query.Query, error) {
	env, ok := ctx.Value(config.EnvironmentContextKey).(*config.Environment)
	if !ok || env == nil || env.NamePrefix().IsZero() {
		return q, nil
	}

	if !hasRewritableName(a.Name, env.NamePrefix()) {
		return q, nil
	}

	connName, err := p.GetConnectionNameForAsset(a)
	if err != nil {
		return nil, err
	}

	return d.modifyWithConnection(ctx, env.NamePrefix(), connName, conn, a, q)
}

// hasRewritableName reports whether a dev run renames the asset: schema.table
// and catalog.schema.table names always, single-component names only with a
// table prefix.
func hasRewritableName(assetName string, prefix pipeline.NamePrefix) bool {
	switch strings.Count(assetName, ".") {
	case 0:
		return prefix.Table != ""
	case 1, 2:
		return true
	default:
		return false
	}
}

func (d *DevEnvQueryModifier) modifyWithConnection(ctx context.Context, prefix pipeline.NamePrefix, connName string, conn any, a *pipeline.Asset, q *query.Query) (*query.Query, error) {
	dbFetcherConn, ok := conn.(databaseSummaryFetcher)
	if !ok {
		return nil, fmt.Errorf("the asset type '%s' does not support developer environments, please create an issue if you'd like that", a.Type)
	}

	return d.rewrite(ctx, prefix, connName, dbFetcherConn, a.Name, d.resolveDialect(a, conn), q)
}

// ModifyForConnection rewrites a query run outside `bruin run`, such as
// `bruin query`, the same way Modify does: each schema.table reference is
// pointed at the prefixed table when that table exists. assetName is the
// prefixed name of the asset the query belongs to, or empty for an ad-hoc
// query; references to that asset's own table are renamed like in Modify.
func (d *DevEnvQueryModifier) ModifyForConnection(ctx context.Context, prefix pipeline.NamePrefix, connName string, conn any, assetName string, q *query.Query) (*query.Query, error) {
	if prefix.IsZero() {
		return q, nil
	}

	dbFetcherConn, ok := conn.(databaseSummaryFetcher)
	if !ok {
		return nil, fmt.Errorf("the connection '%s' does not support developer environments, please create an issue if you'd like that", connName)
	}

	return d.rewrite(ctx, prefix, connName, dbFetcherConn, assetName, d.resolveDialect(nil, conn), q)
}

type databaseSummaryFetcher interface {
	GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error)
}

// rewrite renames the tables used by q to their prefixed copies. assetName is
// the already-prefixed name of the asset that owns the query, or empty when
// there is none.
func (d *DevEnvQueryModifier) rewrite(ctx context.Context, prefix pipeline.NamePrefix, connName string, dbFetcherConn databaseSummaryFetcher, assetName, dialect string, q *query.Query) (*query.Query, error) {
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
		if _, ok := d.findTable(dbSummary, parts[0], prefix.Schema+parts[1], prefix.Table+parts[2]); ok {
			continue
		}
		devTable := PrefixedReference(d.Dialect, prefix, tableReference)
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
	maps.Copy(renameMapping, selfReferenceMapping(d.Dialect, assetName, prefix, usedTables))

	for _, tableReference := range usedTables {
		parts := strings.Split(tableReference, ".")

		switch len(parts) {
		case 2:
			// schema.table -> dev_schema.dev_table
			if devTable, ok := d.findTable(dbSummary, dbSummary.Name, prefix.Schema+parts[0], prefix.Table+parts[1]); ok {
				renameMapping[tableReference] = devTable
			}
		case 3:
			// database.schema.table -> database.dev_schema.dev_table
			database := parts[0]
			devTable, tableExists := d.findTable(dbSummary, database, prefix.Schema+parts[1], prefix.Table+parts[2])
			devTable = database + "." + devTable
			if !strings.EqualFold(database, dbSummary.Name) {
				if !tableExists {
					devTable = PrefixedReference(d.Dialect, prefix, tableReference)
				}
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
// prefixed name, e.g. "dev_mart.dev_events". Only references written exactly as
// the unprefixed name are renamed: whether MART.events and mart.events are the
// same table depends on the dialect and on quoting, which UsedTables does not
// report. Other tables are left as written, since whether their prefixed copies
// exist can only be checked on the database.
func RenameSelfReference(renamer TableRenamer, dialect, assetName string, prefix pipeline.NamePrefix, sql string) (string, error) {
	if _, ok := prefix.Strip(assetName); !ok {
		return sql, nil
	}

	usedTables, err := renamer.UsedTables(sql, dialect)
	if err != nil {
		return "", err
	}
	mapping := selfReferenceMapping(dialect, assetName, prefix, usedTables)
	// Renaming regenerates the SQL, so skip it when there is nothing to rename.
	if !slices.ContainsFunc(usedTables, func(table string) bool { _, ok := mapping[table]; return ok }) {
		return sql, nil
	}

	return renamer.RenameTables(sql, dialect, mapping)
}

// selfReferenceMapping maps the unprefixed name of an asset to its prefixed
// name, or returns nil when the name carries no prefixes or the query does not
// read the asset's table, e.g. when the name only refers to a CTE. RenameTables matches
// a single-component key against the table part of qualified references too,
// so a bare name is left out when the query also reads a qualified table with
// that name: `products` would otherwise turn `raw.products` into it as well.
func selfReferenceMapping(dialect, assetName string, prefix pipeline.NamePrefix, usedTables []string) map[string]string {
	original, ok := prefix.Strip(assetName)
	if !ok {
		return nil
	}
	if !slices.Contains(usedTables, original) {
		return nil
	}
	if !strings.Contains(original, ".") && slices.ContainsFunc(usedTables, func(table string) bool {
		return strings.HasSuffix(table, "."+original)
	}) {
		return nil
	}
	return map[string]string{original: PrefixedReference(dialect, prefix, original)}
}

// PrefixedReference returns the prefixed name for a table reference in a query.
// The query may quote the reference, and the quotes are kept when it is
// renamed, so the name has to be spelled the way the database stores it.
// Snowflake and Oracle store the unquoted names Bruin creates in uppercase: a
// part that the query spells in uppercase gets an uppercase prefix there, e.g.
// "RAW"."ORDERS" becomes "DEV_RAW"."ORDERS" and not "dev_RAW"."ORDERS".
func PrefixedReference(dialect string, prefix pipeline.NamePrefix, reference string) string {
	prefixed := prefix.Apply(reference)
	if !storesUppercase(dialect) {
		return prefixed
	}
	parts, original := strings.Split(prefixed, "."), strings.Split(reference, ".")
	for i := range parts {
		if original[i] == strings.ToUpper(original[i]) {
			parts[i] = strings.ToUpper(parts[i])
		}
	}
	return strings.Join(parts, ".")
}

// storesUppercase reports whether the platform stores unquoted names in uppercase.
func storesUppercase(dialect string) bool {
	return dialect == "snowflake" || dialect == "oracle"
}

// ignoresCase reports whether RAW.ORDERS and raw.orders normally name the same
// table on the platform. PostgreSQL is left out because it does depend on
// quoting there, and Bruin creates its tables with quoted names.
func ignoresCase(dialect string) bool {
	switch dialect {
	case "snowflake", "oracle", "spark", "databricks", "duckdb", "trino", "athena", "dremio", "vertica", "tsql", "synapse", "fabric":
		return true
	default:
		return false
	}
}

// findTable looks a table up in the database summary and returns its
// schema.table name as the database stores it, which may differ in case from
// the name asked for. An exact match wins over one that differs in case.
func (d *DevEnvQueryModifier) findTable(database *ansisql.DBDatabase, catalog, schema, table string) (string, bool) {
	// Some platforms list schemas with their catalog, e.g. "spark_catalog.raw".
	schemaNames := make([]string, 0, 2)
	if catalog == "" || strings.EqualFold(catalog, database.Name) {
		schemaNames = append(schemaNames, schema)
	}
	if catalog != "" {
		schemaNames = append(schemaNames, catalog+"."+schema)
	}
	for _, schemaName := range schemaNames {
		if database.TableExists(schemaName, table) {
			return schema + "." + table, true
		}
	}
	if !ignoresCase(d.Dialect) {
		return "", false
	}

	for _, schemaName := range schemaNames {
		for _, existingSchema := range database.Schemas {
			if !strings.EqualFold(existingSchema.Name, schemaName) {
				continue
			}
			for _, existingTable := range existingSchema.Tables {
				if strings.EqualFold(existingTable.Name, table) {
					storedSchema := existingSchema.Name[strings.LastIndex(existingSchema.Name, ".")+1:]
					return storedSchema + "." + existingTable.Name, true
				}
			}
		}
	}
	return "", false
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
	if storesUppercase(d.Dialect) {
		// The asset was just created with an unquoted name.
		assetSchema, assetTable = strings.ToUpper(assetSchema), strings.ToUpper(assetTable)
	}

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
