package athena

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go/service/athena/athenaiface"
	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/tablename"
	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
	drv "github.com/uber/athenadriver/go"
)

type DB struct {
	conn      *sqlx.DB
	config    *Config
	mutex     sync.Mutex
	wgClients map[string]*DB
	metadata  athenaiface.AthenaAPI // set by tests; else getTableMetadata builds one
}

func NewDB(c *Config) *DB {
	return &DB{
		config: c,
		mutex:  sync.Mutex{},
	}
}

// ForWorkgroup returns a cached DB bound to the given Athena workgroup, cloning the base config.
func (db *DB) ForWorkgroup(workgroup string) Client {
	wg := strings.TrimSpace(workgroup)
	if wg == "" || (db.config != nil && db.config.Workgroup == wg) {
		return db
	}
	db.mutex.Lock()
	defer db.mutex.Unlock()
	if db.wgClients == nil {
		db.wgClients = make(map[string]*DB)
	}
	if existing, ok := db.wgClients[wg]; ok {
		return existing
	}
	cfgCopy := *db.config
	cfgCopy.Workgroup = wg
	cloned := NewDB(&cfgCopy)
	db.wgClients[wg] = cloned
	return cloned
}

func (db *DB) GetResultsLocation() string {
	return db.config.OutputBucket
}

// GetEngine returns the connection's configured Athena engine ("trino", "duckdb", or "" when unset).
func (db *DB) GetEngine() string {
	if db.config == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(db.config.Engine))
}

func (db *DB) GetIngestrURI() (string, error) {
	if db.config.Endpoint != "" {
		if _, err := db.config.validateEndpoint(); err != nil {
			return "", err
		}
	}
	return db.config.GetIngestrURI(), nil
}

func (db *DB) RunQueryWithoutResult(ctx context.Context, query *query.Query) error {
	err := db.initializeDB(ctx)
	if err != nil {
		return err
	}
	_, err = db.Select(ctx, query)
	return err
}

func (db *DB) Select(ctx context.Context, query *query.Query) ([][]interface{}, error) {
	err := db.initializeDB(ctx)
	if err != nil {
		return nil, err
	}
	queryString := query.String()
	rows, err := db.conn.QueryContext(ctx, queryString)
	if err == nil {
		err = rows.Err()
	}

	if err != nil {
		errorMessage := err.Error()
		err = errors.New(strings.ReplaceAll(errorMessage, "\n", "  -  "))
	}

	if rows != nil {
		defer rows.Close()
	}

	if err != nil {
		return nil, err
	}

	var result [][]interface{}

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	for rows.Next() {
		columns := make([]interface{}, len(cols))
		columnPointers := make([]interface{}, len(cols))
		for i := range columns {
			columnPointers[i] = &columns[i]
		}

		// Scan the result into the column pointers...
		if err := rows.Scan(columnPointers...); err != nil {
			return nil, err
		}

		result = append(result, columns)
	}

	return result, err
}

func (db *DB) SelectWithSchema(ctx context.Context, queryObject *query.Query) (*query.QueryResult, error) {
	// Initialize the database connection
	err := db.initializeDB(ctx)
	if err != nil {
		return nil, err
	}

	// Prepare and execute the query
	queryString := queryObject.String()
	rows, err := db.conn.QueryContext(ctx, queryString)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()

	// Initialize the QueryResult struct
	result := &query.QueryResult{
		Columns:     []string{},
		Rows:        [][]interface{}{},
		ColumnTypes: []string{},
	}

	// Retrieve column names (schema)
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve column names: %w", err)
	}
	result.Columns = columns

	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve column types: %w", err)
	}
	typeStrings := make([]string, len(columnTypes))
	for i, ct := range columnTypes {
		typeStrings[i] = ct.DatabaseTypeName()
	}
	result.ColumnTypes = typeStrings

	// Fetch rows and add them to the result
	for rows.Next() {
		// Create a slice for column values
		columnValues := make([]interface{}, len(columns))
		columnPointers := make([]interface{}, len(columns))
		for i := range columnValues {
			columnPointers[i] = &columnValues[i]
		}

		// Scan the row into column pointers
		if err := rows.Scan(columnPointers...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		// Append the row to the result
		result.Rows = append(result.Rows, columnValues)
	}

	// Check for any row errors
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error occurred while reading rows: %w", err)
	}

	return result, nil
}

func (db *DB) initializeDB(ctx context.Context) error {
	db.mutex.Lock()
	defer db.mutex.Unlock()

	if db.conn != nil {
		return nil
	}

	if db.config.Endpoint != "" || strings.TrimSpace(db.config.OutputBucket) == "" {
		connector, err := newDirectConnector(db.config)
		if err != nil {
			if db.config.Endpoint != "" {
				return errors.Wrap(err, "failed to create Athena client for custom endpoint")
			}
			return errors.Wrap(err, "failed to create Athena client")
		}
		db.conn = sqlx.NewDb(sql.OpenDB(connector), drv.DriverName)
		return nil
	}

	athenaURI, err := db.config.ToDBConnectionURI()
	if err != nil {
		return errors.Wrap(err, "failed to create DSN for Athena")
	}

	if athenaURI == "" {
		return errors.New("failed to create DSN for Athena")
	}

	conn, err := sqlx.ConnectContext(ctx, drv.DriverName, athenaURI)
	if err != nil {
		return errors.Errorf("Failed to connect to Athena: %v", err)
	}

	db.conn = conn
	return nil
}

func (db *DB) Ping(ctx context.Context) error {
	q := query.Query{
		Query: "SELECT 1",
	}
	err := db.RunQueryWithoutResult(ctx, &q)
	if err != nil {
		return errors.Wrap(err, "failed to run test query on Athena connection")
	}

	return nil
}

func (db *DB) GetDatabases(ctx context.Context) ([]string, error) {
	q := `
SELECT DISTINCT table_schema
FROM information_schema.tables
WHERE table_schema NOT IN ('information_schema')
ORDER BY table_schema;
`

	result, err := db.Select(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, fmt.Errorf("failed to query Athena schemas: %w", err)
	}

	var databases []string
	for _, row := range result {
		if len(row) > 0 {
			if schemaName, ok := row[0].(string); ok {
				databases = append(databases, schemaName)
			}
		}
	}

	return databases, nil
}

func (db *DB) GetTables(ctx context.Context, databaseName string) ([]string, error) {
	if databaseName == "" {
		return nil, errors.New("database name cannot be empty")
	}

	q := fmt.Sprintf(`
SELECT table_name
FROM information_schema.tables
WHERE table_schema = %s
    AND table_type IN ('BASE TABLE', 'VIEW')
ORDER BY table_name;
`, quoteAthenaStringLiteral(databaseName))

	result, err := db.Select(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, fmt.Errorf("failed to query tables in schema '%s': %w", databaseName, err)
	}

	var tables []string
	for _, row := range result {
		if len(row) > 0 {
			if tableName, ok := row[0].(string); ok {
				tables = append(tables, tableName)
			}
		}
	}

	return tables, nil
}

func (db *DB) GetColumns(ctx context.Context, databaseName, tableName string) ([]*ansisql.DBColumn, error) {
	if databaseName == "" {
		return nil, errors.New("database name cannot be empty")
	}
	if tableName == "" {
		return nil, errors.New("table name cannot be empty")
	}

	q := fmt.Sprintf(`
SELECT 
    column_name,
    data_type,
    is_nullable
FROM information_schema.columns
WHERE table_schema = %s AND table_name = %s
ORDER BY ordinal_position;
`, quoteAthenaStringLiteral(databaseName), quoteAthenaStringLiteral(tableName))

	result, err := db.Select(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, fmt.Errorf("failed to query columns for table '%s.%s': %w", databaseName, tableName, err)
	}

	columns := make([]*ansisql.DBColumn, 0, len(result))
	for _, row := range result {
		if len(row) < 3 {
			continue
		}

		columnName, ok := row[0].(string)
		if !ok {
			continue
		}

		dataType, ok := row[1].(string)
		if !ok {
			continue
		}

		isNullableStr, ok := row[2].(string)
		if !ok {
			continue
		}

		column := &ansisql.DBColumn{
			Name:       columnName,
			Type:       dataType,
			Nullable:   strings.ToUpper(isNullableStr) == "YES",
			PrimaryKey: false,
			Unique:     false,
		}

		columns = append(columns, column)
	}

	return columns, nil
}

func (db *DB) GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error) {
	// Athena uses AWS Glue Data Catalog
	// We'll query INFORMATION_SCHEMA to get all schemas and tables with their types
	q := `
SELECT
    table_schema,
    table_name,
    table_type
FROM
    information_schema.tables
WHERE
    table_type IN ('BASE TABLE', 'VIEW')
    AND table_schema NOT IN ('information_schema')
ORDER BY table_schema, table_name;
`

	result, err := db.Select(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, fmt.Errorf("failed to query Athena information_schema: %w", err)
	}

	summary := &ansisql.DBDatabase{
		Name:    "athena", // Athena catalog
		Schemas: []*ansisql.DBSchema{},
	}
	schemas := make(map[string]*ansisql.DBSchema)

	for _, row := range result {
		if len(row) != 3 {
			continue
		}

		schemaName, ok := row[0].(string)
		if !ok {
			continue
		}
		tableName, ok := row[1].(string)
		if !ok {
			continue
		}
		tableType, ok := row[2].(string)
		if !ok {
			continue
		}

		// Create schema if it doesn't exist
		if _, exists := schemas[schemaName]; !exists {
			schema := &ansisql.DBSchema{
				Name:   schemaName,
				Tables: []*ansisql.DBTable{},
			}
			schemas[schemaName] = schema
		}

		// Determine table type
		var dbTableType ansisql.DBTableType
		if tableType == "VIEW" {
			dbTableType = ansisql.DBTableTypeView
		} else {
			dbTableType = ansisql.DBTableTypeTable
		}

		// Add table to schema
		// Note: Athena doesn't provide view definitions in INFORMATION_SCHEMA
		table := &ansisql.DBTable{
			Name:    tableName,
			Type:    dbTableType,
			Columns: []*ansisql.DBColumn{}, // Initialize empty columns array
		}
		schemas[schemaName].Tables = append(schemas[schemaName].Tables, table)
	}

	for _, schema := range schemas {
		summary.Schemas = append(summary.Schemas, schema)
	}

	// Sort schemas by name
	sort.Slice(summary.Schemas, func(i, j int) bool {
		return summary.Schemas[i].Name < summary.Schemas[j].Name
	})

	return summary, nil
}

func (db *DB) BuildTableExistsQuery(tableName string) (string, error) {
	cb, ok := tablename.For("athena")
	if !ok {
		return "", errors.New("athena table-name capability not found")
	}
	tn, err := cb.Parse(tableName, tablename.Defaults{Schema: db.config.Database})
	if err != nil {
		return "", err
	}

	infoSchema := "information_schema"
	if tn.Catalog != "" {
		infoSchema = quoteAthenaIdentifier(tn.Catalog) + ".information_schema"
	}

	query := fmt.Sprintf(
		"SELECT COUNT(*) FROM %s.tables WHERE table_schema = %s AND table_name = %s",
		infoSchema,
		quoteAthenaStringLiteral(tn.Schema),
		quoteAthenaStringLiteral(tn.Table),
	)

	return strings.TrimSpace(query), nil
}

// RelationExists reports whether a table or view named tableName exists, so an
// incremental asset can create its table on the first run. The materializer
// writes the name unquoted, so a one-part name lives in the connection's
// database, which the driver sends as the query's database and which defaults
// to "default", and a three-part name is catalog.database.table. The Glue Data
// Catalog stores names in lower case, so the name is looked up both as written
// and in lower case. A missing database leaves information_schema empty, which
// reports false.
func (db *DB) RelationExists(ctx context.Context, tableName string) (bool, error) {
	cb, ok := tablename.For("athena")
	if !ok {
		return false, errors.New("athena table-name capability not found")
	}
	database := db.config.Database
	if database == "" {
		database = drv.DefaultDBName
	}
	tn, err := cb.Parse(tableName, tablename.Defaults{Schema: database})
	if err != nil {
		return false, err
	}
	// A quoted name part would be looked up with its quotes as literal text and
	// never match, so it cannot be checked.
	if strings.ContainsAny(tableName, "\"`") {
		return false, fmt.Errorf("cannot check table '%s': quoted names are not supported", tableName)
	}

	infoSchema := "information_schema"
	if tn.Catalog != "" {
		infoSchema = quoteAthenaIdentifier(tn.Catalog) + ".information_schema"
	}

	// Equality filters let Athena look the table up in the catalog directly
	// instead of listing every table it holds.
	existsQuery := fmt.Sprintf(
		"SELECT COUNT(*) FROM %s.tables WHERE table_schema IN (%s, %s) AND table_name IN (%s, %s)",
		infoSchema,
		quoteAthenaStringLiteral(tn.Schema),
		quoteAthenaStringLiteral(strings.ToLower(tn.Schema)),
		quoteAthenaStringLiteral(tn.Table),
		quoteAthenaStringLiteral(strings.ToLower(tn.Table)),
	)
	result, err := db.Select(ctx, &query.Query{Query: existsQuery})
	if err != nil {
		return false, fmt.Errorf("failed to check whether table '%s' exists: %w", tableName, err)
	}

	count, err := helpers.CastResultToInteger(result, false)
	if err != nil {
		return false, fmt.Errorf("failed to check whether table '%s' exists: %w", tableName, err)
	}

	return count > 0, nil
}

func quoteAthenaStringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func quoteAthenaIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}
