package starrocks

import (
	"context"
	"database/sql/driver"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
)

type Querier interface {
	RunQueryWithoutResult(ctx context.Context, query *query.Query) error
}

type Selector interface {
	Select(ctx context.Context, query *query.Query) ([][]interface{}, error)
	SelectWithSchema(ctx context.Context, queryObj *query.Query) (*query.QueryResult, error)
}

type DB interface {
	Querier
	Selector
}

// StarRocksConfig is the driver-level config the client depends on. It is
// implemented by the package-local Config (see config.go).
type StarRocksConfig interface {
	GetIngestrURI() string
	ToDBConnectionURI() (string, error)
}

type Client struct {
	conn   *sqlx.DB
	config StarRocksConfig
	mutex  sync.Mutex
}

func NewClient(c StarRocksConfig) (*Client, error) {
	return NewClientWithContext(context.Background(), c)
}

func NewClientWithContext(_ context.Context, c StarRocksConfig) (*Client, error) {
	return &Client{
		config: c,
		mutex:  sync.Mutex{},
	}, nil
}

func (c *Client) initializeDB(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.conn != nil {
		return nil
	}

	dsn, err := c.config.ToDBConnectionURI()
	if err != nil {
		return err
	}

	conn, err := sqlx.ConnectContext(ctx, "mysql", dsn)
	if err != nil {
		return errors.Wrap(err, "failed to connect to StarRocks")
	}

	c.conn = conn
	return nil
}

func (c *Client) GetIngestrURI() (string, error) {
	return c.config.GetIngestrURI(), nil
}

func (c *Client) RunQueryWithoutResult(ctx context.Context, query *query.Query) error {
	if err := c.initializeDB(ctx); err != nil {
		return err
	}

	_, err := c.conn.ExecContext(ctx, query.String())
	if err != nil {
		return errors.Wrap(err, "failed to execute query")
	}

	return nil
}

// RunQueryWithSessionVariables runs the query on a dedicated connection after
// running the given SET statements on it. The connection is closed instead of
// being returned to the pool afterwards, so the session variables never reach
// statements of other assets that share the pool.
func (c *Client) RunQueryWithSessionVariables(ctx context.Context, query *query.Query, setStatements []string) error {
	if err := c.initializeDB(ctx); err != nil {
		return err
	}

	conn, err := c.conn.Conn(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to acquire a StarRocks connection")
	}
	defer func() {
		// Returning driver.ErrBadConn makes database/sql discard the connection
		// rather than put it back into the pool with the modified session.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		_ = conn.Close()
	}()

	for _, statement := range setStatements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return errors.Wrapf(err, "failed to execute %q", statement)
		}
	}

	if _, err := conn.ExecContext(ctx, query.String()); err != nil {
		return errors.Wrap(err, "failed to execute query")
	}

	return nil
}

func (c *Client) Select(ctx context.Context, queryObj *query.Query) ([][]interface{}, error) {
	if err := c.initializeDB(ctx); err != nil {
		return nil, err
	}

	rows, err := c.conn.QueryContext(ctx, queryObj.String())
	if err != nil {
		return nil, errors.Wrap(err, "failed to execute query")
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get columns")
	}

	collectedRows := make([][]interface{}, 0)
	for rows.Next() {
		values := make([]interface{}, len(cols))
		scanArgs := make([]interface{}, len(cols))
		for i := range values {
			scanArgs[i] = &values[i]
		}

		if err := rows.Scan(scanArgs...); err != nil {
			return nil, errors.Wrap(err, "failed to scan row")
		}

		for i, v := range values {
			if b, ok := v.([]byte); ok {
				values[i] = string(b)
			}
		}

		collectedRows = append(collectedRows, values)
	}

	if err = rows.Err(); err != nil {
		return nil, errors.Wrap(err, "error during row iteration")
	}

	return collectedRows, nil
}

func (c *Client) SelectWithSchema(ctx context.Context, queryObj *query.Query) (*query.QueryResult, error) {
	if err := c.initializeDB(ctx); err != nil {
		return nil, err
	}

	rows, err := c.conn.QueryContext(ctx, queryObj.String())
	if err != nil {
		return nil, errors.New(strings.ReplaceAll(err.Error(), "\n", "  -  "))
	}
	defer rows.Close()

	result := &query.QueryResult{
		Columns: []string{},
		Rows:    [][]interface{}{},
	}

	cols, err := rows.Columns()
	if err != nil {
		return nil, errors.Wrap(err, "failed to retrieve column names")
	}
	result.Columns = cols

	for rows.Next() {
		row := make([]interface{}, len(cols))
		columnPointers := make([]interface{}, len(cols))
		for i := range row {
			columnPointers[i] = &row[i]
		}

		if err := rows.Scan(columnPointers...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		for i, v := range row {
			if b, ok := v.([]byte); ok {
				row[i] = string(b)
			}
		}

		result.Rows = append(result.Rows, row)
	}

	if rows.Err() != nil {
		return nil, fmt.Errorf("error occurred during row iteration: %w", rows.Err())
	}

	return result, nil
}

func (c *Client) Ping(ctx context.Context) error {
	q := query.Query{Query: "SELECT 1"}
	if err := c.RunQueryWithoutResult(ctx, &q); err != nil {
		return errors.Wrap(err, "failed to run test query on StarRocks connection")
	}

	return nil
}

func (c *Client) GetDatabaseSummary(ctx context.Context) (*ansisql.DBDatabase, error) {
	q := `
SELECT
    t.table_schema,
    t.table_name,
    t.table_type,
    v.view_definition,
    t.create_time,
    t.update_time,
    t.table_rows,
    t.data_length,
    t.table_comment
FROM
    information_schema.tables t
LEFT JOIN
    information_schema.views v ON t.table_schema = v.table_schema AND t.table_name = v.table_name
WHERE
    t.table_type IN ('BASE TABLE', 'VIEW')
    AND t.table_schema NOT IN ('information_schema', 'mysql')
ORDER BY t.table_schema, t.table_name;
`

	result, err := c.Select(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, fmt.Errorf("failed to query StarRocks information_schema: %w", err)
	}

	summary := &ansisql.DBDatabase{
		Name:    "starrocks",
		Schemas: []*ansisql.DBSchema{},
	}
	schemas := make(map[string]*ansisql.DBSchema)

	for _, row := range result {
		if len(row) < 4 {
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

		var viewDefinition string
		if row[3] != nil {
			if vd, ok := row[3].(string); ok {
				viewDefinition = vd
			}
		}

		var createdAt, lastModified *time.Time
		if len(row) > 4 && row[4] != nil {
			if t, ok := row[4].(time.Time); ok {
				createdAt = &t
			}
		}
		if len(row) > 5 && row[5] != nil {
			if t, ok := row[5].(time.Time); ok {
				lastModified = &t
			}
		}

		var rowCount *int64
		if len(row) > 6 && row[6] != nil {
			switch v := row[6].(type) {
			case int64:
				rowCount = &v
			case float64:
				rc := int64(v)
				rowCount = &rc
			case uint64:
				rc := int64(v) //nolint:gosec // G115: row counts fit int64 in metadata display.
				rowCount = &rc
			}
		}

		var sizeBytes *int64
		if len(row) > 7 && row[7] != nil {
			switch v := row[7].(type) {
			case int64:
				sizeBytes = &v
			case float64:
				sb := int64(v)
				sizeBytes = &sb
			case uint64:
				sb := int64(v) //nolint:gosec // G115: sizes fit int64 in metadata display.
				sizeBytes = &sb
			}
		}

		var tableComment string
		if len(row) > 8 && row[8] != nil {
			if c, ok := row[8].(string); ok {
				tableComment = c
			}
		}

		if _, exists := schemas[schemaName]; !exists {
			schemas[schemaName] = &ansisql.DBSchema{
				Name:   schemaName,
				Tables: []*ansisql.DBTable{},
			}
		}

		var dbTableType ansisql.DBTableType
		if tableType == "VIEW" {
			dbTableType = ansisql.DBTableTypeView
		} else {
			dbTableType = ansisql.DBTableTypeTable
		}

		schemas[schemaName].Tables = append(schemas[schemaName].Tables, &ansisql.DBTable{
			Name:           tableName,
			Type:           dbTableType,
			ViewDefinition: viewDefinition,
			Columns:        []*ansisql.DBColumn{},
			CreatedAt:      createdAt,
			LastModified:   lastModified,
			RowCount:       rowCount,
			SizeBytes:      sizeBytes,
			Description:    tableComment,
		})
	}

	for _, schema := range schemas {
		summary.Schemas = append(summary.Schemas, schema)
	}

	sort.Slice(summary.Schemas, func(i, j int) bool {
		return summary.Schemas[i].Name < summary.Schemas[j].Name
	})

	return summary, nil
}

func (c *Client) BuildTableExistsQuery(tableName string) (string, error) {
	tableComponents := strings.Split(tableName, ".")
	for _, component := range tableComponents {
		if component == "" {
			return "", fmt.Errorf("table name must be in format schema.table or table, '%s' given", tableName)
		}
	}

	switch len(tableComponents) {
	case 1:
		return "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = " + quoteStringLiteral(tableComponents[0]), nil
	case 2:
		return strings.TrimSpace(fmt.Sprintf(
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
			quoteStringLiteral(tableComponents[0]),
			quoteStringLiteral(tableComponents[1]),
		)), nil
	default:
		return "", fmt.Errorf("table name must be in format schema.table or table, '%s' given", tableName)
	}
}

// RelationExists reports whether a table or view named tableName exists, so an
// incremental asset can create its table on the first run. The materializer
// quotes each part of the name, so `table` resolves in the connection's
// default database and `database.table` as written, both in the session's
// catalog. Only default_catalog is checked, because the lookup reads its
// information_schema. Names are compared case-insensitively, which can only
// report more relations as existing.
func (c *Client) RelationExists(ctx context.Context, tableName string) (bool, error) {
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return false, fmt.Errorf("table name must be in format database.table or table, '%s' given", tableName)
	}
	for _, part := range parts {
		if !isPlainIdentifier(part) {
			return false, fmt.Errorf("cannot check whether table '%s' exists: only names made of letters, digits, '_', '-' and '$' are supported", tableName)
		}
	}

	schema := "DATABASE()"
	if len(parts) == 2 {
		schema = quoteStringLiteral(parts[0])
	}
	// Names are validated above, so the literals need no escaping. Placeholders
	// would need server-side prepared statements, which StarRocks may not support.
	q := "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER(" + quoteStringLiteral(parts[len(parts)-1]) + ") AND LOWER(table_schema) = LOWER(" + schema + ")"

	if err := c.initializeDB(ctx); err != nil {
		return false, err
	}

	// Both lookups run on one connection, so they see the same catalog.
	conn, err := c.conn.Connx(ctx)
	if err != nil {
		return false, errors.Wrapf(err, "failed to check whether table '%s' exists", tableName)
	}
	defer conn.Close()

	var catalog string
	if err := conn.QueryRowContext(ctx, "SELECT CATALOG()").Scan(&catalog); err != nil {
		return false, errors.Wrapf(err, "failed to check whether table '%s' exists", tableName)
	}
	if catalog != "default_catalog" {
		// The lookup only covers default_catalog. Reporting the table as existing
		// keeps the incremental load, without a warning on every run.
		return true, nil
	}

	var count int64
	if err := conn.QueryRowContext(ctx, q).Scan(&count); err != nil {
		return false, errors.Wrapf(err, "failed to check whether table '%s' exists", tableName)
	}

	return count > 0, nil
}

// isPlainIdentifier reports whether name only has characters that need no
// escaping in a string literal or a quoted identifier.
func isPlainIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if r != '_' && r != '-' && r != '$' && !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

func (c *Client) CreateSchemaIfNotExist(ctx context.Context, asset *pipeline.Asset) error {
	if asset == nil {
		return errors.New("asset cannot be nil")
	}

	nameParts := strings.Split(asset.Name, ".")
	if len(nameParts) < 2 {
		return nil
	}

	schemaName := strings.TrimSpace(nameParts[0])
	if schemaName == "" {
		return nil
	}

	return c.RunQueryWithoutResult(ctx, &query.Query{Query: "CREATE DATABASE IF NOT EXISTS " + quoteIdentifier(schemaName)})
}
