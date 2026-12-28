//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-adbc/go/adbc/drivermgr"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/user"
)

// EphemeralConnection uses the ADBC low-level API to query DuckDB directly,
// bypassing the database/sql adapter which doesn't support complex Arrow types
// (LIST, STRUCT, MAP). During a pipeline run, sessions share a cached database.
type EphemeralConnection struct {
	config DuckDBConfig
	lock   *databaseLock
}

func NewEphemeralConnection(c DuckDBConfig) (*EphemeralConnection, error) {
	c = unwrapConfig(c)
	ensure := EnsureADBCDriverInstalled
	if cfg, ok := c.(Config); ok && cfg.usesDuckDB2Driver() {
		ensure = EnsureQuackADBCDriverInstalled
	}
	if err := ensure(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to ensure ADBC driver is installed: %w", err)
	}

	lock := databaseLockFor(c.ToDBConnectionURI())
	if c.ToDBConnectionURI() == "" || c.ToDBConnectionURI() == ":memory:" {
		lock = &databaseLock{gate: &sync.RWMutex{}}
	}
	return &EphemeralConnection{
		config: c,
		lock:   lock,
	}, nil
}

type cachedDatabase struct {
	adbc.Database
	config DuckDBConfig
}

// TransactionConflictError identifies a transaction that can be retried after
// a competing writer completes. Bruin does not replay arbitrary SQL batches:
// statements before the failed transaction may already have committed.
type TransactionConflictError struct {
	Err error
}

func (e *TransactionConflictError) Error() string {
	return "retryable DuckDB transaction conflict; retry the failed transaction after the competing writer completes: " + e.Err.Error()
}

func (e *TransactionConflictError) Unwrap() error { return e.Err }

func transactionError(err error) error {
	if err != nil {
		message := strings.ToLower(err.Error())
		if strings.Contains(message, "transaction conflict") ||
			(strings.Contains(message, "transactioncontext") && strings.Contains(message, "conflict")) {
			return &TransactionConflictError{Err: err}
		}
	}
	return err
}

func (e *EphemeralConnection) canReuseDatabase() bool {
	cfg, ok := e.config.(Config)
	if !ok || !cfg.HasLakehouse() || cfg.Lakehouse.Format != config.LakehouseFormatDuckLake {
		return true
	}
	// Ingestr's ducklake:// URI does not identify our engine file. A local
	// catalog can retain a separate file lock, so do not cache that attachment.
	return cfg.Lakehouse.Catalog.Type != config.CatalogTypeDuckDB &&
		cfg.Lakehouse.Catalog.Type != config.CatalogTypeSQLite
}

var attachmentKeyword = regexp.MustCompile(`(?i)\b(attach|detach)\b`)

func hasAttachmentStatement(sqlStr string) (bool, error) {
	if !attachmentKeyword.MatchString(sqlStr) {
		return false, nil
	}
	// Tokenization distinguishes statements from comments, quoted identifiers,
	// and literals (including DuckDB's dollar-quoted and escaped strings).
	tokens, err := sqlengine.MustDialect("duckdb").Tokenize(sqlStr)
	if err != nil {
		return false, fmt.Errorf("failed to tokenize DuckDB query: %w", err)
	}
	statementStart := true
	for _, token := range tokens {
		if statementStart && (token.Type == sqlengine.TK_ATTACH || token.Type == sqlengine.TK_DETACH) {
			return true, nil
		}
		statementStart = token.Type == sqlengine.TK_SEMICOLON
	}
	return false, nil
}

// openADBC leases a fresh session. Cleanup releases the session before allowing
// an external process or run cleanup to close the database.
//
//nolint:ireturn
func (e *EphemeralConnection) openADBC(ctx context.Context, sqlStr string) (adbc.Connection, func(), error) {
	if cfg, ok := e.config.(Config); ok && cfg.HasQuack() {
		// A Quack attachment interrupts its running query when another starts,
		// so sessions cannot share one. The local side is in-memory, so each
		// session gets its own attachment and needs no lock.
		adb, conn, err := e.createADBC(ctx)
		if err != nil {
			return nil, nil, err
		}
		return conn, func() {
			conn.Close()
			adb.Close()
		}, nil
	}

	scope := connectionReuse(ctx)
	reuse := scope != nil && e.canReuseDatabase()
	// A subprocess cannot access this process's in-memory database, so those
	// engines need no handoff (and must not lose their data during a script).
	path := e.config.ToDBConnectionURI()
	inMemory := path == "" || path == ":memory:"
	if reuse {
		attachment, err := hasAttachmentStatement(sqlStr)
		if err != nil {
			return nil, nil, err
		}
		reuse = !attachment
	}
	if reuse {
		if !scope.register(e.lock) {
			return nil, nil, context.Canceled
		}
		for {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			e.lock.RLock()
			e.lock.gate.RLock()
			if err := ctx.Err(); err != nil {
				e.lock.gate.RUnlock()
				e.lock.RUnlock()
				return nil, nil, err
			}
			if !inMemory && activeScripts.Load() > 0 {
				e.lock.gate.RUnlock()
				e.lock.RUnlock()
				break
			}
			db, ok := e.lock.database.(*cachedDatabase)
			if ok && reflect.DeepEqual(db.config, e.config) {
				conn, err := db.Open(ctx)
				if err == nil {
					// Attachments and secrets are database-wide, but USE and
					// TimeZone are session-local and must be applied on each fresh session.
					err = e.setupSessionADBC(ctx, conn)
				}
				if err != nil {
					if conn != nil {
						conn.Close()
					}
					e.lock.gate.RUnlock()
					e.lock.RUnlock()
					return nil, nil, err
				}
				return conn, func() {
					conn.Close()
					e.lock.gate.RUnlock()
					e.lock.RUnlock()
				}, nil
			}
			e.lock.gate.RUnlock()
			e.lock.RUnlock()

			e.lock.Lock()
			e.lock.gate.RLock()
			if err := ctx.Err(); err != nil {
				e.lock.gate.RUnlock()
				e.lock.Unlock()
				return nil, nil, err
			}
			if !inMemory && activeScripts.Load() > 0 {
				e.lock.gate.RUnlock()
				e.lock.Unlock()
				break
			}
			// Another worker may have initialized the database while we
			// waited. Different configurations must never share an engine.
			db, ok = e.lock.database.(*cachedDatabase)
			if !ok || !reflect.DeepEqual(db.config, e.config) {
				e.lock.closeDatabase()
				adb, conn, err := e.createADBC(ctx)
				if err != nil {
					e.lock.gate.RUnlock()
					e.lock.Unlock()
					return nil, nil, err
				}
				conn.Close()
				e.lock.database = &cachedDatabase{Database: adb, config: e.config}
			}
			e.lock.gate.RUnlock()
			e.lock.Unlock()
		}
	}

	e.lock.Lock()
	if err := ctx.Err(); err != nil {
		e.lock.Unlock()
		return nil, nil, err
	}
	e.lock.gate.RLock()
	e.lock.closeDatabase()
	e.lock.gate.RUnlock()
	adb, conn, err := e.createADBC(ctx)
	if err != nil {
		e.lock.Unlock()
		return nil, nil, err
	}
	return conn, func() {
		conn.Close()
		adb.Close()
		e.lock.Unlock()
	}, nil
}

// createADBC creates an ADBC database and connection, including lakehouse and
// Quack setup. The caller must close both the connection and database when done.
//
//nolint:ireturn
func (e *EphemeralConnection) createADBC(ctx context.Context) (adbc.Database, adbc.Connection, error) {
	opts := e.databaseOptions()
	driverPath, err := e.driverPath()
	if err != nil {
		return nil, nil, err
	}
	opts["driver"] = driverPath

	var drv drivermgr.Driver
	adb, err := drv.NewDatabase(opts)
	if err != nil {
		// DuckDB does not say which option it rejected, so list every one the user set.
		if cfg, ok := e.config.(Config); ok {
			if resourceOpts := cfg.resourceOptions(); len(resourceOpts) > 0 {
				var b strings.Builder
				b.WriteString("DuckDB rejected a setting on this connection but did not say which one. " +
					"One of these values in the connection config is invalid:\n")
				for _, name := range slices.Sorted(maps.Keys(resourceOpts)) {
					fmt.Fprintf(&b, "  %s: %s\n", name, resourceOpts[name])
				}
				b.WriteString("Sizes take a number and a unit such as \"4GB\" or \"512MiB\", and threads must be a positive integer. " +
					"See https://duckdb.org/docs/stable/configuration/overview for accepted values.\n")
				return nil, nil, fmt.Errorf("%sDuckDB error: %w", b.String(), err)
			}
		}
		return nil, nil, fmt.Errorf("failed to create ADBC database: %w", err)
	}

	conn, err := adb.Open(ctx)
	if err != nil {
		adb.Close()
		return nil, nil, fmt.Errorf("failed to open ADBC connection: %w", err)
	}

	if err := e.setupLakehouseADBC(ctx, conn); err != nil {
		conn.Close()
		adb.Close()
		return nil, nil, err
	}

	if err := e.setupQuackADBC(ctx, conn); err != nil {
		conn.Close()
		adb.Close()
		return nil, nil, err
	}

	if err := e.applyTimeZoneADBC(ctx, conn); err != nil {
		conn.Close()
		adb.Close()
		return nil, nil, err
	}

	return adb, conn, nil
}

func (e *EphemeralConnection) setupSessionADBC(ctx context.Context, conn adbc.Connection) error {
	cfg, ok := e.config.(Config)
	if !ok {
		return nil
	}
	if cfg.HasLakehouse() {
		if err := execADBCStatement(ctx, conn, "USE "+cfg.GetLakehouseAlias()); err != nil {
			return err
		}
	}
	return e.applyTimeZoneADBC(ctx, conn)
}

func (e *EphemeralConnection) applyTimeZoneADBC(ctx context.Context, conn adbc.Connection) error {
	cfg, ok := e.config.(Config)
	if !ok || cfg.TimeZone == "" {
		return nil
	}
	if err := execADBCStatement(ctx, conn, "SET TimeZone = "+quoteSQLStringLiteral(cfg.TimeZone)); err != nil {
		return fmt.Errorf("failed to set DuckDB TimeZone %q: %w", cfg.TimeZone, err)
	}
	return nil
}

// driverPath returns the manifest for the driver this connection needs: Quack
// connections and DuckDB 2.0 files use the 2.0 driver, everything else the default one.
func (e *EphemeralConnection) driverPath() (string, error) {
	if cfg, ok := e.config.(Config); ok && cfg.usesDuckDB2Driver() {
		dir, err := QuackADBCDriverDir()
		if err != nil {
			return "", err
		}
		return quackDriverPath(dir), nil
	}
	return user.ADBCDriverPath(dbcDriverName)
}

func (e *EphemeralConnection) setupQuackADBC(ctx context.Context, conn adbc.Connection) error {
	cfg, ok := e.config.(Config)
	if !ok || !cfg.HasQuack() {
		return nil
	}

	if !quackExtensionInstalled(ctx, conn) {
		_, _ = fmt.Fprintln(installOutput(ctx), "Installing the DuckDB quack extension...")
	}

	for _, sqlStr := range cfg.quackAttachStatements() {
		if err := execADBCStatement(ctx, conn, sqlStr); err != nil {
			// DuckDB errors can echo the statement, which carries the token as a
			// quoted SQL literal.
			msg := mask.New([]string{cfg.Token}).Mask(err.Error())
			return fmt.Errorf("failed to connect to Quack server at %s: %s", cfg.quackHost(), msg)
		}
	}
	return nil
}

func (e *EphemeralConnection) setupLakehouseADBC(ctx context.Context, conn adbc.Connection) error {
	cfg, ok := e.config.(Config)
	if !ok || !cfg.HasLakehouse() {
		return nil
	}

	attacher := NewLakehouseAttacher()
	if err := ValidateLakehouseConfig(cfg.Lakehouse); err != nil {
		return fmt.Errorf("invalid lakehouse config: %w", err)
	}

	statements, err := attacher.GenerateAttachStatements(cfg.Lakehouse, cfg.GetLakehouseAlias())
	if err != nil {
		return fmt.Errorf("failed to generate lakehouse statements: %w", err)
	}

	for _, sqlStr := range statements {
		if err := execADBCStatement(ctx, conn, sqlStr); err != nil {
			return fmt.Errorf("failed to execute lakehouse statement: %w", err)
		}
	}
	return nil
}

// quackExtensionInstalled reports whether the quack extension is already on
// disk; on any error it reports true, since the message is only informational.
func quackExtensionInstalled(ctx context.Context, conn adbc.Connection) bool {
	stmt, err := conn.NewStatement()
	if err != nil {
		return true
	}
	defer stmt.Close()

	if err := stmt.SetSqlQuery("SELECT count(*) FROM duckdb_extensions() WHERE extension_name = 'quack' AND installed"); err != nil {
		return true
	}
	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return true
	}
	defer reader.Release()

	rows, err := bufferArrowReader(reader)
	if err != nil || len(rows.data) == 0 || len(rows.data[0]) == 0 {
		return true
	}
	return fmt.Sprint(rows.data[0][0]) != "0"
}

func execADBCStatement(ctx context.Context, conn adbc.Connection, sqlStr string) error {
	stmt, err := conn.NewStatement()
	if err != nil {
		return err
	}
	defer stmt.Close()

	if err := stmt.SetSqlQuery(sqlStr); err != nil {
		return err
	}

	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return err
	}
	if reader != nil {
		reader.Release()
	}
	return nil
}

//nolint:ireturn
func (e *EphemeralConnection) QueryContext(ctx context.Context, queryStr string, args ...any) (Rows, error) {
	conn, cleanup, err := e.openADBC(ctx, queryStr)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	return queryADBC(ctx, conn, queryStr, args...)
}

// QueryContextWithSetup runs setup statements (an asset's SessionPreamble, e.g. ATTACH)
// and then the query on one session, so the query can use what the setup attached or set.
//
//nolint:ireturn
func (e *EphemeralConnection) QueryContextWithSetup(ctx context.Context, setup, queryStr string, args ...any) (Rows, error) {
	// Pass the setup too, so an ATTACH in it gets a per-operation instance.
	conn, cleanup, err := e.openADBC(ctx, setup+"\n"+queryStr)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	statements, err := splitStatements(setup)
	if err != nil {
		return nil, err
	}
	for _, statement := range statements {
		if err := execADBCStatement(ctx, conn, statement); err != nil {
			return nil, transactionError(err)
		}
	}

	return queryADBC(ctx, conn, queryStr, args...)
}

//nolint:ireturn
func queryADBC(ctx context.Context, conn adbc.Connection, queryStr string, args ...any) (Rows, error) {
	stmt, err := conn.NewStatement()
	if err != nil {
		return nil, err
	}
	defer stmt.Close()

	if err := stmt.SetSqlQuery(inlineQueryArgs(queryStr, args)); err != nil {
		return nil, transactionError(err)
	}

	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return nil, transactionError(err)
	}
	if reader == nil {
		return &bufferedRows{
			columns:     []string{},
			columnTypes: []*ColumnType{},
			index:       -1,
		}, nil
	}
	defer reader.Release()

	return bufferArrowReader(reader)
}

// QueryStreamContext reads record batches lazily instead of buffering them; the database stays locked until the rows are closed.
//
//nolint:ireturn
func (e *EphemeralConnection) QueryStreamContext(ctx context.Context, queryStr string, args ...any) (Rows, error) {
	conn, cleanup, err := e.openADBC(ctx, queryStr)
	if err != nil {
		return nil, err
	}

	stmt, err := conn.NewStatement()
	if err != nil {
		cleanup()
		return nil, err
	}
	release := func() {
		_ = stmt.Close()
		cleanup()
	}

	if err := stmt.SetSqlQuery(inlineQueryArgs(queryStr, args)); err != nil {
		release()
		return nil, transactionError(err)
	}

	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		release()
		return nil, transactionError(err)
	}
	if reader == nil {
		release()
		return &bufferedRows{
			columns:     []string{},
			columnTypes: []*ColumnType{},
			index:       -1,
		}, nil
	}

	cols, colTypes := arrowSchemaColumns(reader.Schema())
	return &arrowStreamRows{
		reader:      reader,
		columns:     cols,
		columnTypes: colTypes,
		release:     release,
	}, nil
}

func (e *EphemeralConnection) ExecContext(ctx context.Context, sqlStr string, arguments ...any) (sql.Result, error) {
	conn, cleanup, err := e.openADBC(ctx, sqlStr)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// DuckDB points errors in a multi-statement script at the wrong line, so run the
	// statements one by one on this session, which keeps their transactions intact.
	sqlStr = inlineQueryArgs(sqlStr, arguments)
	statements, err := splitStatements(sqlStr)
	if err != nil || len(statements) < 2 {
		statements = []string{sqlStr}
	}
	for _, statement := range statements {
		if err := execADBCStatement(ctx, conn, statement); err != nil {
			return nil, transactionError(err)
		}
	}

	return driver.RowsAffected(0), nil
}

//nolint:ireturn
func (e *EphemeralConnection) QueryRowContext(ctx context.Context, queryStr string, args ...any) Row {
	conn, cleanup, err := e.openADBC(ctx, queryStr)
	if err != nil {
		return &errorRow{err: err}
	}
	defer cleanup()

	stmt, err := conn.NewStatement()
	if err != nil {
		return &errorRow{err: err}
	}
	defer stmt.Close()

	if err := stmt.SetSqlQuery(inlineQueryArgs(queryStr, args)); err != nil {
		return &errorRow{err: transactionError(err)}
	}

	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return &errorRow{err: transactionError(err)}
	}
	if reader == nil {
		return &errorRow{err: sql.ErrNoRows}
	}
	defer reader.Release()

	buffered, err := bufferArrowReader(reader)
	if err != nil {
		return &errorRow{err: err}
	}

	return &bufferedRow{rows: buffered}
}

// bufferArrowReader reads all records from an Arrow RecordReader into memory.
func bufferArrowReader(reader array.RecordReader) (*bufferedRows, error) {
	cols, colTypes := arrowSchemaColumns(reader.Schema())

	var data [][]any
	for reader.Next() {
		record := reader.RecordBatch()
		for i := range int(record.NumRows()) {
			data = append(data, arrowRowValues(record, i))
		}
	}

	if err := reader.Err(); err != nil {
		return nil, err
	}

	return &bufferedRows{
		columns:     cols,
		columnTypes: colTypes,
		data:        data,
		index:       -1,
	}, nil
}

func arrowSchemaColumns(schema *arrow.Schema) ([]string, []*ColumnType) {
	cols := make([]string, schema.NumFields())
	colTypes := make([]*ColumnType, schema.NumFields())
	for i, field := range schema.Fields() {
		cols[i] = field.Name
		colTypes[i] = arrowFieldToColumnType(field)
	}
	return cols, colTypes
}

func arrowRowValues(record arrow.RecordBatch, i int) []any {
	row := make([]any, record.NumCols())
	for j := range row {
		col := record.Column(j)
		if !col.IsNull(i) {
			row[j] = extractArrowValue(col, i)
		}
	}
	return row
}

// extractArrowValue extracts a native Go value from an Arrow array at position i.
// Scalar types are returned as their natural Go equivalents.
// Complex types (LIST, STRUCT, MAP) are returned as their string representation,
// which is the key advantage over the database/sql adapter that cannot handle these types.
func extractArrowValue(col arrow.Array, i int) any {
	switch arr := col.(type) {
	case *array.Boolean:
		return arr.Value(i)
	case *array.Int8:
		return int64(arr.Value(i))
	case *array.Int16:
		return int64(arr.Value(i))
	case *array.Int32:
		return int64(arr.Value(i))
	case *array.Int64:
		return arr.Value(i)
	case *array.Uint8:
		return int64(arr.Value(i))
	case *array.Uint16:
		return int64(arr.Value(i))
	case *array.Uint32:
		return int64(arr.Value(i))
	case *array.Uint64:
		v := arr.Value(i)
		if v <= math.MaxInt64 {
			return int64(v)
		}
		return v
	case *array.Float32:
		return float64(arr.Value(i))
	case *array.Float64:
		return arr.Value(i)
	case *array.String:
		return copyString(arr.Value(i))
	case *array.LargeString:
		return copyString(arr.Value(i))
	case *array.Binary:
		v := arr.Value(i)
		cp := make([]byte, len(v))
		copy(cp, v)
		return cp
	case *array.LargeBinary:
		v := arr.Value(i)
		cp := make([]byte, len(v))
		copy(cp, v)
		return cp
	case *array.Date32:
		return arr.Value(i).ToTime()
	case *array.Date64:
		return arr.Value(i).ToTime()
	case *array.Time32:
		return arr.Value(i).ToTime(arr.DataType().(*arrow.Time32Type).Unit)
	case *array.Time64:
		return arr.Value(i).ToTime(arr.DataType().(*arrow.Time64Type).Unit)
	case *array.Timestamp:
		return arr.Value(i).ToTime(arr.DataType().(*arrow.TimestampType).Unit)
	case *array.Decimal128:
		return arr.Value(i)
	case *array.List:
		start, end := arr.ValueOffsets(i)
		vals := make([]any, end-start)
		inner := arr.ListValues()
		for k := start; k < end; k++ {
			if inner.IsNull(int(k)) {
				vals[k-start] = nil
			} else {
				vals[k-start] = extractArrowValue(inner, int(k))
			}
		}
		return vals
	case *array.Struct:
		m := make(map[string]any, arr.NumField())
		dt := arr.DataType().(*arrow.StructType)
		for k := range arr.NumField() {
			field := arr.Field(k)
			if field.IsNull(i) {
				m[dt.Field(k).Name] = nil
			} else {
				m[dt.Field(k).Name] = extractArrowValue(field, i)
			}
		}
		return m
	case *array.Map:
		keys := arr.Keys()
		items := arr.Items()
		start, end := arr.ValueOffsets(i)
		m := make(map[string]any, end-start)
		for k := start; k < end; k++ {
			key := fmt.Sprintf("%v", extractArrowValue(keys, int(k)))
			if items.IsNull(int(k)) {
				m[key] = nil
			} else {
				m[key] = extractArrowValue(items, int(k))
			}
		}
		return m
	default:
		// Any remaining unhandled types are returned as their string representation.
		return copyString(col.ValueStr(i))
	}
}

// arrowFieldToColumnType converts an Arrow schema field to a ColumnType.
func arrowFieldToColumnType(field arrow.Field) *ColumnType {
	ct := &ColumnType{
		name:         field.Name,
		databaseType: normalizeTypeName(field.Type.String()),
	}
	if dt, ok := field.Type.(*arrow.Decimal128Type); ok {
		ct.precision = int64(dt.Precision)
		ct.scale = int64(dt.Scale)
		ct.hasDecimalInfo = true
	}
	return ct
}

// inlineQueryArgs substitutes positional ? parameters with their escaped values.
// This is used for internal queries (e.g. information_schema lookups) where
// parameters are controlled by Bruin, not user input.
func inlineQueryArgs(queryStr string, args []any) string {
	if len(args) == 0 {
		return queryStr
	}
	parts := strings.SplitN(queryStr, "?", len(args)+1)
	if len(parts) < len(args)+1 {
		return queryStr
	}
	var b strings.Builder
	for i, arg := range args {
		b.WriteString(parts[i])
		switch v := arg.(type) {
		case string:
			b.WriteString("'" + strings.ReplaceAll(v, "'", "''") + "'")
		default:
			fmt.Fprintf(&b, "%v", v)
		}
	}
	b.WriteString(parts[len(args)])
	return b.String()
}

// bufferedRows holds rows data in memory and implements the Rows interface.
type bufferedRows struct {
	columns     []string
	columnTypes []*ColumnType
	data        [][]any
	index       int
	err         error
}

func (r *bufferedRows) Close() error {
	return nil
}

func (r *bufferedRows) Columns() ([]string, error) {
	return r.columns, nil
}

func (r *bufferedRows) ColumnTypes() ([]*ColumnType, error) {
	return r.columnTypes, nil
}

func (r *bufferedRows) Err() error {
	return r.err
}

func (r *bufferedRows) Next() bool {
	r.index++
	return r.index < len(r.data)
}

func (r *bufferedRows) Scan(dest ...any) error {
	if r.index < 0 || r.index >= len(r.data) {
		return sql.ErrNoRows
	}
	return scanRow(r.data[r.index], dest)
}

func scanRow(row []any, dest []any) error {
	if len(dest) != len(row) {
		return fmt.Errorf("sql: expected %d destination arguments in Scan, got %d", len(row), len(dest))
	}
	for i, v := range row {
		if err := convertAssign(dest[i], v); err != nil {
			return err
		}
	}
	return nil
}

// arrowStreamRows reads rows from an Arrow RecordReader one batch at a time.
type arrowStreamRows struct {
	reader      array.RecordReader
	columns     []string
	columnTypes []*ColumnType
	record      arrow.RecordBatch
	row         int
	release     func()
	closed      bool
}

func (r *arrowStreamRows) Close() error {
	if !r.closed {
		r.closed = true
		r.record = nil
		r.reader.Release()
		r.release()
	}
	return nil
}

func (r *arrowStreamRows) Columns() ([]string, error) {
	return r.columns, nil
}

func (r *arrowStreamRows) ColumnTypes() ([]*ColumnType, error) {
	return r.columnTypes, nil
}

func (r *arrowStreamRows) Err() error {
	return r.reader.Err()
}

func (r *arrowStreamRows) Next() bool {
	if r.closed {
		return false
	}
	if r.record != nil {
		r.row++
		if int64(r.row) < r.record.NumRows() {
			return true
		}
	}
	// The reader owns each batch and releases it on the next call, so only one batch is held at a time.
	for r.reader.Next() {
		r.record = r.reader.RecordBatch()
		r.row = 0
		if r.record.NumRows() > 0 {
			return true
		}
	}
	r.record = nil
	return false
}

func (r *arrowStreamRows) Scan(dest ...any) error {
	if r.record == nil {
		return sql.ErrNoRows
	}
	return scanRow(arrowRowValues(r.record, r.row), dest)
}

// bufferedRow wraps bufferedRows to implement the Row interface.
type bufferedRow struct {
	rows    *bufferedRows
	scanned bool
}

func (r *bufferedRow) Scan(dest ...any) error {
	if r.scanned {
		return sql.ErrNoRows
	}
	r.scanned = true

	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	return r.rows.Scan(dest...)
}

func (r *bufferedRow) Err() error {
	return r.rows.Err()
}

type errorRow struct {
	err error
}

func (r *errorRow) Scan(_ ...any) error {
	return r.err
}

func (r *errorRow) Err() error {
	return r.err
}

// convertAssign copies src to dest, handling pointer destinations.
// Uses reflection as a fallback for types not explicitly handled.
func convertAssign(dest, src any) error {
	switch d := dest.(type) {
	case *any:
		*d = src
		return nil
	case *string:
		if src == nil {
			*d = ""
		} else if s, ok := src.(string); ok {
			*d = s
		} else {
			*d = fmt.Sprintf("%v", src)
		}
		return nil
	case *int:
		if src == nil {
			*d = 0
		} else if i, ok := src.(int64); ok {
			*d = int(i)
		} else if i, ok := src.(int); ok {
			*d = i
		} else if u, ok := src.(uint64); ok {
			if u > math.MaxInt {
				return fmt.Errorf("cannot assign uint64(%d) to *int: value overflows int", u)
			}
			*d = int(u)
		}
		return nil
	case *int64:
		if src == nil {
			*d = 0
		} else if i, ok := src.(int64); ok {
			*d = i
		} else if u, ok := src.(uint64); ok {
			if u > math.MaxInt64 {
				return fmt.Errorf("cannot assign uint64(%d) to *int64: value overflows int64", u)
			}
			*d = int64(u)
		}
		return nil
	case *uint64:
		if src == nil {
			*d = 0
			return nil
		}
		if u, ok := src.(uint64); ok {
			*d = u
			return nil
		}
		if i, ok := src.(int64); ok {
			if i < 0 {
				return fmt.Errorf("cannot assign int64(%d) to *uint64: negative value", i)
			}
			*d = uint64(i)
			return nil
		}
	case *float64:
		if src == nil {
			*d = 0
		} else if f, ok := src.(float64); ok {
			*d = f
		}
		return nil
	case *bool:
		if src == nil {
			*d = false
		} else if b, ok := src.(bool); ok {
			*d = b
		}
		return nil
	case *[]byte:
		if src == nil {
			*d = nil
		} else if b, ok := src.([]byte); ok {
			*d = b
		}
		return nil
	case *sql.NullString:
		if src == nil {
			*d = sql.NullString{}
		} else if s, ok := src.(string); ok {
			*d = sql.NullString{String: s, Valid: true}
		} else {
			*d = sql.NullString{String: fmt.Sprintf("%v", src), Valid: true}
		}
		return nil
	case *sql.NullInt64:
		if src == nil {
			*d = sql.NullInt64{}
		} else if i, ok := src.(int64); ok {
			*d = sql.NullInt64{Int64: i, Valid: true}
		} else if u, ok := src.(uint64); ok {
			if u > math.MaxInt64 {
				return fmt.Errorf("cannot assign uint64(%d) to *sql.NullInt64: value overflows int64", u)
			}
			*d = sql.NullInt64{Int64: int64(u), Valid: true}
		}
		return nil
	case *sql.NullFloat64:
		if src == nil {
			*d = sql.NullFloat64{}
		} else if f, ok := src.(float64); ok {
			*d = sql.NullFloat64{Float64: f, Valid: true}
		}
		return nil
	case *sql.NullBool:
		if src == nil {
			*d = sql.NullBool{}
		} else if b, ok := src.(bool); ok {
			*d = sql.NullBool{Bool: b, Valid: true}
		}
		return nil
	}

	// Use reflection for any other pointer type
	destVal := reflect.ValueOf(dest)
	if destVal.Kind() != reflect.Ptr {
		return fmt.Errorf("destination must be a pointer, got %T", dest)
	}

	if src == nil {
		destVal.Elem().Set(reflect.Zero(destVal.Elem().Type()))
		return nil
	}

	srcVal := reflect.ValueOf(src)
	destElem := destVal.Elem()

	// Direct assignment if types match
	if srcVal.Type().AssignableTo(destElem.Type()) {
		destElem.Set(srcVal)
		return nil
	}

	// Try conversion if types are convertible
	if srcVal.Type().ConvertibleTo(destElem.Type()) {
		destElem.Set(srcVal.Convert(destElem.Type()))
		return nil
	}

	return fmt.Errorf("cannot assign %T to %T", src, dest)
}

func (e *EphemeralConnection) databaseOptions() map[string]string {
	opts := map[string]string{
		"driver": "duckdb",
		"path":   e.config.ToDBConnectionURI(),
	}

	if cfg, ok := e.config.(Config); ok {
		if cfg.ReadOnly {
			opts["access_mode"] = "read_only"
		}
		if cfg.DisableExternalAccess {
			opts["enable_external_access"] = "false"
		}
		maps.Copy(opts, cfg.resourceOptions())
	}

	if isReadOnlyMotherDuck(e.config) {
		opts["access_mode"] = "read_only"
	}
	return opts
}
