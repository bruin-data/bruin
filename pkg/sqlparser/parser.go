package sqlparser

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// SQLParser analyzes SQL in-process with pkg/sqlengine. Its API dates from when parsing ran in a
// separate process, which is why it still has Start and Close.
type SQLParser struct {
	tmpDir         string
	started        bool
	randomize      bool
	MaxQueryLength int

	// mutex serializes commands per instance: commands on one parser run one at a time.
	mutex      sync.Mutex
	startMutex sync.Mutex
}

// DefaultMaxQueryLength is the largest SQL, in bytes, that ColumnLineage analyzes by default.
// Lineage time grows linearly with query size (about 0.5 s for 1 MiB), so the bound only stops
// pathological inputs such as generated multi-megabyte queries.
const DefaultMaxQueryLength = 1 << 20

func NewSQLParser(randomize bool) (*SQLParser, error) {
	return NewSQLParserWithConfig(randomize, DefaultMaxQueryLength)
}

// NewSQLParserCached creates a SQLParser. It is kept for API compatibility: parsing no longer
// needs any extracted files, so cached and uncached parsers are equivalent.
func NewSQLParserCached() (*SQLParser, error) {
	return newSQLParserInternal("bruin-cli-embedded-cached", false, DefaultMaxQueryLength), nil
}

func NewSQLParserWithConfig(randomize bool, maxQueryLength int) (*SQLParser, error) {
	tmpDirName := "bruin-cli-embedded_0"
	return newSQLParserInternal(tmpDirName, randomize, maxQueryLength), nil
}

func newSQLParserInternal(tmpDirName string, randomize bool, maxQueryLength int) *SQLParser {
	return &SQLParser{
		tmpDir:         tmpDirName,
		randomize:      randomize,
		MaxQueryLength: maxQueryLength,
	}
}

// Start marks the parser as started. There is no subprocess to launch anymore.
func (s *SQLParser) Start() error {
	s.startMutex.Lock()
	defer s.startMutex.Unlock()
	s.started = true
	return nil
}

type parserCommand struct {
	Command  string                 `json:"command"`
	Contents map[string]interface{} `json:"contents"`
}

type Schema map[string]map[string]string

type UpstreamColumn struct {
	Column string `json:"column"`
	Table  string `json:"table"`
}

type ColumnLineage struct {
	Name     string           `json:"name"`
	Upstream []UpstreamColumn `json:"upstream"`
	Type     string           `json:"type"`
}
type Lineage struct {
	Columns            []ColumnLineage `json:"columns"`
	NonSelectedColumns []ColumnLineage `json:"non_selected_columns"`
	Errors             []string        `json:"errors"`
}

const partialLineagePrefix = "Incomplete lineage for "

// CanApplyColumns permits per-column omissions, but not unverified qualification guesses.
func (l *Lineage) CanApplyColumns() bool {
	for _, issue := range l.Errors {
		if !strings.HasPrefix(issue, partialLineagePrefix) {
			return false
		}
	}
	return true
}

func (s *SQLParser) ColumnLineage(sql, dialect string, schema Schema) (*Lineage, error) {
	if len(sql) > s.MaxQueryLength {
		return &Lineage{
			Columns:            []ColumnLineage{},
			NonSelectedColumns: []ColumnLineage{},
			Errors:             []string{"query is too long skipping column lineage analysis"},
		}, nil
	}

	var lineage Lineage
	if normSchema, ok := checkSchema(schema); ok && validUTF8(sql, dialect) {
		// What cmdLineage does with the normalized request.
		if decodeErr := s.callDirect(&lineage, func() (any, error) {
			raw, err := toRawSchema(normSchema)
			if err != nil {
				return nil, err
			}
			return getColumnLineage(sql, raw, dialect)
		}); decodeErr != nil {
			return nil, decodeErr
		}
		return &lineage, nil
	}

	command := parserCommand{
		Command: "lineage",
		Contents: map[string]interface{}{
			"query":   sql,
			"dialect": dialect,
			"schema":  schema,
		},
	}

	if sendErr, decodeErr := s.call(command.Command, command.Contents, &lineage); sendErr != nil {
		return nil, sendErr
	} else if decodeErr != nil {
		return nil, decodeErr
	}

	return &lineage, nil
}

// InvalidQueryError distinguishes render and syntax errors from incomplete dependency analysis.
type InvalidQueryError struct{ error }

func (e *InvalidQueryError) Unwrap() error { return e.error }

func (s *SQLParser) UsedTables(sql, dialect string) ([]string, error) {
	return s.usedTables(sql, dialect, nil)
}

func (s *SQLParser) usedTables(sql, dialect string, opts *sqlengine.ParseOptions) ([]string, error) {
	err := s.Start()
	if err != nil {
		return nil, errors.Wrap(err, "failed to start sql parser")
	}

	var tables tablesResponse
	var sendErr, decodeErr error
	if validUTF8(sql, dialect) {
		decodeErr = s.callDirect(&tables, func() (any, error) {
			var names []string
			names, err = tablesNamed(sql, dialect, getTableName, opts)
			return map[string]any{"tables": names}, err
		})
		if err != nil {
			return nil, err
		}
	} else {
		sendErr, decodeErr = s.call("get-tables", map[string]interface{}{"query": sql, "dialect": dialect}, &tables)
	}
	if sendErr != nil {
		return nil, errors.Wrap(sendErr, "failed to send command")
	} else if decodeErr != nil {
		return nil, errors.Wrap(decodeErr, "failed to unmarshal response")
	}

	if tables.Error != "" {
		return nil, errors.New(tables.Error)
	}

	sort.Strings(tables.Tables)

	return tables.Tables, nil
}

// sendQueryCommand runs a parser command whose response is a {query, error}
// object and returns the resulting query string. It is the shared body for the
// SQL-rewriting verbs (rename/limit/transpile).
func (s *SQLParser) sendQueryCommand(command string, contents map[string]interface{}) (string, error) {
	return s.queryCommand(func(resp *queryResponse) (error, error) { return s.call(command, contents, resp) })
}

// sendQueryCommandDirect is sendQueryCommand for a command function taking string-only requests
// (see callDirect).
func (s *SQLParser) sendQueryCommandDirect(run func() (any, error)) (string, error) {
	return s.queryCommand(func(resp *queryResponse) (error, error) { return nil, s.callDirect(resp, run) })
}

func (s *SQLParser) queryCommand(call func(*queryResponse) (sendErr, decodeErr error)) (string, error) {
	if err := s.Start(); err != nil {
		return "", errors.Wrap(err, "failed to start sql parser")
	}

	var resp queryResponse
	if sendErr, decodeErr := call(&resp); sendErr != nil {
		return "", errors.Wrap(sendErr, "failed to send command")
	} else if decodeErr != nil {
		return "", errors.Wrap(decodeErr, "failed to unmarshal response")
	}
	if resp.Error != "" {
		return "", errors.New(resp.Error)
	}
	return resp.Query, nil
}

func (s *SQLParser) RenameTables(sql string, dialect string, tableMapping map[string]string) (string, error) {
	return s.sendQueryCommand("replace-table-references", map[string]interface{}{
		"query":         sql,
		"dialect":       dialect,
		"table_mapping": tableMapping,
	})
}

// hoistsDeclares reports whether dialect requires DECLARE statements to come first. Only BigQuery
// does. Elsewhere moving one changes the script: T-SQL evaluates DECLARE @n INT = (SELECT ...) where
// it stands, and Snowflake's DECLARE belongs to the BEGIN ... END block after it.
func hoistsDeclares(dialect string) bool { return dialect == "bigquery" }

// HoistDeclares moves top-level declarations ahead of other statements without
// regenerating their SQL, on platforms that require them there. On failure it returns the original
// input.
func (s *SQLParser) HoistDeclares(sql string, assetType pipeline.AssetType) (string, error) {
	dialect, err := AssetTypeToDialect(assetType)
	if err != nil {
		return sql, err
	}
	if !hoistsDeclares(dialect) {
		return sql, nil
	}
	query, err := s.sendQueryCommand("hoist-declares", map[string]interface{}{
		"query":   sql,
		"dialect": dialect,
	})
	if err != nil {
		return sql, err
	}
	return query, nil
}

// HoistDeclaresList preserves whole query entries, including their formatting.
func (s *SQLParser) HoistDeclaresList(queries []string, assetType pipeline.AssetType) ([]string, error) {
	dialect, err := AssetTypeToDialect(assetType)
	if err != nil {
		return queries, err
	}
	if len(queries) == 0 || !hoistsDeclares(dialect) {
		return queries, nil
	}
	if err := s.Start(); err != nil {
		return queries, errors.Wrap(err, "failed to start sql parser")
	}
	var resp queriesResponse
	if sendErr, decodeErr := s.call("hoist-declares-list", map[string]interface{}{"queries": queries, "dialect": dialect}, &resp); sendErr != nil {
		return queries, errors.Wrap(sendErr, "failed to hoist declares list")
	} else if decodeErr != nil {
		return queries, errors.Wrap(decodeErr, "failed to unmarshal response")
	}
	if resp.Error != "" {
		return queries, errors.New(resp.Error)
	}
	return resp.Queries, nil
}

func (s *SQLParser) sendCommand(pc *parserCommand) (string, error) {
	// Round-trip through JSON so that handlers observe exactly what a JSON request decodes to
	// (null for nil maps/slices, numbers as float64).
	payload, err := json.Marshal(pc)
	if err != nil {
		return "", err
	}
	var decoded parserCommand
	dec := json.NewDecoder(bytes.NewReader(payload))
	if err := dec.Decode(&decoded); err != nil {
		return "", err
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return dispatch(&decoded) + "\n", nil
}

func (s *SQLParser) Close() error {
	s.startMutex.Lock()
	defer s.startMutex.Unlock()
	s.started = false
	return nil
}

type QueryConfig struct {
	Name   string `json:"name"`
	Query  string `json:"query"`
	Schema Schema `json:"schema"`
}

var assetTypeDialectMap = map[pipeline.AssetType]string{
	pipeline.AssetTypeBigqueryQuery:     "bigquery",
	pipeline.AssetTypeSnowflakeQuery:    "snowflake",
	pipeline.AssetTypePostgresQuery:     "postgres",
	pipeline.AssetTypeMySQLQuery:        "mysql",
	pipeline.AssetTypeDorisQuery:        "doris",
	pipeline.AssetTypeStarRocksQuery:    "starrocks",
	pipeline.AssetTypeRedshiftQuery:     "redshift",
	pipeline.AssetTypeAthenaQuery:       "athena",
	pipeline.AssetTypeTrinoQuery:        "trino",
	pipeline.AssetTypeDremioQuery:       "dremio",
	pipeline.AssetTypeSailQuery:         "spark",
	pipeline.AssetTypeSparkQuery:        "spark",
	pipeline.AssetTypeFabricSparkQuery:  "spark",
	pipeline.AssetTypeClickHouse:        "clickhouse",
	pipeline.AssetTypeDatabricksQuery:   "databricks",
	pipeline.AssetTypeMsSQLQuery:        "tsql",
	pipeline.AssetTypeSynapseQuery:      "synapse",
	pipeline.AssetTypeDuckDBQuery:       "duckdb",
	pipeline.AssetTypeMotherduckQuery:   "duckdb",
	pipeline.AssetTypeOracleQuery:       "oracle",
	pipeline.AssetTypeFabricQuery:       "fabric",
	pipeline.AssetTypeFabricQueryLegacy: "fabric",
	pipeline.AssetTypeVerticaQuery:      "vertica",
}

func AssetTypeToDialect(assetType pipeline.AssetType) (string, error) {
	dialect, ok := assetTypeDialectMap[assetType]
	if !ok {
		return "", fmt.Errorf("unsupported asset type %s", assetType)
	}
	return dialect, nil
}

// connectionTypeDialectMap maps the connection type identifier used in the
// connection manager (the yaml tag of each connection field in
// config.Connections) to the dialect string the SQL parser understands.
// This is used to pick a dialect for queries that are run directly against a
// connection without going through a Bruin asset (where we'd otherwise know
// the asset type).
var connectionTypeDialectMap = map[string]string{
	"google_cloud_platform": "bigquery",
	"snowflake":             "snowflake",
	"postgres":              "postgres",
	"mysql":                 "mysql",
	"doris":                 "doris",
	"starrocks":             "starrocks",
	"redshift":              "redshift",
	"athena":                "athena",
	"trino":                 "trino",
	"dremio":                "dremio",
	"sail":                  "spark",
	"spark":                 "spark",
	"clickhouse":            "clickhouse",
	"databricks":            "databricks",
	"mssql":                 "tsql",
	"synapse":               "synapse",
	"duckdb":                "duckdb",
	"motherduck":            "duckdb",
	"oracle":                "oracle",
	"fabric":                "fabric",
	"vertica":               "vertica",
}

// ConnectionTypeToDialect maps a connection type identifier (e.g. "clickhouse")
// to the dialect string used by the SQL parser. Returns the empty string
// when no dialect is registered for the type.
func ConnectionTypeToDialect(connectionType string) string {
	return connectionTypeDialectMap[connectionType]
}

func (s *SQLParser) AddLimit(sql string, limit int, dialect string) (string, error) {
	if validUTF8(sql, dialect) {
		// The limit crosses the JSON round trip as a float64.
		var cause error
		query, err := s.sendQueryCommandDirect(func() (any, error) {
			var result any
			result, cause = addLimit(sql, int(float64(limit)), dialect)
			return result, cause
		})
		if cause != nil {
			return "", cause
		}
		return query, err
	}
	return s.sendQueryCommand("add-limit", map[string]interface{}{
		"query":   sql,
		"limit":   limit,
		"dialect": dialect,
	})
}

// ExtractSelect reduces an asset statement to the SELECT that produces its
// rows. A CREATE OR REPLACE VIEW / CTAS / INSERT ... SELECT is unwrapped to its
// inner SELECT, and a statement that is already a SELECT (with or without a
// WITH clause) is returned unchanged. This lets a unit test exercise the read
// logic of a `materialization: none` (full-DDL) asset without issuing the DDL,
// keeping the test a single read-only SELECT. It errors when the statement has
// no SELECT to test (e.g. a CREATE TABLE with a column list).
func (s *SQLParser) ExtractSelect(sql string, dialect string) (string, error) {
	return s.sendQueryCommand("extract-select", map[string]interface{}{
		"query":   sql,
		"dialect": dialect,
	})
}

// SelectFromCTE rewrites a query so it returns all rows of one of its own named
// CTEs (WITH … SELECT * FROM <cteName>), keeping the other CTEs in place. It
// lets a unit test assert the output of an intermediate CTE. Errors if the
// query has no WITH clause or no CTE with that name.
func (s *SQLParser) SelectFromCTE(sql string, dialect string, cteName string) (string, error) {
	return s.sendQueryCommand("select-cte", map[string]interface{}{
		"query":    sql,
		"dialect":  dialect,
		"cte_name": cteName,
	})
}

// FreezeTime replaces CURRENT_TIMESTAMP / CURRENT_DATE / CURRENT_TIME in a query
// with literals fixed at executionTime, so a unit test of a time-dependent
// asset is deterministic instead of reading the warehouse clock.
func (s *SQLParser) FreezeTime(sql string, dialect string, executionTime string) (string, error) {
	return s.sendQueryCommand("freeze-time", map[string]interface{}{
		"query":          sql,
		"dialect":        dialect,
		"execution_time": executionTime,
	})
}

// FreezeTimeForDuckDB behaves like FreezeTime for DuckDB queries, freezing
// CURRENT_TIMESTAMP / NOW() as UTC TIMESTAMPTZ literals and LOCALTIMESTAMP /
// LOCALTIME as naive UTC wall-clock literals.
func (s *SQLParser) FreezeTimeForDuckDB(sql string, executionTime string) (string, error) {
	return s.sendQueryCommand("freeze-time", map[string]interface{}{
		"query":          sql,
		"dialect":        "duckdb",
		"execution_time": executionTime,
		"tz_aware":       true,
	})
}

// Transpile parses sql in sourceDialect and renders it in targetDialect
// through the shared AST, joining multiple statements with "; ".
func (s *SQLParser) Transpile(sql string, sourceDialect string, targetDialect string) (string, error) {
	return s.transpile(sql, sourceDialect, targetDialect, nil)
}

// TranspileStrict behaves like Transpile, but fails with an error whenever the
// target dialect flags an unsupported construct instead of warning and falling back.
func (s *SQLParser) TranspileStrict(sql string, sourceDialect string, targetDialect string) (string, error) {
	raise := sqlengine.ErrorLevelRaise
	return s.transpile(sql, sourceDialect, targetDialect, &sqlengine.TranspileOptions{
		Generate: &sqlengine.GenerateOptions{UnsupportedLevel: &raise},
	})
}

func (s *SQLParser) transpile(sql, sourceDialect, targetDialect string, opts *sqlengine.TranspileOptions) (string, error) {
	if err := s.Start(); err != nil {
		return "", errors.Wrap(err, "failed to start sql parser")
	}
	stmts, err := sqlengine.Transpile(sql, sourceDialect, targetDialect, opts)
	if err != nil {
		return "", err
	}
	return strings.Join(stmts, "; "), nil
}

// CTE is a named common table expression to prepend to a query. The JSON tags
// match the keys the parser's add-ctes verb reads, so a []CTE serializes
// directly onto the wire.
type CTE struct {
	Name  string `json:"name"`
	Query string `json:"query"`
}

// PrependCTEs adds the given CTEs to the front of a query's WITH clause (merging
// with any existing one, so existing CTEs can reference the prepended ones) and
// returns the rewritten SQL in the same dialect. It underpins connection-mode
// unit tests, which substitute the tables a query reads with inline fixture CTEs
// so the test runs as a single read-only SELECT with no DDL.
func (s *SQLParser) PrependCTEs(sql string, dialect string, ctes []CTE) (string, error) {
	return s.sendQueryCommand("add-ctes", map[string]interface{}{
		"query":   sql,
		"dialect": dialect,
		"ctes":    ctes,
	})
}

func (s *SQLParser) IsSingleSelectQuery(sql string, dialect string) (bool, error) {
	err := s.Start()
	if err != nil {
		return false, errors.Wrap(err, "failed to start sql parser")
	}

	var resp singleSelectResponse
	var sendErr, decodeErr error
	if validUTF8(sql, dialect) {
		decodeErr = s.callDirect(&resp, func() (any, error) { return isSingleSelectQuery(sql, dialect), nil })
	} else {
		sendErr, decodeErr = s.call("is-single-select", map[string]interface{}{"query": sql, "dialect": dialect}, &resp)
	}
	if sendErr != nil {
		return false, errors.Wrap(sendErr, "failed to send command")
	} else if decodeErr != nil {
		return false, errors.Wrap(decodeErr, "failed to unmarshal response")
	}

	if resp.Error != "" {
		return false, errors.New(resp.Error)
	}

	return resp.IsSingleSelect, nil
}

func (s *SQLParser) GetMissingDependenciesForAsset(asset *pipeline.Asset, pipeline *pipeline.Pipeline, renderer jinja.RendererInterface) ([]string, error) {
	return NewDependencyChecker(s, pipeline).MissingDependencies(asset, renderer)
}

// DependencyChecker shares the asset name index for one pipeline validation.
type DependencyChecker struct {
	parser     Parser
	pipeline   *pipeline.Pipeline
	assetNames map[string]bool
}

func NewDependencyChecker(p Parser, pl *pipeline.Pipeline) *DependencyChecker {
	names := make(map[string]bool, len(pl.Assets))
	for _, a := range pl.Assets {
		names[strings.ToLower(a.Name)] = true
	}
	return &DependencyChecker{parser: p, pipeline: pl, assetNames: names}
}

// Workers share the read-only pipeline index but not the parser's command lock.
// A custom parser has no clone contract, so use it on one worker only.
func (c *DependencyChecker) Workers(limit int) []*DependencyChecker {
	workers := []*DependencyChecker{c}
	p, ok := c.parser.(*SQLParser)
	if !ok {
		return workers
	}
	for len(workers) < limit {
		worker := *c
		worker.parser = newSQLParserInternal(p.tmpDir, p.randomize, p.MaxQueryLength)
		workers = append(workers, &worker)
	}
	return workers
}

func (c *DependencyChecker) MissingDependencies(asset *pipeline.Asset, renderer jinja.RendererInterface) ([]string, error) {
	if err := c.parser.Start(); err != nil {
		return []string{}, errors.Wrap(err, "failed to start sql parser")
	}

	dialect, err := AssetTypeToDialect(asset.Type)
	if err != nil {
		return []string{}, nil //nolint:nilerr
	}

	renderedQ, err := RenderAssetQuery(renderer, c.pipeline, asset)
	if err != nil {
		return []string{}, &InvalidQueryError{errors.Wrap(err, "failed to render the query before parsing the SQL")}
	}

	tables, err := c.assetTables(renderedQ, dialect)
	if err != nil {
		return []string{}, errors.Wrap(err, "failed to get used tables")
	}
	tables = append(tables, c.customCheckTables(asset, renderer, dialect)...)

	if len(tables) == 0 && len(asset.Upstreams) == 0 {
		return []string{}, nil
	}

	usedTableNameMap := make(map[string]string, len(tables))
	for _, table := range tables {
		usedTableNameMap[strings.ToLower(table)] = table
	}

	depsNameMap := make(map[string]string, len(asset.Upstreams))
	for _, upstream := range asset.Upstreams {
		if upstream.Type != "asset" {
			continue
		}

		depsNameMap[strings.ToLower(upstream.Value)] = upstream.Value
	}

	missingDependencies := make([]string, 0)
	for usedTable, actualReferenceName := range usedTableNameMap {
		if usedTable == asset.Name || actualReferenceName == asset.Name {
			continue
		}

		if _, ok := depsNameMap[usedTable]; ok {
			continue
		}

		if !c.assetNames[usedTable] {
			continue
		}

		missingDependencies = append(missingDependencies, actualReferenceName)
	}

	return missingDependencies, nil
}

func (c *DependencyChecker) assetTables(query, dialect string) ([]string, error) {
	if parser, ok := c.parser.(*SQLParser); ok {
		raise := sqlengine.ErrorLevelRaise
		return parser.usedTables(query, dialect, &sqlengine.ParseOptions{ErrorLevel: &raise})
	}
	return c.parser.UsedTables(query, dialect)
}

func (c *DependencyChecker) customCheckTables(asset *pipeline.Asset, renderer jinja.RendererInterface, dialect string) []string {
	var tables []string
	for _, check := range asset.CustomChecks {
		if strings.TrimSpace(check.Query) == "" {
			continue
		}
		// Broken check queries are skipped so they cannot fail the asset's dependency lint.
		rendered, err := renderWithPipelineMacros(renderer, c.pipeline, check.Query)
		if err != nil {
			continue
		}
		used, err := c.parser.UsedTables(rendered, dialect)
		if err != nil {
			continue
		}
		tables = append(tables, used...)
	}
	return tables
}

// RenderAssetQuery applies the same pipeline macros to dependency and column analysis.
func RenderAssetQuery(renderer jinja.RendererInterface, pl *pipeline.Pipeline, asset *pipeline.Asset) (string, error) {
	return renderWithPipelineMacros(renderer, pl, asset.ExecutableFile.Content)
}

func renderWithPipelineMacros(renderer jinja.RendererInterface, pl *pipeline.Pipeline, query string) (string, error) {
	if len(pl.Macros) == 0 {
		return renderer.Render(query)
	}
	if r, ok := renderer.(*jinja.Renderer); ok {
		return r.WithPipelineMacros(pl).Render(query)
	}

	var b strings.Builder
	for _, macro := range pl.Macros {
		b.WriteString(string(macro))
		b.WriteString("\n")
	}
	b.WriteString("\n")
	b.WriteString(query)

	return renderer.Render(b.String())
}
