package sqlparser

// SQL analysis commands (lineage, table extraction, query rewrites, DECLARE hoisting, ...) built
// on pkg/sqlengine. Each handler returns a JSON-shaped payload: its result fields, or an "error"
// field when it fails.

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// pyError is a command error with a fixed message. The messages keep their historical wording
// (e.g. "'NoneType' object is not iterable"); tests pin them.
type pyError struct{ msg string }

func (e *pyError) Error() string { return e.msg }

const (
	dialectBigQuery  = "bigquery"
	dialectDuckDB    = "duckdb"
	dialectOracle    = "oracle"
	dialectSnowflake = "snowflake"
)

func getDialect(name string) (*sqlengine.Dialect, error) {
	return sqlengine.GetDialect(name)
}

// dispatch runs the command in pc and returns the JSON response line. It is safe for concurrent
// use.
func dispatch(pc *parserCommand) string {
	return string(encodeResponse(runCommand(pc.Command, pc.Contents)))
}

// runCommand runs one command and returns the response object: the command's result, or
// {"error": ...} when it fails.
func runCommand(command string, c map[string]any) any {
	return runGuarded(func() (any, error) { return runCommandUnguarded(command, c) })
}

// runGuarded turns a command's error, or panic, into the {"error": ...} response.
func runGuarded(run func() (any, error)) (resp any) {
	defer func() {
		if r := recover(); r != nil {
			resp = map[string]any{"error": fmt.Sprint(r)}
		}
	}()
	result, err := run()
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return result
}

func runCommandUnguarded(command string, c map[string]any) (result any, err error) {
	switch command {
	case "init":
		result = map[string]any{}
	case "lineage":
		result, err = cmdLineage(c)
	case "get-tables":
		result = getTables(str(c["query"]), str(c["dialect"]))
	case "replace-table-references":
		result, err = replaceTableReferences(str(c["query"]), str(c["dialect"]), c["table_mapping"])
	case "add-limit":
		result, err = addLimit(str(c["query"]), toInt(c["limit"]), str(c["dialect"]))
	case "is-read-only":
		result = isReadOnlyQuery(str(c["query"]), str(c["dialect"]))
	case "is-single-select":
		result = isSingleSelectQuery(str(c["query"]), str(c["dialect"]))
	case "add-ctes":
		result = addCTEs(str(c["query"]), str(c["dialect"]), c["ctes"])
	case "extract-select":
		result = extractSelect(str(c["query"]), str(c["dialect"]))
	case "select-cte":
		result = selectCTE(str(c["query"]), str(c["dialect"]), str(c["cte_name"]))
	case "freeze-time":
		tzAware, _ := c["tz_aware"].(bool)
		result = freezeTime(str(c["query"]), str(c["dialect"]), str(c["execution_time"]), tzAware)
	case "hoist-declares":
		result = hoistDeclares(str(c["query"]), str(c["dialect"]))
	case "hoist-declares-list":
		result = hoistDeclaresList(toStrings(c["queries"]), str(c["dialect"]))
	default:
		err = errors.New("invalid cmd")
	}
	return result, err
}

// encodeResponse serializes a response object to JSON, falling back to an {"error": ...} object
// when it can't be encoded.
func encodeResponse(resp any) []byte {
	b, err := json.Marshal(resp)
	if err != nil {
		b, _ = json.Marshal(map[string]string{"error": err.Error()}) //nolint:errchkjson // a map of strings always encodes
	}
	return b
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func toInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case float64:
		return int(x)
	case json.Number:
		i, _ := x.Int64()
		return int(i)
	}
	return 0
}

func toStrings(v any) []string {
	switch x := v.(type) {
	case []string:
		return x
	case []any:
		out := make([]string, 0, len(x))
		for _, s := range x {
			out = append(out, str(s))
		}
		return out
	}
	return nil
}

// ---------------------------------------------------------------------------
// DECLARE hoisting
// ---------------------------------------------------------------------------

// topLevelSemicolons returns the rune offsets of statement separators outside parentheses and
// procedural BEGIN ... END blocks.
func topLevelSemicolons(query string, d *sqlengine.Dialect) ([]int, error) {
	tokens, err := d.TokenizeScript(query)
	if err != nil {
		return nil, err
	}
	parenDepth, beginDepth, caseDepth := 0, 0, 0
	var positions []int
	for i, tok := range tokens {
		switch {
		case tok.Type == sqlengine.TK_L_PAREN:
			parenDepth++
		case tok.Type == sqlengine.TK_R_PAREN:
			if parenDepth > 0 {
				parenDepth--
			}
		case tok.Type == sqlengine.TK_CASE:
			caseDepth++
		case (tok.Type == sqlengine.TK_BEGIN || tok.Type == sqlengine.TK_COMMAND) && firstWord(tok.Text) == "BEGIN":
			words := strings.Fields(strings.ToUpper(tok.Text))
			nextIsTransaction := len(words) > 1 && words[1] == "TRANSACTION"
			if !nextIsTransaction && i+1 < len(tokens) {
				nextIsTransaction = strings.ToUpper(tokens[i+1].Text) == "TRANSACTION"
			}
			if !nextIsTransaction {
				beginDepth++
			}
		case tok.Type == sqlengine.TK_END:
			if i+1 < len(tokens) && controlFlowEnds[strings.ToUpper(tokens[i+1].Text)] {
				continue // END IF closes an IF, which opened no block here
			}
			if caseDepth > 0 {
				caseDepth--
			} else if beginDepth > 0 {
				beginDepth--
			}
		case tok.Type == sqlengine.TK_SEMICOLON && parenDepth == 0 && beginDepth == 0:
			positions = append(positions, int(tok.Start))
		}
	}
	return positions, nil
}

// controlFlowEnds lists the words after END that close a statement other than BEGIN or CASE ... END.
var controlFlowEnds = map[string]bool{"IF": true, "LOOP": true, "WHILE": true, "FOR": true, "REPEAT": true}

func firstWord(s string) string {
	f := strings.Fields(strings.ToUpper(s))
	if len(f) == 0 {
		// Tokens always have text here; an empty one has no first word.
		return ""
	}
	return f[0]
}

// isDeclareStatement reports whether query parses as a DECLARE statement in dialect or, failing
// that, in BigQuery. A cursor isn't one: moved ahead of the statements before it, it could read a
// table that they have yet to create.
func isDeclareStatement(query, dialect string) bool {
	tried := map[string]bool{}
	for _, rd := range []string{dialect, "bigquery"} {
		if tried[rd] {
			continue
		}
		tried[rd] = true
		d, err := getDialect(rd)
		if err != nil {
			continue
		}
		e, err := d.ParseOne(query, nil)
		if err == nil && e.IsA(sqlengine.KDeclare) {
			return !slices.ContainsFunc(e.Expressions(), func(item *sqlengine.Expr) bool {
				return strings.HasPrefix(item.ArgE("kind").Name(), "CURSOR")
			})
		}
	}
	return false
}

func pyStrip(s string) string { return strings.TrimFunc(s, isPySpace) }

func isPySpace(r rune) bool {
	switch r {
	case '\t', '\n', '\x0b', '\x0c', '\r', '\x1c', '\x1d', '\x1e', '\x1f', ' ', '\x85', '\xa0',
		' ', ' ', ' ', ' ', ' ', '　':
		return true
	}
	return r >= ' ' && r <= ' '
}

// hoistDeclares moves the DECLARE statements of a script ahead of the other statements, rejoined
// with ";\n", when one follows a non-DECLARE statement; otherwise the query is returned unchanged.
func hoistDeclares(query, dialect string) map[string]any {
	if pyStrip(query) == "" {
		return map[string]any{"query": query, "error": ""}
	}
	d, err := getDialect(dialect)
	if err != nil {
		return map[string]any{"query": query, "error": err.Error()}
	}
	positions, err := topLevelSemicolons(query, d)
	if err != nil {
		return map[string]any{"query": query, "error": err.Error()}
	}
	runes := []rune(query)
	var slices []string
	previous := 0
	for _, pos := range positions {
		slices = append(slices, string(runes[previous:pos]))
		previous = pos + 1
	}
	if previous < len(runes) {
		slices = append(slices, string(runes[previous:]))
	}
	var declares, rest []string
	sawNonDeclare, needsReorder := false, false
	for _, s := range slices {
		stmt := pyStrip(s)
		if stmt == "" {
			continue
		}
		if isDeclareStatement(stmt, dialect) {
			declares = append(declares, stmt)
			needsReorder = needsReorder || sawNonDeclare
		} else {
			rest = append(rest, stmt)
			sawNonDeclare = true
		}
	}
	if len(declares) == 0 || !needsReorder {
		return map[string]any{"query": query, "error": ""}
	}
	var out strings.Builder
	for i, stmt := range append(declares, rest...) {
		if i > 0 {
			out.WriteByte('\n')
		}
		out.WriteString(pipeline.TerminateStatement(stmt))
	}
	return map[string]any{"query": out.String(), "error": ""}
}

// hoistDeclaresList is hoistDeclares for a script that is already split into statements.
func hoistDeclaresList(queries []string, dialect string) map[string]any {
	var declares, rest []string
	sawNonDeclare, needsReorder := false, false
	for _, q := range queries {
		if isDeclareStatement(pyStrip(q), dialect) {
			declares = append(declares, q)
			needsReorder = needsReorder || sawNonDeclare
		} else {
			rest = append(rest, q)
			sawNonDeclare = true
		}
	}
	if len(declares) == 0 || !needsReorder {
		return map[string]any{"queries": queries, "error": ""}
	}
	return map[string]any{"queries": append(declares, rest...), "error": ""}
}

// ---------------------------------------------------------------------------
// Tables
// ---------------------------------------------------------------------------

// extractTables returns the table references in parsed, skipping unqualified references to its
// CTEs (for CREATE, the CTEs of its query) and the names of its inline functions.
func extractTables(parsed *sqlengine.Expr, d *sqlengine.Dialect) []*sqlengine.Expr {
	if parsed == nil {
		return nil
	}
	var refs []*sqlengine.Expr
	for table := range parsed.FindAll(sqlengine.KTable) {
		if isCTEReference(table, d) {
			continue
		}
		if isInlineFunctionName(table) || isOpenrowset(table) || isInArrayColumn(table) {
			continue
		}
		refs = append(refs, table)
	}
	return refs
}

// ClickHouse IN a.b can also refer to an array column of a source named a.
func isInArrayColumn(table *sqlengine.Expr) bool {
	if table.ArgKey() != "field" || !table.Parent().IsA(sqlengine.KIn) {
		return false
	}
	query := table.ParentSelect()
	if query == nil {
		return false
	}
	matches := func(source *sqlengine.Expr) bool {
		if source.IsA(sqlengine.KFinal) {
			source = source.This()
		}
		return source != nil && source.AliasOrName() == table.DbName()
	}
	if from := query.ArgE("from_"); from != nil && matches(from.This()) {
		return true
	}
	for _, join := range query.ArgL("joins") {
		if matches(join.This()) {
			return true
		}
	}
	return false
}

// isCTEReference reports whether table is an unqualified name of a CTE defined by a query that
// contains it. A CTE is local to its query, so the same name elsewhere, such as in another
// statement of a script block or outside a subquery, is a real table.
func isCTEReference(table *sqlengine.Expr, d *sqlengine.Dialect) bool {
	if table.DbName() != "" || table.CatalogName() != "" {
		return false
	}
	name := cteNameKey(table.This(), d)
	var inner *sqlengine.Expr // the node below child
	for child, node := table, table.Parent(); node != nil; inner, child, node = child, node, node.Parent() {
		// A CREATE target is a new table even when a CTE of the statement has its name:
		// WITH t AS (...) CREATE TABLE t AS SELECT * FROM t. (UPDATE and DELETE may target a
		// CTE, as T-SQL's updatable CTEs do.)
		if child.ArgKey() == "this" && node.IsA(sqlengine.KCreate) {
			return false
		}
		with := node.ArgE("with_")
		visible := true // whether the CTEs that follow can be seen from table
		for _, cte := range with.Expressions() {
			own := child == with && inner == cte
			// A CTE's own query sees the CTE only when it is recursive:
			// WITH t AS (SELECT * FROM t) reads the table t.
			if own {
				visible = with.ArgB("recursive") || implicitlyRecursiveCTEs[d.Name]
			}
			if !visible || cte.AliasOrName() == "" || cteNameKey(cte.ArgE("alias").This(), d) != name {
				if own {
					visible = forwardCTEs[d.Name] == forwardAlways || forwardCTEs[d.Name] == forwardIfRecursive && with.ArgB("recursive")
				}
				continue
			}
			return true
		}
	}
	return false
}

// implicitlyRecursiveCTEs lists the dialects where a CTE can refer to itself without WITH RECURSIVE.
var implicitlyRecursiveCTEs = map[string]bool{
	"tsql": true, "synapse": true, "fabric": true, "oracle": true, dialectSnowflake: true,
}

const (
	forwardAlways = iota + 1
	forwardIfRecursive
)

// forwardCTEs lists the dialects where a CTE can refer to one that is defined after it. Elsewhere
// WITH a AS (SELECT * FROM b), b AS (...) reads the table b.
var forwardCTEs = map[string]int{
	"clickhouse": forwardAlways, "sqlite": forwardAlways,
	"postgres": forwardIfRecursive, "redshift": forwardIfRecursive, "bigquery": forwardIfRecursive,
}

// cteNameKey is the name by which d matches a reference to a CTE, folding case as d does.
func cteNameKey(name *sqlengine.Expr, d *sqlengine.Dialect) string {
	if !name.IsA(sqlengine.KIdentifier) {
		return name.Name()
	}
	quoted := name.ArgB("quoted")
	return d.NormalizeIdentifier(sqlengine.ToIdentifier(name.Name(), &quoted)).Name()
}

// isOpenrowset reports whether table is a T-SQL OPENROWSET(...) call. It reads files (BULK) or
// runs a query on another server, so its name is not a table the query depends on.
func isOpenrowset(table *sqlengine.Expr) bool {
	fn := table.This()
	return fn.IsA(sqlengine.KAnonymous) && strings.EqualFold(fn.Name(), "OPENROWSET")
}

// isInlineFunctionName reports whether table is the name of a function defined by a WITH clause
// (Trino's WITH FUNCTION). Like a CTE, such a function is local to its statement, unlike the
// function a CREATE FUNCTION statement creates.
func isInlineFunctionName(table *sqlengine.Expr) bool {
	udf := table.Parent()
	if !udf.IsA(sqlengine.KUserDefinedFunction) || table.ArgKey() != "this" {
		return false
	}
	for node := udf; node != nil && !node.IsA(sqlengine.KWith); node = node.Parent() {
		if node.ArgKey() == "udfs" {
			return node.Parent().IsA(sqlengine.KWith)
		}
	}
	return false
}

// tableNamePart returns the name part of a table reference, including tables named by an
// anonymous function call.
func tableNamePart(table *sqlengine.Expr) string {
	name := table.Name()
	if name == "" {
		this := table.This()
		if this.IsA(sqlengine.KAnonymous) {
			inner := this.Arg("this")
			if ie, ok := inner.(*sqlengine.Expr); ok && ie.IsA(sqlengine.KIdentifier) {
				name = ie.Name()
			} else if s, ok := inner.(string); ok {
				name = s
			} else if ie != nil {
				name = sqlengine.ExprString(ie)
			}
		} else if this.IsA(sqlengine.KIdentifier) {
			name = this.ThisS()
		}
	}
	return name
}

// getTableName returns catalog.db.name for a table reference, omitting empty parts.
func getTableName(table *sqlengine.Expr) string {
	db := ""
	if c := table.CatalogName(); c != "" {
		db = c + "."
	}
	schema := ""
	if s := table.DbName(); s != "" {
		schema = s + "."
	}
	return db + schema + tableNamePart(table)
}

// getTableNameWithContext returns catalog.db.name for a T-SQL table reference, using
// currentDatabase for a missing catalog and dbo for a missing schema.
func getTableNameWithContext(table *sqlengine.Expr, currentDatabase string) string {
	var db, schema string
	if c := table.CatalogName(); c != "" {
		db = c + "."
		if s := table.DbName(); s != "" {
			schema = s + "."
		} else {
			schema = "dbo."
		}
	} else {
		db = currentDatabase + "."
		if s := table.DbName(); s != "" {
			schema = s + "."
		} else {
			schema = "dbo."
		}
	}
	return db + schema + tableNamePart(table)
}

func sortedUnique(names []string) []string {
	set := map[string]bool{}
	out := []string{}
	for _, n := range names {
		if !set[n] {
			set[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func getTablesTSQL(parsed []*sqlengine.Expr, d *sqlengine.Dialect) []string {
	var tables []*sqlengine.Expr
	currentDatabase := ""
	for _, stmt := range parsed {
		if stmt == nil {
			continue
		}
		if stmt.IsA(sqlengine.KUse) {
			if this := stmt.This(); this != nil {
				currentDatabase = this.Name()
			}
		} else {
			tables = append(tables, extractTables(stmt, d)...)
		}
	}
	var names []string
	for _, t := range tables {
		if currentDatabase != "" {
			names = append(names, getTableNameWithContext(t, currentDatabase))
		} else {
			names = append(names, getTableName(t))
		}
	}
	return sortedUnique(names)
}

func getTables(query, dialect string) map[string]any {
	names, err := queryTables(query, dialect)
	if err != nil {
		return map[string]any{"tables": []string{}, "error": err.Error()}
	}
	return map[string]any{"tables": names}
}

// QueryTables returns the tables a query reads, without its CTEs, as UsedTables does without a running parser.
// Where the platform folds case, a part quoted in another case keeps its quotes: raw."events" isn't RAW.EVENTS.
func QueryTables(query, dialect string) ([]string, error) {
	d, err := getDialect(dialect)
	if err != nil {
		return nil, err
	}
	return tablesNamed(query, dialect, func(t *sqlengine.Expr) string { return TableName(t, d) }, nil)
}

// TableName is the name QueryTables gives a table reference.
func TableName(table *sqlengine.Expr, d *sqlengine.Dialect) string {
	if d == nil || (d.NormalizationStrategy != sqlengine.NormUppercase && d.NormalizationStrategy != sqlengine.NormLowercase) {
		return getTableName(table)
	}
	var parts []string
	unquoted := false
	for _, key := range []string{"catalog", "db", "this"} {
		p := table.ArgE(key)
		switch {
		case p == nil:
			continue
		case !p.IsA(sqlengine.KIdentifier):
			return getTableName(table)
		case p.ArgB("quoted") && p.Name() != d.NormalizeIdentifier(sqlengine.ToIdentifier(p.Name(), &unquoted)).Name():
			quoted, err := p.SQL(d.Name, nil)
			if err != nil {
				return getTableName(table)
			}
			parts = append(parts, quoted)
		default:
			parts = append(parts, p.Name())
		}
	}
	return strings.Join(parts, ".")
}

// queryTables preserves typed errors for the in-process caller before command serialization.
func queryTables(query, dialect string) ([]string, error) {
	return tablesNamed(query, dialect, getTableName, nil)
}

func tablesNamed(query, dialect string, name func(*sqlengine.Expr) string, opts *sqlengine.ParseOptions) ([]string, error) {
	d, err := getDialect(dialect)
	if err != nil {
		return nil, err
	}
	parsed, err := d.Parse(query, opts)
	if err != nil {
		// A leftover token can be dialect syntax the parser doesn't implement.
		var pe *sqlengine.ParseError
		var te *sqlengine.TokenError
		if errors.As(err, &te) {
			return nil, &InvalidQueryError{err}
		}
		if errors.As(err, &pe) {
			for _, detail := range pe.Errors {
				if detail.Description != "Invalid expression / Unexpected token" {
					return nil, &InvalidQueryError{err}
				}
			}
		}
		return nil, err
	}
	if dialect == "tsql" || dialect == "synapse" {
		return getTablesTSQL(parsed, d), nil
	}
	var names []string
	for _, stmt := range parsed {
		if stmt == nil {
			continue
		}
		for _, t := range extractTables(stmt, d) {
			names = append(names, name(t))
		}
	}
	return sortedUnique(names), nil
}

// mergeParts joins the identifier (and anonymous function name) parts of a table with dots.
func mergeParts(table *sqlengine.Expr) string {
	var parts []string
	for _, part := range table.Parts() {
		if part.IsA(sqlengine.KIdentifier) {
			parts = append(parts, part.Name())
		} else if part.IsA(sqlengine.KAnonymous) {
			inner := part.Arg("this")
			if ie, ok := inner.(*sqlengine.Expr); ok && ie.IsA(sqlengine.KIdentifier) {
				parts = append(parts, ie.Name())
			} else if s, ok := inner.(string); ok {
				parts = append(parts, s)
			} else if ie != nil {
				parts = append(parts, sqlengine.ExprString(ie))
			}
		}
	}
	return strings.Join(parts, ".")
}
