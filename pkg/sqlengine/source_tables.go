package sqlengine

import (
	"maps"
	"slices"
	"strings"
)

// SourceTables returns the distinct physical table names read by a SQL script,
// in sorted order. Write targets, table functions and script-local relations
// are excluded. Parsing the whole script first avoids returning partial results.
func SourceTables(query, dialect string) (tables []string, err error) {
	defer recoverToError(&err)
	d, err := GetDialect(dialect)
	if err != nil {
		return nil, err
	}
	stmts, err := d.Parse(query, nil)
	if err != nil {
		return nil, err
	}
	scan := sourceTableScan{query: query, dialect: d, found: map[string]bool{}, created: map[string]bool{}}
	for _, stmt := range stmts {
		scan.statement(stmt)
	}
	return slices.Sorted(maps.Keys(scan.found)), nil
}

type sourceTableScan struct {
	query          string
	queryRunes     []rune
	dialect        *Dialect
	found, created map[string]bool
	// removed records local tables the current block body drops or renames.
	removed map[string]bool
	// exits records the local tables at each BREAK or CONTINUE in the
	// current loop body.
	exits                 *[]loopExit
	database, databaseKey string
}

func (s *sourceTableScan) localKey(table *Expr) string {
	if s.dialect.Name == "bigquery" && strings.EqualFold(table.DbName(), "_SESSION") {
		return normalizedSourceIdentifier(table.This(), s.dialect)
	}
	return sourceTableName(table, s.databaseKey, s.dialect)
}

func (s *sourceTableScan) read(table *Expr) {
	if id := table.This(); s.dialect.Name == "duckdb" && id.ArgB("quoted") && id.posSet() && strings.ContainsAny(id.Name(), "./\\*?") {
		// DuckDB parses a single-quoted file path into an Identifier.
		// Token positions index Unicode code points in the original SQL.
		if s.queryRunes == nil {
			s.queryRunes = []rune(s.query)
		}
		if s.queryRunes[id.posStart] == '\'' {
			return
		}
	}
	name := sourceTableName(table, s.database, nil)
	if name != "" && (len(s.created) == 0 || !s.created[s.localKey(table)]) && !(s.dialect.Name == "bigquery" && strings.EqualFold(table.DbName(), "_SESSION")) {
		s.found[name] = true
	}
}

// A handler can run after any prefix of the body, so a table is local there
// only if no body statement could have removed it. After the block, a table
// is local only if it is local on every exit path.
func (s *sourceTableScan) handledBlock(stmt *Expr, isHandler func(*Expr) bool) {
	removed := map[string]bool{}
	body := *s
	body.created = maps.Clone(s.created)
	body.removed = removed
	for _, child := range stmt.Expressions() {
		body.statement(child)
	}
	start := maps.Clone(s.created)
	maps.DeleteFunc(start, func(name string, _ bool) bool { return removed[name] })
	handler := *s
	handler.removed = removed
	var handled map[string]bool
	for _, child := range stmt.IterExpressions(false) {
		if !isHandler(child) {
			continue
		}
		// Each handler is an alternative path.
		handler.created = start
		tables := handler.branch(child)
		if handled == nil {
			handled = tables
		} else {
			maps.DeleteFunc(handled, func(name string, _ bool) bool { return !tables[name] })
		}
	}
	if handled == nil {
		handled = start
	}
	maps.DeleteFunc(body.created, func(name string, _ bool) bool { return !handled[name] })
	s.created = body.created
	for name := range removed {
		s.remove(name)
	}
}

func (s *sourceTableScan) remove(name string) {
	delete(s.created, name)
	if s.removed != nil {
		s.removed[name] = true
	}
}

type loopExit struct {
	created map[string]bool
	labeled bool // A labeled exit can also leave an enclosing loop.
}

// A nested body such as a loop can run zero or more times and exit at any
// BREAK or CONTINUE. A table stays local afterwards, and at the start of
// another iteration, only if it is local on every exit.
func (s *sourceTableScan) repeatedBlock(body *Expr) {
	start := s.created
	for {
		var exits []loopExit
		run := *s
		run.created = maps.Clone(start)
		run.exits = &exits
		run.statement(body)
		next := maps.Clone(start)
		exits = append(exits, loopExit{created: run.created})
		for _, exit := range exits {
			maps.DeleteFunc(next, func(name string, _ bool) bool { return !exit.created[name] })
			if exit.labeled && s.exits != nil {
				*s.exits = append(*s.exits, exit)
			}
		}
		if len(next) == len(start) {
			break
		}
		start = next
	}
	s.created = start
}

func (s *sourceTableScan) loopExit(stmt *Expr) bool {
	labeled := false
	switch {
	case stmt.IsA(KLeave, KIterate):
		labeled = stmt.This() != nil && !stmt.This().Is(KVar)
	case stmt.Is(KColumn) && (s.dialect.Name == "tsql" || s.dialect.Name == "fabric" || s.dialect.Name == "synapse") &&
		(strings.EqualFold(stmt.Name(), "BREAK") || strings.EqualFold(stmt.Name(), "CONTINUE")):
	default:
		return false
	}
	if s.exits != nil {
		*s.exits = append(*s.exits, loopExit{created: maps.Clone(s.created), labeled: labeled})
	}
	return true
}

// Branches share the set of reads, but their local tables may never be created.
func (s *sourceTableScan) branch(stmt *Expr) map[string]bool {
	branch := *s
	branch.created = maps.Clone(s.created)
	branch.statement(stmt)
	return branch.created
}

func (s *sourceTableScan) statement(stmt *Expr) {
	if stmt == nil {
		return
	}
	if stmt.Is(KIfBlock) {
		s.statement(stmt.This())
		// A subsequent read is local only if it is local on every path.
		// Without ELSE, the false path keeps the incoming tables.
		thenTables := s.branch(stmt.ArgE("true"))
		elseTables := s.branch(stmt.ArgE("false"))
		maps.DeleteFunc(thenTables, func(name string, _ bool) bool { return !elseTables[name] })
		s.created = thenTables
		return
	}
	if stmt.Is(KBlock) {
		isHandler := func(child *Expr) bool { return child.ArgKey() == "exception" || child.ArgKey() == "catch" }
		// Declarations can read tables too.
		for _, child := range stmt.IterExpressions(false) {
			if child.ArgKey() != "expressions" && !isHandler(child) {
				s.branch(child)
			}
		}
		if !stmt.ArgB("exception") && !stmt.ArgB("catch") {
			for _, child := range stmt.Expressions() {
				s.statement(child)
			}
			return
		}
		s.handledBlock(stmt, isHandler)
		return
	}
	if s.loopExit(stmt) {
		return
	}
	if stmt.Is(KUse) && (s.dialect.Name == "tsql" || s.dialect.Name == "fabric" || s.dialect.Name == "synapse") {
		s.database = stmt.This().Name()
		s.databaseKey = normalizedSourceIdentifier(stmt.This().This(), s.dialect)
		return
	}
	s.visitSourceTables(stmt, map[string]bool{})
	// A table or view created here can satisfy later reads in this script.
	first := stmt
	for first.IsA(KSetOperation) {
		first = first.This().Unnest()
	}
	if into := first.ArgE("into"); first.Is(KSelect) && into.Is(KInto) && into.This().Is(KTable) {
		s.created[s.localKey(into.This())] = true
	}
	if stmt.IsA(KCreate, KDrop) && (stmt.KindText() == "TABLE" || stmt.KindText() == "VIEW") {
		target := stmt.This()
		if target.Is(KSchema) {
			target = target.This()
		}
		if target.Is(KTable) {
			name := s.localKey(target)
			if stmt.Is(KDrop) {
				s.remove(name)
			} else if !stmt.ArgB("exists") || stmt.ArgE("properties").Find(KTemporaryProperty) != nil {
				// IF NOT EXISTS may reuse a permanent table, but TEMP still
				// leaves a session-local relation shadowing the permanent one.
				s.created[name] = true
			}
		}
	}
	// Renaming a script-local relation moves it to the new name.
	if stmt.Is(KAlter) && stmt.This().Is(KTable) && s.created[s.localKey(stmt.This())] {
		for _, action := range stmt.ArgL("actions") {
			if !action.Is(KAlterRename) || !action.This().Is(KTable) {
				continue
			}
			renamed := action.This().Copy()
			if renamed.DbName() == "" && renamed.CatalogName() == "" {
				// An unqualified new name stays in the original schema.
				renamed = stmt.This().Copy()
				renamed.Set("this", action.This().This().Copy())
			}
			s.remove(s.localKey(stmt.This()))
			s.created[s.localKey(renamed)] = true
		}
	}
}

// In DELETE d FROM src s JOIN dst d ..., either side of the join can
// be a target. Only compare the DELETE's own table references to its targets.
func isDeleteSource(table, from *Expr, dialect *Dialect) bool {
	stmt := from.Parent()
	targets := stmt.ArgL("tables")
	switch from.ArgKey() {
	case "this":
		if len(targets) == 0 {
			return table != from
		}
	case "using":
		if dialect.Name != "mysql" {
			return true
		}
		// MySQL also accepts DELETE FROM d USING src s JOIN dst d ...
		targets = []*Expr{stmt.This()}
	default:
		return false
	}
	for _, target := range targets {
		if target.DbName() != "" || target.CatalogName() != "" {
			if table.Alias() == "" && sourceTableName(target, "", dialect) == sourceTableName(table, "", dialect) {
				return false
			}
		} else if strings.EqualFold(target.Name(), table.AliasOrName()) {
			return false
		}
	}
	return true
}

func isSourceTable(table *Expr, dialect *Dialect) bool {
	parent := table.Parent()
	for parent.IsA(KSubquery, KParen, KFinal, KTableSample, KLateral, KSchema) {
		table = parent
		parent = table.Parent()
	}
	switch {
	case parent.Is(KJoin):
		if from := parent.Parent(); from.Is(KTable) && from.Parent().Is(KDelete) {
			return isDeleteSource(table, from, dialect)
		}
		return true
	case parent.Is(KDelete):
		return isDeleteSource(table, table, dialect)
	case parent.Is(KCreate):
		return table.ArgKey() == "expression" // CREATE TABLE dst AS src
	case parent.IsA(KFrom, KPivot, KClone, KLikeProperty, KDescribe, KSummarize):
		return true
	case parent.IsA(KPredict, KGenerateEmbedding, KGenerateText, KGenerateTable, KMLTranslate, KMLForecast):
		// BigQuery represents both MODEL and TABLE arguments as tables.
		return table.ArgKey() == "expression"
	case parent.IsA(KAIForecast, KFeaturesAtTime, KGapFill, KVectorSearch):
		return table.ArgKey() == "this" || table.ArgKey() == "query_table"
	case parent.Is(KInsert):
		return table.ArgKey() == "source"
	case parent.Is(KIn):
		// ClickHouse accepts a relation directly after [GLOBAL] IN.
		return dialect.Name == "clickhouse" && table.ArgKey() == "field"
	case parent.Is(KMerge):
		return table.ArgKey() == "using"
	case parent.Is(KCopy):
		if parent.ArgB("kind") {
			// Snowflake COPY INTO @stage FROM table. Stage paths and file
			// literals lack identifier parts and are excluded by sourceTableName.
			return table.ArgKey() == "files"
		}
		return table.ArgKey() == "this" // COPY table [(columns)] TO ...
	default:
		return false
	}
}

// Use dialect-specific casing for scope lookups, retaining the original spelling
// when returning physical names to the caller.
func normalizedSourceIdentifier(id *Expr, dialect *Dialect) string {
	if dialect == nil || !id.Is(KIdentifier) {
		return id.Name()
	}
	return dialect.NormalizeIdentifier(id.Copy()).Name()
}

func sourceTableName(table *Expr, database string, dialect *Dialect) string {
	parts := []string{}
	for _, part := range table.Parts() {
		if !part.Is(KIdentifier) || part.ArgB("temporary") || part.ArgB("global_") {
			return ""
		}
		parts = append(parts, normalizedSourceIdentifier(part, dialect))
	}
	if table.This().Is(KDot) && len(parts) >= 3 {
		if database != "" && len(parts) == 3 {
			// T-SQL also accepts server.database..table.
			parts = slices.Insert(parts, 2, "dbo")
		}
		return strings.Join(parts, ".")
	}
	if database != "" {
		catalog := normalizedSourceIdentifier(table.ArgE("catalog"), dialect)
		if catalog == "" {
			catalog = database
		}
		schema := normalizedSourceIdentifier(table.ArgE("db"), dialect)
		if schema == "" {
			schema = "dbo"
		}
		return catalog + "." + schema + "." + normalizedSourceIdentifier(table.This(), dialect)
	}
	return strings.Join(parts, ".")
}

// Walk ordinary SQL iteratively. A WITH opens a lexical scope: visit each
// definition with its visible CTEs, then visit the query body with all of them.
// Qualified references can never be shadowed by a CTE.
func (s *sourceTableScan) visitSourceTables(root *Expr, visible map[string]bool) {
	dialect := s.dialect
	nestedScope := func(n *Expr) bool { return n.Is(KBlock) || n.ArgE("with_") != nil }
	for node := range root.DFS(nestedScope) {
		if node.Is(KBlock) {
			s.repeatedBlock(node)
			continue
		}
		with := node.ArgE("with_")
		if with == nil {
			table := node
			switch {
			case node.Is(KTable) && isSourceTable(node, dialect):
			case dialect.Name == "clickhouse" && node.Is(KColumn) && node.Parent().Is(KIn) && node.ArgKey() == "field":
				// ClickHouse accepts a relation directly after [GLOBAL] IN.
				table = New(KTable, "this", node.This().Copy(), "db", node.ArgE("table").Copy(), "catalog", node.ArgE("db").Copy())
			default:
				continue
			}
			if table.DbName() != "" || table.CatalogName() != "" || len(visible) == 0 || !visible[normalizedSourceIdentifier(table.This(), dialect)] {
				s.read(table)
			}
			continue
		}
		local := maps.Clone(visible)
		recursive := with.ArgB("recursive")
		// WITH RECURSIVE also permits forward references on these platforms.
		if recursive && (dialect.Name == "bigquery" || dialect.Name == "postgres") {
			for _, cte := range with.Expressions() {
				local[normalizedSourceIdentifier(cte.ArgE("alias").This(), dialect)] = true
			}
		}
		for _, cte := range with.Expressions() {
			name := normalizedSourceIdentifier(cte.ArgE("alias").This(), dialect)
			// These dialects also support recursive unions without RECURSIVE.
			implicitRecursive := dialect.Name == "tsql" || dialect.Name == "fabric" || dialect.Name == "synapse" || dialect.Name == "snowflake" || dialect.Name == "oracle"
			if recursive || implicitRecursive && cte.This().IsA(KSetOperation) {
				local[name] = true
			}
			s.visitSourceTables(cte, local)
			local[name] = true
		}
		for _, child := range node.IterExpressions(false) {
			if child != with {
				s.visitSourceTables(child, local)
			}
		}
	}
}
