package sqlengine

import (
	"maps"
	"slices"
	"strings"
	"unicode"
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
	scan := sourceTableScan{query: query, dialect: d, found: map[string]bool{}, created: map[string]bool{}, procedures: map[string][]*procedure{}}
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
	// procedures holds the procedures defined in the script by unqualified
	// name. They only read tables when called.
	procedures map[string][]*procedure
	// conditional reports that the current statement may not run.
	conditional bool
	// removed records local tables the current block body drops or renames.
	removed map[string]bool
	// exits records the local tables at each BREAK or CONTINUE in the
	// current loop body.
	exits *[]loopExit
	// stopped reports that a BREAK, CONTINUE or RETURN made the rest of the
	// current body unreachable.
	stopped               bool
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
	body.conditional = true
	for _, child := range stmt.Expressions() {
		body.statement(child)
	}
	start := maps.Clone(s.created)
	maps.DeleteFunc(start, func(name string, _ bool) bool { return removed[name] })
	handler := *s
	handler.removed = removed
	handler.conditional = true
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
	ends    bool // BREAK and LEAVE end the loop; CONTINUE starts another iteration.
	labeled bool // A labeled exit can also leave an enclosing loop.
}

// A nested body such as a loop can run zero or more times. Another iteration
// starts from the end of the body or a CONTINUE, and the loop can end there
// or at a BREAK. A table stays local only if it is local on every such path.
func (s *sourceTableScan) repeatedBlock(body *Expr) {
	start := s.created
	var ends []map[string]bool
	for {
		var exits []loopExit
		run := *s
		run.created = maps.Clone(start)
		run.exits = &exits
		run.stopped = false
		run.conditional = true
		run.statement(body)
		if !run.stopped {
			exits = append(exits, loopExit{created: run.created})
		}
		next := maps.Clone(start)
		for _, exit := range exits {
			if exit.labeled && s.exits != nil {
				*s.exits = append(*s.exits, exit)
			}
			if exit.ends {
				ends = append(ends, exit.created)
			} else {
				maps.DeleteFunc(next, func(name string, _ bool) bool { return !exit.created[name] })
			}
		}
		if len(next) == len(start) {
			break
		}
		start = next
	}
	after := maps.Clone(start)
	for _, end := range ends {
		maps.DeleteFunc(after, func(name string, _ bool) bool { return !end[name] })
	}
	s.created = after
}

// loopExit records a statement that leaves the rest of the body unreachable.
func (s *sourceTableScan) loopExit(stmt *Expr) bool {
	tsql := s.dialect.Name == "tsql" || s.dialect.Name == "fabric" || s.dialect.Name == "synapse"
	exit := loopExit{ends: true}
	switch {
	case stmt.Is(KReturn):
		// RETURN (SELECT ...) still reads its tables.
		s.visitSourceTables(stmt, map[string]bool{})
		s.stopped = true
		return true
	case stmt.IsA(KLeave, KIterate):
		exit.ends = stmt.Is(KLeave)
		exit.labeled = stmt.This() != nil && !stmt.This().Is(KVar)
	case tsql && stmt.Is(KCommand) && strings.EqualFold(stmt.Name(), "BREAK"):
	case tsql && stmt.Is(KCommand) && strings.EqualFold(stmt.Name(), "CONTINUE"):
		exit.ends = false
	default:
		return false
	}
	if s.exits != nil {
		exit.created = maps.Clone(s.created)
		*s.exits = append(*s.exits, exit)
	}
	s.stopped = true
	return true
}

// Branches share the set of reads, but their local tables may never be created.
func (s *sourceTableScan) branch(stmt *Expr) map[string]bool {
	return s.branchScan(stmt).created
}

func (s *sourceTableScan) branchScan(stmt *Expr) sourceTableScan {
	branch := *s
	branch.created = maps.Clone(s.created)
	branch.conditional = true
	branch.statement(stmt)
	return branch
}

type procedure struct {
	name    []string // Lowercase name, with its qualifiers if any.
	params  []*Expr  // Parameter types, where procedures can be overloaded.
	body    *Expr
	running bool // A procedure can call itself.
}

// defineProcedure records a procedure's body instead of scanning it, since
// creating a procedure doesn't run it. It reports whether stmt was handled.
func (s *sourceTableScan) defineProcedure(stmt *Expr) bool {
	if !stmt.Is(KCreate) || (stmt.KindText() != "PROCEDURE" && stmt.KindText() != "PROC") {
		return false
	}
	body, target := stmt.ArgE("expression"), stmt.This()
	for target.IsA(KStoredProcedure, KUserDefinedFunction) {
		target = target.This()
	}
	if body == nil || target.Name() == "" || (s.dialect.Name == "bigquery" && !disablesStrictMode(stmt)) {
		return false
	}
	// Some dialects parse the statements after the procedure into its body.
	var following []*Expr
	if body.Is(KBlock) {
		statements := body.Expressions()
		end := slices.IndexFunc(statements, func(e *Expr) bool { return e.Is(KEndStatement) }) + 1
		if end == 0 && s.dialect.Name == "mysql" {
			end = 1 // Without BEGIN, the body is a single statement.
		}
		if end > 0 && end < len(statements) {
			following = slices.Clone(statements[end:])
			body.Set("expressions", slices.Clone(statements[:end]))
		}
	}
	name := []string{target.Name()}
	if target.IsA(KTable, KDot) {
		name = nil
		for _, part := range target.Parts() {
			name = append(name, part.Name())
		}
	}
	// A quoted BigQuery name can hold all its parts in one identifier.
	name = strings.Split(strings.ToLower(strings.Join(name, ".")), ".")
	key := name[len(name)-1]
	proc := &procedure{name: name, body: body}
	switch s.dialect.Name {
	case "snowflake", "postgres", "redshift":
		for _, param := range stmt.This().Expressions() {
			proc.params = append(proc.params, param.ArgE("kind"))
		}
	}
	if !s.conditional && !stmt.ArgB("exists") {
		// This definition replaces an earlier one, but not another overload.
		s.procedures[key] = slices.DeleteFunc(s.procedures[key], func(old *procedure) bool {
			return slices.Equal(old.name, name) && slices.EqualFunc(old.params, proc.params, (*Expr).Equal)
		})
	}
	s.procedures[key] = append(s.procedures[key], proc)
	for _, next := range following {
		s.statement(next)
	}
	return true
}

// BigQuery requires the tables in a procedure's body to exist when creating it,
// unless strict mode is off.
func disablesStrictMode(create *Expr) bool {
	properties := create.ArgE("properties")
	if properties == nil {
		return false
	}
	for property := range properties.FindAll(KProperty) {
		if value := property.ArgE("value"); strings.EqualFold(property.Name(), "strict_mode") && value.Is(KBoolean) {
			return !value.ArgB("this")
		}
	}
	return false
}

// callProcedures scans the bodies of the script's own procedures that stmt runs.
func (s *sourceTableScan) callProcedures(stmt *Expr) {
	if len(s.procedures) == 0 {
		return
	}
	for _, target := range s.callTargets(stmt) {
		called := strings.Split(unquoteName.Replace(strings.ToLower(strings.TrimSpace(target))), ".")
		for _, proc := range s.procedures[called[len(called)-1]] {
			// The call doesn't tell overloads apart, so scan every match.
			if !proc.running && matchesQualifiers(proc.name, called) {
				proc.running = true
				s.repeatedBlock(proc.body)
				proc.running = false
			}
		}
	}
}

var unquoteName = strings.NewReplacer(`"`, "", "`", "", "[", "", "]", "")

// callTargets returns the names of the procedures stmt may call.
func (s *sourceTableScan) callTargets(stmt *Expr) []string {
	command := ""
	if stmt.Is(KCommand) {
		command = strings.ToUpper(stmt.Text("this"))
	}
	switch {
	case stmt.Is(KInsert) && stmt.Expression().IsA(KExecute, KExecuteSql):
		return s.callTargets(stmt.Expression())
	case command == "CALL":
		target, _, _ := strings.Cut(stmt.Text("expression"), "(") // Leave out the arguments.
		return []string{target}
	case stmt.Is(KExecute) && stmt.This().Is(KTable) && !strings.EqualFold(stmt.This().Name(), "sp_executesql"):
		return []string{sourceTableName(stmt.This(), "", nil)}
	case stmt.IsA(KExecute, KExecuteSql) || command == "EXEC" || command == "EXECUTE":
		// Dynamic SQL can hold the call in a string.
		var words []string
		for node := range stmt.DFS(nil) {
			words = append(words, strings.FieldsFunc(unquoteName.Replace(node.Text("this")+" "+node.Text("expression")), func(r rune) bool {
				return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("_$#.-", r)
			})...)
		}
		return words
	case s.dialect.Name == "oracle" && stmt.Is(KTransaction):
		// BEGIN p; END; calls p, but parses as a transaction without its name.
		return slices.Sorted(maps.Keys(s.procedures))
	case stmt.Is(KBlock) || stmt.Is(KIfBlock):
		return nil // Their statements are visited one by one.
	}
	// Snowflake can select from a procedure's result: FROM TABLE(p()).
	var functions []string
	for call := range stmt.FindAllDFS(KAnonymous) {
		functions = append(functions, call.Name())
	}
	return functions
}

// matchesQualifiers compares names from the right, as far as both are
// qualified. T-SQL's db..name leaves the schema empty.
func matchesQualifiers(a, b []string) bool {
	for i := 1; i <= min(len(a), len(b)); i++ {
		x, y := a[len(a)-i], b[len(b)-i]
		if x != y && x != "" && y != "" {
			return false
		}
	}
	return true
}

func (s *sourceTableScan) statement(stmt *Expr) {
	if stmt == nil || s.defineProcedure(stmt) {
		return
	}
	s.callProcedures(stmt)
	if stmt.Is(KIfBlock) {
		s.statement(stmt.This())
		// A subsequent read is local only if it is local on every path.
		// Without ELSE, the false path keeps the incoming tables.
		// A path that leaves the body does not reach the next statement.
		thenScan := s.branchScan(stmt.ArgE("true"))
		elseScan := s.branchScan(stmt.ArgE("false"))
		switch {
		case thenScan.stopped && elseScan.stopped:
			s.stopped = true
		case thenScan.stopped:
			s.created = elseScan.created
		case elseScan.stopped:
			s.created = thenScan.created
		default:
			maps.DeleteFunc(thenScan.created, func(name string, _ bool) bool { return !elseScan.created[name] })
			s.created = thenScan.created
		}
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
