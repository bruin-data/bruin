package sqlparser

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// Re-parsing cannot detect clauses the generator dropped. Treat its warnings as
// errors before returning SQL that Bruin will execute.
func rewriteOptions() *sqlengine.GenerateOptions {
	raise := sqlengine.ErrorLevelRaise
	return &sqlengine.GenerateOptions{UnsupportedLevel: &raise}
}

// attrErr is the error for calling a query builder (limit, with_, ...) on a node that is not a
// query. The message keeps its historical wording ("'<kind>' object has no attribute '<attr>'").
func attrErr(e *sqlengine.Expr, attr string) error {
	name := "NoneType"
	if e != nil {
		name = e.Kind().Name()
	}
	return &pyError{fmt.Sprintf("'%s' object has no attribute '%s'", name, attr)}
}

// ---------------------------------------------------------------------------
// Table renaming
// ---------------------------------------------------------------------------

type tablePath struct {
	catalog, schema, table *string
}

func splitTablePath(name string) tablePath {
	parts := strings.Split(name, ".")
	p := tablePath{}
	switch len(parts) {
	case 3:
		p.catalog, p.schema, p.table = &parts[0], &parts[1], &parts[2]
	case 2:
		p.schema, p.table = &parts[0], &parts[1]
	default:
		n := name
		p.table = &n
	}
	return p
}

// tableRename is one entry of a rename mapping. parts is how many name parts its source has.
type tableRename struct {
	src, dst tablePath
	parts    int
}

func (r tableRename) matches(table *sqlengine.Expr) bool {
	return table.Name() != "" && table.Name() == *r.src.table &&
		(r.src.schema == nil || *r.src.schema == table.DbName()) &&
		(r.src.catalog == nil || *r.src.catalog == table.CatalogName())
}

// tableRenames returns the entries of a mapping, most qualified source first, so that a table is
// renamed by the entry that names it most precisely.
func tableRenames(mapping map[string]string) []tableRename {
	renames := make([]tableRename, 0, len(mapping))
	for from, to := range mapping {
		r := tableRename{src: splitTablePath(from), dst: splitTablePath(to), parts: 1}
		if r.src.schema != nil {
			r.parts++
		}
		if r.src.catalog != nil {
			r.parts++
		}
		renames = append(renames, r)
	}
	sort.Slice(renames, func(i, j int) bool {
		if renames[i].parts != renames[j].parts {
			return renames[i].parts > renames[j].parts
		}
		return *renames[i].src.table < *renames[j].src.table
	})
	return renames
}

// apply renames table. A table whose own name changes keeps the old one as its alias where an alias
// is allowed, unless it has one already.
func (r tableRename) apply(table *sqlengine.Expr, d *sqlengine.Dialect) error {
	this, ok := table.Arg("this").(*sqlengine.Expr)
	if !ok || this == nil {
		// The table's name is not an expression (nil or a raw string), so it can't be renamed.
		return &pyError{fmt.Sprintf("'%s' object has no attribute 'set'", pyTypeName(table.Arg("this")))}
	}
	set := func(key string, name *string) {
		if name == nil {
			table.Set(key, nil)
		} else if old := table.ArgE(key); old == nil || old.Name() != *name {
			table.Set(key, renamedIdentifier(*name, old))
		}
	}
	set("db", r.dst.schema)
	if r.dst.catalog != nil || r.dst.schema == nil {
		set("catalog", r.dst.catalog)
	}
	if *r.src.table == *r.dst.table {
		return nil
	}
	if table.Alias() == "" && takesAlias(table, d) {
		table.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", tableAliasIdentifier(*r.src.table, this)))
	}
	if this.IsA(sqlengine.KIdentifier) {
		this.Set("quoted", renamedIdentifier(*r.dst.table, this).Arg("quoted"))
	}
	this.Set("this", *r.dst.table)
	return nil
}

// replaceTableReferences renames the tables in query according to a mapping of old to new
// (dotted) table names, and drops the db / catalog from column references to mapped tables. Each
// reference is renamed at most once, by the most qualified entry that matches it, so a new name
// that is also an old one is not renamed again. References to a CTE are left alone. Renamed parts
// and aliases are quoted like the names they replace.
func replaceTableReferences(query, dialectName string, mappingAny any) (any, error) {
	d, err := getDialect(dialectName)
	if err != nil {
		return nil, err
	}
	statements, err := d.Parse(query, nil)
	if err != nil {
		return nil, err
	}
	parsed := make([]*sqlengine.Expr, 0, len(statements))
	for _, stmt := range statements {
		if stmt != nil { // nil is an empty statement, as in "SELECT 1;;"
			parsed = append(parsed, stmt)
		}
	}
	if len(parsed) == 0 {
		return map[string]any{"query": query, "error": nil}, nil
	}
	var mapping map[string]string
	switch m := mappingAny.(type) {
	case map[string]string:
		mapping = m
	case map[string]any:
		mapping = make(map[string]string, len(m))
		for k, v := range m {
			mapping[k] = str(v)
		}
	}
	renames := tableRenames(mapping)

	for _, pq := range parsed {
		var tables, sourceNames, sources []*sqlengine.Expr // sourceNames[i] refers to sources[i]
		for table := range pq.FindAll(sqlengine.KTable) {
			if isInArrayColumn(table) || isCTEReference(table, d) {
				continue
			}
			if source := namedSource(table, d); source != nil {
				sourceNames, sources = append(sourceNames, table), append(sources, source)
			} else {
				tables = append(tables, table)
			}
		}
		if mapping == nil && len(tables) > 0 {
			return nil, &pyError{"'NoneType' object has no attribute 'items'"}
		}
		type renamedTarget struct{ stmt, table, oldName *sqlengine.Expr }
		var targets []renamedTarget
		for _, table := range tables {
			for _, r := range renames {
				if r.matches(table) {
					oldName := table.This().Copy()
					if err := r.apply(table, d); err != nil {
						return nil, err
					}
					if stmt := writeStatement(table); stmt != nil && table.Alias() == "" && table.Name() != oldName.Name() {
						targets = append(targets, renamedTarget{stmt, table, oldName})
					}
					break
				}
			}
		}
		for i, table := range sourceNames {
			if table.DbName() == "" {
				continue
			}
			// A table with an alias, such as the old name it may have now, has no other name.
			var db, catalog *sqlengine.Expr
			if sources[i].Alias() == "" {
				db, catalog = sources[i].ArgE("db").Copy(), sources[i].ArgE("catalog").Copy()
			}
			table.Set("db", db)
			table.Set("catalog", catalog)
		}

		for columnNode := range pq.FindAll(sqlengine.KColumn) {
			colTable := columnNode.Text("table")
			if colTable == "" {
				continue
			}
			colSchema := columnNode.Text("db")
			colCatalog := columnNode.Text("catalog")
			if colSchema == "" && colCatalog == "" {
				continue
			}
			if mapping == nil {
				return nil, &pyError{"'NoneType' object is not iterable"}
			}
			for _, r := range renames {
				if colTable != *r.src.table {
					continue
				}
				if r.src.schema != nil && colSchema != "" && colSchema != *r.src.schema {
					continue
				}
				if r.src.catalog != nil && colCatalog != "" && colCatalog != *r.src.catalog {
					continue
				}
				columnNode.Set("db", nil)
				columnNode.Set("catalog", nil)
				break
			}
		}

		for _, t := range targets {
			renameTargetColumns(t.stmt, t.table, t.oldName, d)
		}

		if dialectName == "tsql" || dialectName == "synapse" {
			preserveTSQLInferredAliasCase(pq)
		}
	}

	outs := make([]string, 0, len(parsed))
	for _, pq := range parsed {
		s, err := d.GenerateOwned(pq, rewriteOptions())
		if err != nil {
			return nil, err
		}
		outs = append(outs, s)
	}
	return map[string]any{"query": strings.Join(outs, "; "), "error": nil}, nil
}

// renamedIdentifier returns the identifier that replaces old, which is nil when the table had no
// such part. It is quoted when old was, since quoting decides the case and the characters a name
// may have, or when only the new name needs quotes.
func renamedIdentifier(name string, old *sqlengine.Expr) *sqlengine.Expr {
	id := sqlengine.ToIdentifier(name, nil)
	if old != nil {
		oldNeedsQuotes := sqlengine.ToIdentifier(old.Name(), nil).ArgB("quoted")
		id.Set("quoted", old.ArgB("quoted") || (id.ArgB("quoted") && !oldNeedsQuotes))
	}
	return id
}

// tableAliasIdentifier returns the alias that keeps the old name of a renamed table, so column
// references to it still resolve. BigQuery allows unquoted dashes in table paths, but not in
// aliases.
func tableAliasIdentifier(name string, old *sqlengine.Expr) *sqlengine.Expr {
	quoted := old.ArgB("quoted") || (old.IsA(sqlengine.KIdentifier) && strings.Contains(name, "-"))
	return sqlengine.ToIdentifier(name, &quoted)
}

// preserveTSQLInferredAliasCase gives the aliases that T-SQL output qualification adds to derived
// table columns the exact case and quoting of their source column. User-written aliases are left
// alone.
func preserveTSQLInferredAliasCase(q *sqlengine.Expr) {
	userAliases := make(map[*sqlengine.Expr]struct{})
	for alias := range q.FindAll(sqlengine.KAlias) {
		userAliases[alias] = struct{}{}
	}
	for _, node := range q.FindAllList(sqlengine.KCTE, sqlengine.KSubquery) {
		sqlengine.QualifyDerivedTableOutputsTSQL(node)
	}
	for alias := range q.FindAll(sqlengine.KAlias) {
		if _, ok := userAliases[alias]; ok {
			continue
		}
		aliasIdent := alias.ArgE("alias")
		if !aliasIdent.IsA(sqlengine.KIdentifier) {
			continue
		}
		source := alias.This()
		var sourceIdent *sqlengine.Expr
		if source.IsA(sqlengine.KColumn) && source.This().IsA(sqlengine.KIdentifier) {
			sourceIdent = source.This()
		} else if source.IsA(sqlengine.KIdentifier) {
			sourceIdent = source
		}
		if sourceIdent == nil {
			continue
		}
		if pyLower(aliasIdent.Name()) != pyLower(sourceIdent.Name()) {
			continue
		}
		if aliasIdent.Name() == sourceIdent.Name() {
			continue
		}
		aliasIdent.Set("this", sourceIdent.Name())
		if sourceIdent.HasArgKey("quoted") {
			aliasIdent.Set("quoted", sourceIdent.Arg("quoted"))
		}
	}
}

// ---------------------------------------------------------------------------
// add-limit / is-single-select
// ---------------------------------------------------------------------------

// parseSingleStatement parses query like ParseOne, but ignores empty statements after the first, such
// as a comment after the final semicolon.
func parseSingleStatement(query string, d *sqlengine.Dialect) (*sqlengine.Expr, error) {
	statements, err := d.Parse(query, nil)
	if err == nil {
		if statements = nonEmptyStatements(statements); len(statements) == 1 {
			return statements[0], nil
		}
	}
	return d.ParseOne(query, nil)
}

func nonEmptyStatements(statements []*sqlengine.Expr) []*sqlengine.Expr {
	out := make([]*sqlengine.Expr, 0, len(statements))
	for _, stmt := range statements {
		if stmt != nil && !stmt.IsA(sqlengine.KSemicolon) {
			out = append(out, stmt)
		}
	}
	return out
}

// addLimit caps the rows a query returns at limit. A smaller limit in the query is kept.
func addLimit(query string, limit int, dialectName string) (any, error) {
	d, err := getDialect(dialectName)
	if err != nil {
		return map[string]any{"error": "cannot parse query"}, nil //nolint:nilerr // reported in the response's error field
	}
	parsed, err := parseSingleStatement(query, d)
	if err != nil {
		return nil, err
	}
	if !parsed.IsA(sqlengine.KQuery) {
		return nil, attrErr(parsed, "limit")
	}
	out, err := d.GenerateOwned(sqlengine.QueryCapRows(parsed, limit, d), rewriteOptions())
	if err != nil {
		return nil, err
	}
	return map[string]any{"query": out}, nil
}

func isSingleSelectQuery(query, dialectName string) map[string]any {
	if pyStrip(query) == "" {
		return map[string]any{"is_single_select": false, "error": "cannot parse query"}
	}
	d, err := getDialect(dialectName)
	if err != nil {
		return map[string]any{"is_single_select": false, "error": err.Error()}
	}
	stmts, err := d.Parse(query, nil)
	if err != nil {
		return map[string]any{"is_single_select": false, "error": err.Error()}
	}
	if len(stmts) == 0 {
		return map[string]any{"is_single_select": false, "error": "cannot parse query"}
	}
	if nonEmpty := nonEmptyStatements(stmts); len(nonEmpty) > 0 {
		stmts = nonEmpty
	}
	if len(stmts) == 1 {
		return map[string]any{"is_single_select": stmts[0].IsA(sqlengine.KSelect, sqlengine.KQuery), "error": ""}
	}
	return map[string]any{"is_single_select": false, "error": ""}
}

// ---------------------------------------------------------------------------
// Unit test helpers: extract-select / select-cte / freeze-time / add-ctes
// ---------------------------------------------------------------------------

func parseOneForUnitTest(query, dialectName string) (*sqlengine.Dialect, *sqlengine.Expr, map[string]any) {
	if pyStrip(query) == "" {
		return nil, nil, map[string]any{"error": "cannot parse query"}
	}
	d, err := getDialect(dialectName)
	if err != nil {
		return nil, nil, map[string]any{"error": err.Error()}
	}
	parsed, err := d.ParseOne(query, nil)
	if err != nil {
		return nil, nil, map[string]any{"error": err.Error()}
	}
	if parsed == nil {
		return nil, nil, map[string]any{"error": "cannot parse query"}
	}
	return d, parsed, nil
}

var writeKinds = []sqlengine.Kind{sqlengine.KInsert, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KMerge}

// preserveFabricDerivedColumnCase aliases the bare column projections of CTEs and subqueries that
// have no column list to their own name (keeping their quoting), so Fabric keeps their case.
func preserveFabricDerivedColumnCase(e *sqlengine.Expr) {
	for derived := range e.FindAll(sqlengine.KCTE, sqlengine.KSubquery) {
		alias := derived.ArgE("alias")
		if alias.IsA(sqlengine.KTableAlias) && len(alias.ArgL("columns")) > 0 {
			continue
		}
		for _, projection := range derived.This().Selects() {
			if projection.IsA(sqlengine.KColumn) && projection.Alias() == "" {
				quoted := projection.This().ArgB("quoted")
				projection.Replace(sqlengine.AliasWithQuote(projection.Copy(), projection.Name(), quoted))
			}
		}
	}
}

func extractSelect(query, dialectName string) map[string]any {
	d, parsed, errResp := parseOneForUnitTest(query, dialectName)
	if errResp != nil {
		return errResp
	}
	inner := parsed
	if parsed.IsA(sqlengine.KCreate, sqlengine.KInsert) {
		inner = parsed.Expression()
		if inner == nil {
			return map[string]any{"error": "asset has no SELECT to unit test"}
		}
	}
	if !inner.IsA(sqlengine.KQuery) {
		return map[string]any{"error": "asset is not a SELECT and has no inner SELECT to unit test"}
	}
	if inner.Arg("into") != nil {
		inner.Set("into", nil)
	}
	if inner.Find(writeKinds...) != nil {
		return map[string]any{"error": "asset contains a write statement and cannot be unit tested read-only"}
	}
	if dialectName == "fabric" {
		preserveFabricDerivedColumnCase(inner)
	}
	out, err := d.GenerateOwned(inner, rewriteOptions())
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
}

func selectCTE(query, dialectName, cteName string) map[string]any {
	d, parsed, errResp := parseOneForUnitTest(query, dialectName)
	if errResp != nil {
		return errResp
	}
	with := parsed.ArgE("with_")
	if with == nil {
		return map[string]any{"error": "the query defines no CTEs to assert"}
	}
	var target *sqlengine.Expr
	var available []string
	for _, cte := range with.Expressions() {
		name := cte.AliasOrName()
		available = append(available, name)
		if pyLower(name) == pyLower(cteName) {
			target = cte.ArgE("alias").This()
		}
	}
	if target == nil {
		quoted := make([]string, len(available))
		for i, a := range available {
			quoted[i] = sqlengine.PyRepr(a)
		}
		return map[string]any{"error": fmt.Sprintf("no CTE named %s in the query (available: [%s])", sqlengine.PyRepr(cteName), strings.Join(quoted, ", "))}
	}
	// Copy just the identifier: its original parent is still in the WITH clause.
	table := sqlengine.New(sqlengine.KTable, "this", target.Copy())
	selection := sqlengine.New(sqlengine.KSelect, "with_", with,
		"expressions", []*sqlengine.Expr{sqlengine.Star()}, "from_", sqlengine.New(sqlengine.KFrom, "this", table))
	out, err := d.GenerateOwned(selection, rewriteOptions())
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
}

func freezeTime(query, dialectName, executionTime string, tzAware bool) map[string]any {
	if executionTime == "" {
		return map[string]any{"error": "execution_time is required"}
	}
	d, parsed, errResp := parseOneForUnitTest(query, dialectName)
	if errResp != nil {
		return errResp
	}
	normalizedTime := executionTime
	if tzAware {
		normalizedTime = normalizeExecutionTimeUTC(executionTime)
	}
	pieces := strings.Split(strings.ReplaceAll(normalizedTime, "T", " "), " ")
	datePart := pieces[0]
	timePart := "00:00:00"
	if len(pieces) > 1 {
		timePart = pieces[1]
	}
	frozen := parsed.Transform(func(n *sqlengine.Expr) *sqlengine.Expr {
		switch {
		case tzAware && n.IsA(sqlengine.KLocaltimestamp):
			return sqlengine.CastToType(sqlengine.LiteralString(datePart+" "+timePart), "TIMESTAMP")
		case n.IsA(sqlengine.KCurrentTimestamp) || (tzAware && isCurrentTimestampFunc(n)):
			if tzAware {
				return sqlengine.CastToType(sqlengine.LiteralString(datePart+" "+timePart+"+00"), "TIMESTAMPTZ")
			}
			return sqlengine.CastToType(sqlengine.LiteralString(executionTime), "TIMESTAMP")
		case n.IsA(sqlengine.KCurrentDate):
			return sqlengine.CastToType(sqlengine.LiteralString(datePart), "DATE")
		case n.IsA(sqlengine.KCurrentTime) || (tzAware && n.IsA(sqlengine.KLocaltime)):
			return sqlengine.CastToType(sqlengine.LiteralString(timePart), "TIME")
		}
		return n
	}, true)
	out, err := d.GenerateOwned(frozen, rewriteOptions())
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
}

// isCurrentTimestampFunc reports whether n is a zero-argument DuckDB function
// call that returns the current timestamp but the parser keeps as an anonymous
// function, such as NOW() (which MySQL NOW() and ClickHouse now() transpile to).
func isCurrentTimestampFunc(n *sqlengine.Expr) bool {
	if !n.IsA(sqlengine.KAnonymous) || len(n.Expressions()) != 0 {
		return false
	}
	switch strings.ToUpper(n.Name()) {
	case "NOW", "GET_CURRENT_TIMESTAMP", "TRANSACTION_TIMESTAMP":
		return true
	}
	return false
}

func normalizeExecutionTimeUTC(raw string) string {
	trimmed := strings.TrimSpace(raw)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04Z07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04Z07:00",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC().Format("2006-01-02 15:04:05.999999")
		}
	}
	return trimmed
}

func addCTEs(query, dialectName string, ctesAny any) map[string]any {
	d, parsed, errResp := parseOneForUnitTest(query, dialectName)
	if errResp != nil {
		return errResp
	}
	type cte struct{ name, query string }
	var ctes []cte
	switch cs := ctesAny.(type) {
	case []CTE:
		for _, c := range cs {
			ctes = append(ctes, cte{c.Name, c.Query})
		}
	case []any:
		for _, c := range cs {
			m, _ := c.(map[string]any)
			ctes = append(ctes, cte{str(m["name"]), str(m["query"])})
		}
	}
	result, err := func() (out *sqlengine.Expr, err error) {
		existing := parsed.ArgE("with_")
		if existing != nil {
			var newNodes []*sqlengine.Expr
			for _, c := range ctes {
				body, err := d.ParseOne(c.query, nil)
				if err != nil {
					return nil, err
				}
				newNodes = append(newNodes, sqlengine.NewCTE(body, c.name))
			}
			existing.Set("expressions", append(newNodes, existing.Expressions()...))
			return parsed, nil
		}
		cur := parsed
		for _, c := range ctes {
			// Only queries, INSERT and UPDATE take a WITH clause.
			if !cur.IsA(sqlengine.KQuery, sqlengine.KInsert, sqlengine.KUpdate) {
				return nil, attrErr(cur, "with_")
			}
			next, err := sqlengine.QueryWithBuild(cur, c.name, c.query, d)
			if err != nil {
				return nil, err
			}
			cur = next
		}
		return cur, nil
	}()
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	out, err := d.GenerateOwned(result, rewriteOptions())
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
}

// ---------------------------------------------------------------------------
// read-only classification
// ---------------------------------------------------------------------------

var readOnlyRootKinds = []sqlengine.Kind{
	sqlengine.KSelect, sqlengine.KUnion, sqlengine.KIntersect, sqlengine.KExcept, sqlengine.KSubquery, sqlengine.KShow, sqlengine.KDescribe,
}

var readOnlyForbiddenKinds = []sqlengine.Kind{
	sqlengine.KDDL, sqlengine.KDML, sqlengine.KDrop, sqlengine.KAlter, sqlengine.KTruncateTable, sqlengine.KGrant, sqlengine.KRevoke,
	sqlengine.KExecute, sqlengine.KTransaction, sqlengine.KCommit, sqlengine.KRollback, sqlengine.KUse, sqlengine.KPragma,
	sqlengine.KInto, sqlengine.KLock, sqlengine.KCommand, sqlengine.KNextValueFor,
}

func isReadOnlyQuery(query, dialectName string) map[string]any {
	return checkReadOnlyQuery(query, dialectName, nil)
}

// blockedFunctions allows every function call except the listed names; nil keeps the strict policy.
type blockedFunctions []string

func (b blockedFunctions) blocks(name string) bool {
	name = strings.ToLower(name)
	for _, blocked := range b {
		if prefix, ok := strings.CutSuffix(blocked, "*"); ok {
			if strings.HasPrefix(name, prefix) {
				return true
			}
		} else if name == blocked {
			return true
		}
	}
	return false
}

func checkReadOnlyQuery(query, dialectName string, blocked blockedFunctions) map[string]any {
	if strings.Contains(query, "\x00") {
		return map[string]any{"is_read_only": false, "error": ""}
	}
	d, err := getDialect(dialectName)
	if err != nil {
		return map[string]any{"is_read_only": false, "error": err.Error()}
	}
	if dialectName == dialectSnowflake {
		toks, err := d.Tokenize(query)
		if err != nil {
			return map[string]any{"is_read_only": false, "error": err.Error()}
		}
		for _, t := range toks {
			if t.Type == sqlengine.TK_DARROW {
				return map[string]any{"is_read_only": false, "error": ""}
			}
		}
	}
	if blocked != nil {
		toks, err := d.Tokenize(query)
		if err != nil {
			return map[string]any{"is_read_only": false, "error": err.Error()}
		}
		if hasUnicodeEscapePrefix(toks) {
			return map[string]any{"is_read_only": false, "error": ""}
		}
	}
	parsed, err := d.Parse(query, nil)
	if err != nil {
		return map[string]any{"is_read_only": false, "error": err.Error()}
	}
	var stmts []*sqlengine.Expr
	for _, s := range parsed {
		if s != nil && !s.IsA(sqlengine.KSemicolon) {
			stmts = append(stmts, s)
		}
	}
	if len(stmts) == 0 {
		return map[string]any{"is_read_only": false, "error": "cannot parse empty query"}
	}
	for _, s := range stmts {
		ok, err := isReadOnlyStatement(s, d, dialectName, blocked)
		if err != nil {
			return map[string]any{"is_read_only": false, "error": err.Error()}
		}
		if !ok {
			return map[string]any{"is_read_only": false, "error": ""}
		}
	}
	return map[string]any{"is_read_only": true, "error": ""}
}

// hasUnicodeEscapePrefix reports a U& prefix, which PostgreSQL decodes into names the parser cannot match.
func hasUnicodeEscapePrefix(toks []*sqlengine.Token) bool {
	for i := 0; i+2 < len(toks); i++ {
		if toks[i].Type == sqlengine.TK_VAR && strings.EqualFold(toks[i].Text, "u") &&
			toks[i+1].Type == sqlengine.TK_AMP && toks[i].End+1 == toks[i+1].Start && toks[i+1].End+1 == toks[i+2].Start {
			return true
		}
	}
	return false
}

func isReadOnlyStatement(stmt *sqlengine.Expr, d *sqlengine.Dialect, dialectName string, blocked blockedFunctions) (bool, error) {
	if stmt.IsA(sqlengine.KCommand) && (dialectName == dialectSnowflake || blocked != nil) {
		if pyUpper(stmt.Name()) != "EXPLAIN" || !stmt.Expression().IsA(sqlengine.KLiteral) {
			return false, nil
		}
		explained, err := d.Parse(stmt.Expression().ThisS(), nil)
		if err != nil {
			return false, err
		}
		if len(explained) != 1 || !explained[0].IsA(sqlengine.KQuery) {
			return false, nil
		}
		return isReadOnlyStatement(explained[0], d, dialectName, blocked)
	}
	if !stmt.IsA(readOnlyRootKinds...) {
		return false, nil
	}
	for node := range stmt.Walk(true, nil) {
		if node.IsA(readOnlyForbiddenKinds...) {
			return false, nil
		}
		if blocked != nil {
			if node.IsA(sqlengine.KAnonymous) && blocked.blocks(node.Name()) {
				return false, nil
			}
		} else if dialectName != dialectSnowflake && node.IsA(sqlengine.KAnonymous) {
			return false, nil
		}
		if node.IsA(sqlengine.KParameterizedAgg) && !sqlengine.IsClickHouseAggregate(node.Name()) {
			return false, nil // f(...)(...) of an unknown function
		}
		if node.IsA(sqlengine.KDynamicIdentifier) && node.Arg("expressions") != nil {
			return false, nil
		}
		if node.IsA(sqlengine.KColumn) && pyUpper(node.Name()) == "NEXTVAL" {
			return false, nil
		}
		if blocked == nil && dialectName != dialectSnowflake && node.IsA(sqlengine.KFunc) && node.Parent().IsA(sqlengine.KDot) {
			return false, nil
		}
	}
	return true, nil
}

func pyUpper(s string) string { return sqlengine.PyUpper(s) }

// pyTypeName names the type of a raw argument value for error messages: NoneType, str or the
// expression kind.
func pyTypeName(v any) string {
	switch x := v.(type) {
	case nil:
		return "NoneType"
	case string:
		return "str"
	case *sqlengine.Expr:
		return x.Kind().Name()
	}
	return fmt.Sprintf("%T", v)
}
