package sqlparser

import (
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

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

// replaceTableReferences renames the tables in query according to a mapping of old to new
// (dotted) table names, and drops the db / catalog from column references to mapped tables. A
// renamed table without an alias keeps its old name as the alias.
//
// The renames are written back as edits to the query's own text, so everything outside a renamed
// table name, an added alias or a dropped column qualifier is kept byte for byte: formatting,
// comments, hints and platform syntax the generator can't write back. The edited query must
// parse to the renamed tree; when it doesn't, or a renamed name has no source position, the
// renamed tree is generated instead.
func replaceTableReferences(query, dialectName string, mappingAny any) (any, error) {
	d, err := getDialect(dialectName)
	if err != nil {
		return nil, err
	}
	parsed, err := d.Parse(query, nil)
	if err != nil {
		return nil, err
	}
	var keys []string
	var mapping map[string]string
	mappingIsNil := false
	switch m := mappingAny.(type) {
	case nil:
		mappingIsNil = true
	case map[string]string:
		if m == nil {
			mappingIsNil = true
		}
		mapping = m
	case map[string]any:
		mapping = map[string]string{}
		for k, v := range m {
			mapping[k] = str(v)
		}
	}
	for k := range mapping {
		keys = append(keys, k)
	}
	// Apply the mapping in sorted key order, so overlapping entries resolve deterministically.
	sortStrings(keys)

	edits := &sourceEdits{query: query, dialect: d}
	for _, pq := range parsed {
		if pq == nil {
			return nil, &pyError{"'NoneType' object has no attribute 'find_all'"}
		}
		// retargets maps the old name of a renamed write target to the target, for the column
		// qualifiers that use it.
		retargets := map[string]*sqlengine.Expr{}
		for tableNode := range pq.FindAll(sqlengine.KTable) {
			if mappingIsNil {
				return nil, &pyError{"'NoneType' object has no attribute 'items'"}
			}
			nameStart, nameEnd, hasName := span(tableNode.Arg("catalog"), tableNode.Arg("db"), tableNode.Arg("this"))
			hadAlias := tableNode.Alias() != ""
			oldName := tableNode.Name()
			target := isWriteTarget(tableNode)
			renamed := false
			for _, tableName := range keys {
				newTableName := mapping[tableName]
				src := splitTablePath(tableName)
				if tableNode.Name() != *src.table {
					continue
				}
				if src.schema != nil && *src.schema != tableNode.DbName() {
					continue
				}
				if src.catalog != nil && *src.catalog != tableNode.CatalogName() {
					continue
				}
				dst := splitTablePath(newTableName)
				thisNode, ok := tableNode.Arg("this").(*sqlengine.Expr)
				if !ok || thisNode == nil {
					// The table's name is not an expression (nil or a raw string), so it can't be
					// renamed.
					return nil, &pyError{fmt.Sprintf("'%s' object has no attribute 'set'", pyTypeName(tableNode.Arg("this")))}
				}
				thisNode.Set("this", *dst.table)
				if dst.schema != nil {
					tableNode.Set("db", *dst.schema)
				} else {
					tableNode.Set("db", nil)
				}
				if dst.catalog != nil {
					tableNode.Set("catalog", *dst.catalog)
				} else if dst.schema == nil {
					tableNode.Set("catalog", nil)
				}
				// A write target gets no alias: several dialects reject one there (INSERT INTO t AS
				// x, CREATE TABLE t AS x AS ...), and the columns that name it are renamed instead.
				if !target && tableNode.Alias() == "" && *src.table != *dst.table {
					tableNode.Set("alias", *src.table)
				}
				renamed = true
			}
			if !renamed {
				continue
			}
			if target && !hadAlias && tableNode.Name() != oldName {
				retargets[oldName] = tableNode
			}
			if !hasName {
				edits.failed = true
				continue
			}
			name := sqlengine.New(sqlengine.KTable, "this", argCopy(tableNode.Arg("this")))
			for _, k := range []string{"db", "catalog"} {
				if v := tableNode.Arg(k); v != nil {
					name.Set(k, argCopy(v))
				}
			}
			edits.replace(nameStart, nameEnd+1, name)
			if !hadAlias && tableNode.Alias() != "" {
				edits.addAlias(tableNode, nameStart, nameEnd)
			}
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
			if mappingIsNil {
				return nil, &pyError{"'NoneType' object is not iterable"}
			}
			for _, tableName := range keys {
				src := splitTablePath(tableName)
				if colTable != *src.table {
					continue
				}
				if src.schema != nil && colSchema != "" && colSchema != *src.schema {
					continue
				}
				if src.catalog != nil && colCatalog != "" && colCatalog != *src.catalog {
					continue
				}
				// Drop the text from the first qualifier up to the table qualifier.
				qualStart, _, hasQual := span(columnNode.Arg("catalog"), columnNode.Arg("db"))
				tableStart, _, hasTable := span(columnNode.Arg("table"))
				if hasQual && hasTable && qualStart < tableStart {
					edits.add(qualStart, tableStart, "")
				} else {
					edits.failed = true
				}
				columnNode.Set("db", nil)
				columnNode.Set("catalog", nil)
				break
			}
		}

		for oldName, target := range retargets {
			if nameUsedElsewhere(pq, oldName, target) {
				// The qualifier may name another table, so it is left alone.
				continue
			}
			for columnNode := range pq.FindAll(sqlengine.KColumn) {
				if columnNode.Text("table") != oldName {
					continue
				}
				start, end, ok := span(columnNode.Arg("table"))
				if !ok {
					edits.failed = true
				}
				ident := target.This().Copy()
				columnNode.Set("table", ident)
				if ok {
					edits.replace(start, end+1, ident.Copy())
				}
			}
		}
	}

	if !edits.failed && len(edits.list) == 0 {
		return map[string]any{"query": query, "error": nil}, nil
	}
	regenerated, err := generateRenamed(d, dialectName, parsed)
	if err != nil {
		return nil, err
	}
	if edited, ok := edits.apply(); ok {
		if reparsed, err := d.Parse(edited, nil); err == nil && !slices.Contains(reparsed, nil) {
			if check, err := generateRenamed(d, dialectName, reparsed); err == nil && check == regenerated {
				return map[string]any{"query": edited, "error": nil}, nil
			}
		}
	}
	return map[string]any{"query": regenerated, "error": nil}, nil
}

// isWriteTarget reports whether table is the table a statement creates or writes to.
func isWriteTarget(table *sqlengine.Expr) bool {
	node := table
	if p := node.Parent(); p.IsA(sqlengine.KSchema) && node.ArgKey() == "this" {
		node = p
	}
	return node.ArgKey() == "this" && node.Parent().IsA(sqlengine.KInsert, sqlengine.KCreate, sqlengine.KMerge, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KInto)
}

// nameUsedElsewhere reports whether a table of stmt other than target is named or aliased name.
func nameUsedElsewhere(stmt *sqlengine.Expr, name string, target *sqlengine.Expr) bool {
	for t := range stmt.FindAll(sqlengine.KTable) {
		if t == target {
			continue
		}
		if t.Alias() == name || (t.Alias() == "" && t.Name() == name) {
			return true
		}
	}
	return false
}

// generateRenamed generates the statements of a renamed query, joined with "; ".
func generateRenamed(d *sqlengine.Dialect, dialectName string, stmts []*sqlengine.Expr) (string, error) {
	outs := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		if dialectName == "tsql" {
			preserveTSQLInferredAliasCase(stmt)
		}
		s, err := d.GenerateOwned(stmt, nil)
		if err != nil {
			return "", err
		}
		outs = append(outs, s)
	}
	return strings.Join(outs, "; "), nil
}

// sourceEdits collects replacements of rune ranges [start, end) of query.
type sourceEdits struct {
	query   string
	dialect *sqlengine.Dialect
	tokens  []*sqlengine.Token
	list    []sourceEdit
	// failed is set when an edit can't be made, so the query has to be regenerated.
	failed bool
}

type sourceEdit struct {
	start, end int
	text       string
}

func (s *sourceEdits) add(start, end int, text string) {
	s.list = append(s.list, sourceEdit{start, end, text})
}

// replace replaces [start, end) with e generated in the dialect.
func (s *sourceEdits) replace(start, end int, e *sqlengine.Expr) {
	text, err := s.dialect.GenerateOwned(e, nil)
	if err != nil {
		s.failed = true
		return
	}
	s.add(start, end, text)
}

// addAlias inserts the alias the rename gave table. The alias is generated on a placeholder
// table put in the table's place, since whether it takes AS can depend on the statement (Doris
// omits it in DELETE and UPDATE).
func (s *sourceEdits) addAlias(table *sqlengine.Expr, nameStart, nameEnd int) {
	at := s.aliasPosition(table, nameStart, nameEnd)
	const name = "x"
	placeholder := sqlengine.New(sqlengine.KTable, "this", sqlengine.New(sqlengine.KIdentifier, "this", name), "alias", argCopy(table.Arg("alias")))
	table.Replace(placeholder)
	text, err := s.dialect.NewGenerator(nil).Generate(placeholder, false)
	placeholder.Replace(table)
	if err != nil || !strings.HasPrefix(text, name) {
		s.failed = true
		return
	}
	s.add(at, at, strings.TrimPrefix(text, name))
}

// aliasPosition returns the rune offset where an alias goes after a table: past its name and
// the clauses the dialect parses before the alias (time travel, partition selection, ...),
// including the closing parentheses of those clauses.
func (s *sourceEdits) aliasPosition(table *sqlengine.Expr, nameStart, nameEnd int) int {
	end := nameEnd
	keys := []string{"partition", "changes", "when"}
	if s.dialect.S.ALIAS_POST_VERSION {
		keys = append(keys, "version")
	}
	if s.dialect.S.ALIAS_POST_TABLESAMPLE {
		keys = append(keys, "sample")
	}
	for _, k := range keys {
		clause, ok := table.Arg(k).(*sqlengine.Expr)
		if !ok || clause == nil {
			continue
		}
		for n := range clause.DFS(nil) {
			if e, ok := n.MetaGet("end").(int); ok && e > end {
				end = e
			}
		}
	}
	if end == nameEnd {
		return end + 1
	}
	if s.tokens == nil {
		toks, err := s.dialect.Tokenize(s.query)
		if err != nil {
			s.failed = true
			return end + 1
		}
		s.tokens = toks
	}
	depth := 0
	for _, tok := range s.tokens {
		if int(tok.Start) < nameStart {
			continue
		}
		if int(tok.Start) > end && depth <= 0 {
			break
		}
		switch tok.Type {
		case sqlengine.TK_L_PAREN:
			depth++
		case sqlengine.TK_R_PAREN:
			depth--
		}
		if int(tok.End) > end {
			end = int(tok.End)
		}
	}
	return end + 1
}

// apply returns the query with the edits made, or false when two edits overlap.
func (s *sourceEdits) apply() (string, bool) {
	if s.failed {
		return "", false
	}
	list := slices.Clone(s.list)
	slices.SortFunc(list, func(a, b sourceEdit) int { return b.start - a.start })
	runes := []rune(s.query)
	for i, e := range list {
		if e.start > e.end || e.end > len(runes) || (i > 0 && e.end > list[i-1].start) {
			return "", false
		}
		runes = slices.Concat(runes[:e.start], []rune(e.text), runes[e.end:])
	}
	return string(runes), true
}

// span returns the rune range (inclusive end) covered by the source positions of the given
// expression arguments that are set. ok is false when one of them has no position or none is set.
func span(args ...any) (start, end int, ok bool) {
	start, end = -1, -1
	for _, a := range args {
		e, isExpr := a.(*sqlengine.Expr)
		if a == nil || (isExpr && e == nil) {
			continue
		}
		if !isExpr {
			return 0, 0, false
		}
		s, okS := e.MetaGet("start").(int)
		en, okE := e.MetaGet("end").(int)
		if !okS || !okE {
			return 0, 0, false
		}
		if start < 0 || s < start {
			start = s
		}
		if en > end {
			end = en
		}
	}
	return start, end, start >= 0
}

func argCopy(v any) any {
	if e, ok := v.(*sqlengine.Expr); ok {
		return e.Copy()
	}
	return v
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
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

func addLimit(query string, limit int, dialectName string) (any, error) {
	dialectName = normalizeDialect(dialectName)
	d, err := getDialect(dialectName)
	if err != nil {
		return map[string]any{"error": "cannot parse query"}, nil //nolint:nilerr // reported in the response's error field
	}
	parsed, err := d.ParseOne(query, nil)
	if err != nil || parsed == nil {
		return map[string]any{"error": "cannot parse query"}, nil //nolint:nilerr // reported in the response's error field
	}
	if !parsed.IsA(sqlengine.KQuery) {
		return nil, attrErr(parsed, "limit")
	}
	limited, err := sqlengine.QueryLimitBuildOwned(parsed, limit, d)
	if err != nil {
		return nil, err
	}
	out, err := d.GenerateOwned(limited, nil)
	if err != nil {
		return nil, err
	}
	return map[string]any{"query": out}, nil
}

func isSingleSelectQuery(query, dialectName string) map[string]any {
	dialectName = normalizeDialect(dialectName)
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
	if len(stmts) == 1 {
		return map[string]any{"is_single_select": stmts[0].IsA(sqlengine.KSelect, sqlengine.KQuery), "error": ""}
	}
	return map[string]any{"is_single_select": false, "error": ""}
}

// ---------------------------------------------------------------------------
// Unit test helpers: extract-select / select-cte / freeze-time / add-ctes
// ---------------------------------------------------------------------------

func parseOneForUnitTest(query, dialectName string) (*sqlengine.Dialect, *sqlengine.Expr, map[string]any) {
	dialectName = normalizeDialect(dialectName)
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
	if normalizeDialect(dialectName) == "fabric" {
		preserveFabricDerivedColumnCase(inner)
	}
	out, err := d.GenerateOwned(inner, nil)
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
	target := ""
	found := false
	var available []string
	for _, cte := range with.Expressions() {
		name := cte.AliasOrName()
		available = append(available, name)
		if pyLower(name) == pyLower(cteName) {
			target = name
			found = true
		}
	}
	if !found {
		quoted := make([]string, len(available))
		for i, a := range available {
			quoted[i] = sqlengine.PyRepr(a)
		}
		return map[string]any{"error": fmt.Sprintf("no CTE named %s in the query (available: [%s])", sqlengine.PyRepr(cteName), strings.Join(quoted, ", "))}
	}
	withSQL, err := d.Generate(with, nil)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	combined := withSQL + " SELECT * FROM " + target
	reparsed, err := d.ParseOne(combined, nil)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	out, err := d.GenerateOwned(reparsed, nil)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
}

func freezeTime(query, dialectName, executionTime string) map[string]any {
	if executionTime == "" {
		return map[string]any{"error": "execution_time is required"}
	}
	d, parsed, errResp := parseOneForUnitTest(query, dialectName)
	if errResp != nil {
		return errResp
	}
	pieces := strings.Split(strings.ReplaceAll(executionTime, "T", " "), " ")
	datePart := pieces[0]
	timePart := "00:00:00"
	if len(pieces) > 1 {
		timePart = pieces[1]
	}
	frozen := parsed.Transform(func(n *sqlengine.Expr) *sqlengine.Expr {
		switch {
		case n.IsA(sqlengine.KCurrentTimestamp):
			return sqlengine.CastToType(sqlengine.LiteralString(executionTime), "TIMESTAMP")
		case n.IsA(sqlengine.KCurrentDate):
			return sqlengine.CastToType(sqlengine.LiteralString(datePart), "DATE")
		case n.IsA(sqlengine.KCurrentTime):
			return sqlengine.CastToType(sqlengine.LiteralString(timePart), "TIME")
		}
		return n
	}, true)
	out, err := d.GenerateOwned(frozen, nil)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"query": out}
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
	out, err := d.GenerateOwned(result, nil)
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
	dialectName = normalizeDialect(dialectName)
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
