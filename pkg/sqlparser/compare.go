package sqlparser

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

type QueryVerdict string

const (
	// QueryEquivalent means both queries return the same rows and columns on any data.
	QueryEquivalent QueryVerdict = "equivalent"
	// QueryChanged means the queries differ; QueryComparison says how far the difference reaches.
	QueryChanged QueryVerdict = "changed"
	// QueryUnknown means the queries could not be compared; Reason says why.
	QueryUnknown QueryVerdict = "unknown"
)

// QueryComparison is what the SQL alone proves about replacing one query with another. Everything it
// does not name is proven unchanged, assuming both queries are valid and their functions deterministic.
type QueryComparison struct {
	Verdict QueryVerdict `json:"verdict"`
	// RowsChanged means the query may return other rows, so every column may change.
	RowsChanged bool `json:"rows_changed,omitempty"`
	// RowsOnly is set if those changes go one way. The rows that both versions return then differ in Changed only.
	RowsOnly  RowDirection `json:"rows_only,omitempty"`
	Changed   []string     `json:"changed_columns,omitempty"`
	Added     []string     `json:"added_columns,omitempty"`
	Removed   []string     `json:"removed_columns,omitempty"`
	Reordered bool         `json:"reordered,omitempty"`
	Reason    string       `json:"reason,omitempty"`
	// RowChanges lists what may have changed the rows, for a reader to look at.
	RowChanges []RowChange `json:"row_changes,omitempty"`
	// RowsExplained means that RowChanges is proven to be all that changes the rows. Output columns can
	// still be computed differently.
	RowsExplained bool `json:"rows_explained,omitempty"`

	oldColumns, newColumns []string // every output column of each version, as far as they could be told apart
	ordered                bool     // that is all there are, in the order the queries return them
	openColumns            bool     // the table has columns that are not known, and which stay the same
}

// limited reports whether the comparison names every output column, and which of them changed in the rows that
// both versions return.
func (c *QueryComparison) limited() bool {
	isRest := func(name string) bool { return strings.HasPrefix(name, otherColumnsPrefix) }
	return c.Verdict == QueryChanged && (!c.RowsChanged || c.RowsOnly != "") &&
		!slices.ContainsFunc(c.oldColumns, isRest) && !slices.ContainsFunc(c.newColumns, isRest)
}

// Retyped adds the columns of table whose declared type changed, which the query itself does not show.
func (c *QueryComparison) Retyped(table string, columns []string) *QueryComparison {
	out := *c
	out.Verdict = QueryChanged
	out.Changed = slices.Clone(c.Changed)
	for _, name := range columns {
		if !containsFold(slices.Concat(out.Changed, out.Added, out.Removed), name) {
			out.Changed = append(out.Changed, name)
		}
	}
	if len(c.oldColumns)+len(c.newColumns) == 0 { // equivalent queries come without their columns
		rest := []string{otherColumnsPrefix + table}
		out.oldColumns, out.newColumns, out.openColumns = rest, rest, true
	}
	return &out
}

func containsFold(names []string, name string) bool {
	return slices.ContainsFunc(names, func(n string) bool { return strings.EqualFold(n, name) })
}

// KeepsPositions reports whether every column that both versions return is known to be at the same position.
func (c *QueryComparison) KeepsPositions() bool {
	switch {
	case c.Verdict == QueryUnknown || c.Reordered:
		return false
	case len(c.Added)+len(c.Removed) == 0:
		return true
	case !c.ordered:
		return false
	}
	for i, name := range c.newColumns {
		if j := slices.Index(c.oldColumns, name); j >= 0 && i != j {
			return false
		}
	}
	return true
}

// tellsMoreThan reports whether c limits the same change more than other does.
func (c *QueryComparison) tellsMoreThan(other *QueryComparison) bool {
	switch {
	case c.RowsChanged != other.RowsChanged:
		return other.RowsChanged
	case (c.RowsOnly == "") != (other.RowsOnly == ""):
		return other.RowsOnly == ""
	case len(c.Changed) != len(other.Changed):
		return len(c.Changed) < len(other.Changed)
	default:
		return other.Reordered && !c.Reordered
	}
}

const (
	comparedQueryAlias = "bruin_compared"
	// maxInlinedNodes bounds the growth from copying a CTE into every place that reads it.
	maxInlinedNodes = 200_000
	noQualifier     = "bruin_unqualified"
	// otherColumnsPrefix starts the name standing for a table's columns that nobody named.
	otherColumnsPrefix = "other columns of "
)

// CompareQueries compares two versions of a query in the same dialect. upstreams holds the tables whose own contents differ between
// the versions, by name, so that the result covers what those differences do to this query.
//
// It applies a few rewrites that keep the result on any data (names, CTE inlining, the order of AND
// operands, unused inner columns, subqueries that only pick columns or filter) and compares the trees
// exactly. The optimizer's other rules are left out on purpose: some only hold for non-null or unique data.
func CompareQueries(oldSQL, newSQL, dialect string, tables KnownTables, upstreams map[string]*QueryComparison) (result *QueryComparison) {
	defer func() {
		if r := recover(); r != nil {
			result = &QueryComparison{Verdict: QueryUnknown, Reason: fmt.Sprintf("could not analyze the query: %v", r)}
		}
	}()

	d, err := getDialect(dialect)
	if err != nil {
		return &QueryComparison{Verdict: QueryUnknown, Reason: err.Error()}
	}
	oldQuery, oldShell, oldVars, err := parseForCompare(oldSQL, d, upstreams)
	if err != nil {
		return &QueryComparison{Verdict: QueryUnknown, Reason: "old version: " + err.Error()}
	}
	newQuery, newShell, newVars, err := parseForCompare(newSQL, d, upstreams)
	if err != nil {
		return &QueryComparison{Verdict: QueryUnknown, Reason: "new version: " + err.Error()}
	}
	if oldShell != newShell {
		return &QueryComparison{Verdict: QueryUnknown, Reason: "the statements around the query changed"}
	}
	sameVariables := maps.Equal(oldVars, newVars)
	for name, definition := range oldVars {
		if newVars[name] == definition {
			oldVars[name], newVars[name] = unchangedValue, unchangedValue
		}
	}
	for name, definition := range oldVars {
		if definition != unchangedValue {
			oldVars[name] = valueBefore
		}
	}
	for name, definition := range newVars {
		if definition != unchangedValue {
			newVars[name] = valueAfter
		}
	}
	oldAttached, newAttached := attachVariables(oldQuery, oldVars), attachVariables(newQuery, newVars)
	if !sameVariables && (!oldAttached || !newAttached) {
		return &QueryComparison{Verdict: QueryUnknown, Reason: "the statements around the query changed"}
	}
	return compareParsed(oldQuery, newQuery, d, tables, upstreams)
}

// compareParsed is CompareQueries for queries that are already parsed. It changes the trees.
func compareParsed(oldQuery, newQuery *sqlengine.Expr, d *sqlengine.Dialect, tables KnownTables, upstreams map[string]*QueryComparison) (result *QueryComparison) {
	upstreams = listOpenColumns(upstreams, d, oldQuery, newQuery)
	oldWritten, newWritten := oldQuery.Copy(), newQuery.Copy()
	unchanged, tables := tables, tables.betweenVersions(upstreams)
	defer func() {
		if result == nil || !result.RowsChanged {
			return
		}
		own, ownExplained := explainRows(oldWritten, newWritten, unchanged, d)
		others, othersExplained := explainUpstreams(newWritten, upstreams, unchanged, d)
		result.RowChanges = slices.Concat(own, others)
		result.RowsExplained = ownExplained && othersExplained && len(result.RowChanges) > 0
	}()
	applyUpstreams(oldQuery, upstreams, false)
	applyUpstreams(newQuery, upstreams, true)

	// Each attempt is a proof on its own, so the most precise one wins. More column names expand more of the
	// *s, but leave more unqualified columns with several candidate tables. Renamed aliases see through an
	// alias change; the author's own survive a new join, which shifts the renamed ones.
	var best *QueryComparison
	var reason string
	blocked := false
	attempts := []*comparedColumns{nil, comparedTables(oldQuery, newQuery, tables, d, false), comparedTables(oldQuery, newQuery, tables, d, true)}
	if len(tables.Complete) > 0 {
		attempts = append(attempts, comparedTables(oldQuery, newQuery, KnownTables{Declared: tables.Declared}, d, false), comparedTables(oldQuery, newQuery, KnownTables{Declared: tables.Declared}, d, true))
	}
	listed := false // whether the columns that tables lists were enough to compare the queries
	for i, known := range attempts {
		if i > 2 && listed {
			break
		}
		for _, renameAliases := range []bool{true, false} {
			oldTree, oldOrder, oldErr := canonicalQuery(oldQuery, d, known, renameAliases)
			newTree, newOrder, newErr := canonicalQuery(newQuery, d, known, renameAliases)
			if oldErr != nil || newErr != nil {
				if reason == "" || known != nil { // knowing more columns fails for more specific reasons
					if reason = "old version: "; oldErr == nil {
						reason, oldErr = "new version: ", newErr
					}
					reason += oldErr.Error()
				}
				continue
			}
			if treeText(oldTree) == treeText(newTree) && slices.Equal(oldOrder, newOrder) {
				return &QueryComparison{Verdict: QueryEquivalent}
			}
			out, why := compareColumns(oldTree, newTree, oldOrder, newOrder, d)
			listed = listed || (i > 0 && why == "")
			switch {
			case why != "":
				reason, blocked = why, true
			case out.Verdict == QueryEquivalent:
				return out
			case best == nil || out.tellsMoreThan(best):
				best = out
			}
		}
	}
	switch {
	case best != nil:
		return best
	case blocked:
		return &QueryComparison{Verdict: QueryChanged, RowsChanged: true, Reason: reason}
	default:
		return &QueryComparison{Verdict: QueryUnknown, Reason: reason}
	}
}

// comparedColumns is what a * is expanded to: the columns of each table, and the names a struct is assumed to have.
type comparedColumns struct {
	tables   []TableColumns
	declared map[string]map[string]bool // the ones of schema, by table
	named    []string                   // the names that * EXCEPT and USING mention
	complete []TableColumns             // the tables whose columns are all known
}

// comparedTables lists the tables both queries read with the columns a * over them returns: the declared
// ones, the ones the queries name next to a * or in USING (all they name, with everyName), and one that
// stands for every column nobody named. That last one keeps a column missing from schema from appearing
// or disappearing unnoticed.
func comparedTables(oldQuery, newQuery *sqlengine.Expr, known KnownTables, d *sqlengine.Dialect, everyName bool) *comparedColumns {
	var tables []TableColumns
	named, inStars := map[string]bool{}, map[string]bool{}
	for _, query := range []*sqlengine.Expr{oldQuery, newQuery} {
		query = sqlengine.NormalizeIdentifiers(query.Copy(), d)
		for _, star := range query.FindAllList(sqlengine.KStar) {
			for _, e := range append(slices.Clone(star.ArgL("except_")), star.ArgL("replace")...) {
				inStars[e.AliasOrName()] = true
			}
			for _, e := range star.ArgL("rename") {
				inStars[e.This().Name()] = true
			}
		}
		for _, join := range query.FindAllList(sqlengine.KJoin) {
			for _, e := range join.ArgL("using") {
				inStars[e.Name()] = true
			}
		}
		if everyName {
			for _, c := range query.FindAllList(sqlengine.KColumn) {
				if !c.IsStar() {
					named[c.Name()] = true
				}
			}
		}
		for _, t := range query.FindAllList(sqlengine.KTable) {
			if t.This().IsA(sqlengine.KIdentifier) {
				qualifyPlaceholders(t)
				name := fullTableName(t)
				if !slices.ContainsFunc(tables, func(x TableColumns) bool { return x.Name == name }) {
					tables = append(tables, TableColumns{Name: name})
				}
			}
		}
	}
	maps.Copy(named, inStars)
	delete(named, "")
	delete(inStars, "")
	allDeclared := map[string]map[string]bool{}
	for i := range tables {
		columns := map[string]bool{}
		for name, declared := range known.Declared {
			if path := strings.ToLower("." + tables[i].Name); strings.HasSuffix(path, strings.ToLower("."+name)) {
				for c := range declared {
					columns[sqlengine.NormalizeIdentifiersStr(c, d).Name()] = true
				}
			}
		}
		allDeclared[tables[i].Name] = maps.Clone(columns)
		for name := range named {
			columns[name] = true
		}
		for c := range columns {
			tables[i].Columns = append(tables[i].Columns, c)
		}
		sort.Strings(tables[i].Columns)
		tables[i].Columns = append(tables[i].Columns, otherColumnsPrefix+strings.ReplaceAll(tables[i].Name, noQualifier+".", ""))
	}
	return &comparedColumns{tables: tables, declared: allDeclared, named: slices.Sorted(maps.Keys(inStars)), complete: listedInBoth(oldQuery, newQuery, known.Complete, d)}
}

// qualifyPlaceholders gives a table every part of a full name, as the engine wants one depth for all.
func qualifyPlaceholders(t *sqlengine.Expr) {
	for _, key := range []string{"db", "catalog"} {
		if !t.ArgB(key) {
			t.Set(key, sqlengine.ToIdentifier(noQualifier, nil))
		}
	}
}

func fullTableName(t *sqlengine.Expr) string {
	return t.Text("catalog") + "." + t.Text("db") + "." + t.Name()
}

// parseForCompare returns the query of the last statement, and the text of everything around it: the
// statements before it, and the CREATE or INSERT that writes it. The functions defined before it are not part
// of that text, as their definitions are added to each call, nor are the declared variables, by name.
func parseForCompare(sql string, d *sqlengine.Dialect, upstreams map[string]*QueryComparison) (query *sqlengine.Expr, around string, variables map[string]string, err error) {
	if len(sql) > DefaultMaxQueryLength {
		return nil, "", nil, errors.New("the query is too long to analyze")
	}
	parsed, err := d.Parse(sql, nil)
	if err != nil {
		return nil, "", nil, errors.Wrap(err, "parse error")
	}
	stmts := make([]*sqlengine.Expr, 0, len(parsed))
	for _, s := range parsed {
		if s != nil && !s.IsA(sqlengine.KSemicolon) {
			stmts = append(stmts, s)
		}
	}
	if len(stmts) == 0 {
		return nil, "", nil, errors.New("there is no query")
	}

	var shell, declarations strings.Builder
	functions := map[string]string{}
	variables = map[string]string{}
	for _, s := range stmts[:len(stmts)-1] {
		for _, t := range s.FindAllList(sqlengine.KTable) {
			for name := range upstreams {
				if sameTable(t, name) {
					return nil, "", nil, errors.Errorf("a statement before the query reads %s, which changed", name)
				}
			}
		}
		attachFunctions(s, functions)
		if name := definedFunction(s, d); name != "" {
			functions[strings.ToLower(name)] += treeText(s)
			continue
		}
		b := &shell
		if d.Name == dialectBigQuery && s.IsA(sqlengine.KDeclare) {
			for _, item := range s.Expressions() {
				definition := []string{treeText(item)}
				for _, used := range slices.Sorted(maps.Keys(namesIn(item))) {
					definition = append(definition, variables[used]) // it changes with the variables that it reads
				}
				for _, name := range childExprs(item.Arg("this")) {
					variables[strings.ToLower(name.Name())] = strings.Join(definition, " ")
				}
			}
			b = &declarations
		}
		(&treeWriter{b: b}).write(s)
		b.WriteByte('\n')
	}
	if shell.Len() > 0 { // another statement may use or set the variables
		shell.WriteString(declarations.String())
		variables = nil
	}
	query = stmts[len(stmts)-1]
	attachFunctions(query, functions)
	if query.IsA(sqlengine.KCreate, sqlengine.KInsert) && query.Expression() != nil && query.ArgE("with_") == nil {
		written := query.Expression()
		query.Set("expression", nil)
		(&treeWriter{b: &shell}).write(query)
		query = written
	}
	if query = query.UnnestSubqueryOrParen(); !query.IsA(sqlengine.KQuery) {
		return nil, "", nil, errors.New("the last statement is not a SELECT")
	}
	return query, shell.String(), variables, nil
}

// definedFunction returns the name of the function that s defines, if every call to it can be told by that name.
func definedFunction(s *sqlengine.Expr, d *sqlengine.Dialect) string {
	if !s.IsA(sqlengine.KCreate) || s.KindText() != functionKind || !s.This().IsA(sqlengine.KUserDefinedFunction) {
		return ""
	}
	name := s.This().This().Name()
	call, err := d.ParseOne("SELECT "+name+"(1)", nil)
	if err != nil || len(call.Selects()) != 1 || !call.Selects()[0].IsA(sqlengine.KAnonymous) {
		return "" // it has the name of a function that the engine knows
	}
	return name
}

// attachFunctions adds to each call of a function its definition, so that the calls differ when that changes.
func attachFunctions(e *sqlengine.Expr, functions map[string]string) {
	for _, call := range e.FindAllList(sqlengine.KAnonymous) {
		if definition := functions[strings.ToLower(call.Name())]; definition != "" {
			call.Set("expressions", append(slices.Clone(call.Expressions()), sqlengine.LiteralString(definition)))
		}
	}
}

// attachVariables adds to each name that can mean a variable what the variable holds. It returns false when
// one is used where that cannot be added.
func attachVariables(query *sqlengine.Expr, variables map[string]string) bool {
	for _, c := range query.FindAllList(sqlengine.KColumn) {
		definition := variables[strings.ToLower(c.Parts()[0].Name())]
		if definition == "" {
			continue
		}
		sel, clause, item := enclosingSelect(c)
		if sel == nil {
			return false
		}
		name := c.Name()
		isItem := c == item && clause == selectClause
		call := newCall(variable, c.Copy(), sqlengine.LiteralString(definition))
		if isItem {
			call = sqlengine.AliasExpr(call, sqlengine.ToIdentifier(name, nil), nil, false)
		}
		c.Replace(call)
	}
	return true
}

// SameTable reports whether a query's table can be the one called name; either may leave out the leading parts.
func SameTable(table, name string) bool {
	read, parts := strings.Split(table, "."), strings.Split(name, ".")
	for len(read) > 0 && len(parts) > 0 {
		part, last := strings.ToLower(read[len(read)-1]), strings.ToLower(strings.Trim(parts[len(parts)-1], "`\"[]"))
		prefix, wildcard := strings.CutSuffix(part, "*") // BigQuery's events_*
		if part != last && (!wildcard || !strings.HasPrefix(last, prefix)) {
			return false
		}
		read, parts = read[:len(read)-1], parts[:len(parts)-1]
	}
	return true
}

func sameTable(t *sqlengine.Expr, name string) bool {
	return t.This().IsA(sqlengine.KIdentifier) && SameTable(strings.TrimLeft(fullTableName(t), "."), name)
}

// applyUpstreams puts what changed in the tables a query reads into the query itself: a table whose changes
// are limited to some columns becomes a subquery that lists its columns, with a function around the changed
// ones in the new version, and a filter in the version that can have fewer rows. Any other changed table gets another name in the new version.
func applyUpstreams(query *sqlengine.Expr, upstreams map[string]*QueryComparison, isNew bool) {
	for _, t := range query.FindAllList(sqlengine.KTable) {
		var changes []*QueryComparison
		var changed string
		for name, change := range upstreams {
			if sameTable(t, name) {
				changes, changed = append(changes, change), name
			}
		}
		if len(changes) == 0 || readsCTE(t) {
			continue
		}
		if sub := changedColumnsOnly(t, changed, changes[0], isNew); len(changes) == 1 && sub != nil && !namesTableInFull(query, t) {
			t.Replace(sub)
		} else if isNew {
			if t.ArgE("alias") == nil {
				t.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(t.Name(), nil)))
			}
			t.Set("this", sqlengine.ToIdentifier(changedTable(t.Name()), nil))
		}
	}
}

// listOpenColumns gives the changed tables with unknown columns every column that the queries name, as far as
// that is all the queries can read.
func listOpenColumns(upstreams map[string]*QueryComparison, d *sqlengine.Dialect, queries ...*sqlengine.Expr) map[string]*QueryComparison {
	out := maps.Clone(upstreams)
	for name, change := range upstreams {
		if !change.openColumns || slices.ContainsFunc(queries, readsStar) {
			continue
		}
		columns := slices.Concat(change.Added, change.Removed)
		for _, query := range queries {
			for _, c := range sqlengine.NormalizeIdentifiers(query.Copy(), d).FindAllList(sqlengine.KColumn) {
				for _, part := range c.Parts() {
					columns = append(columns, part.Name())
				}
			}
		}
		for _, name := range change.Changed { // a declared column can be spelled in another case
			if !containsFold(columns, name) {
				columns = append(columns, name)
			}
		}
		slices.Sort(columns)
		columns = slices.Compact(columns)
		listed := *change
		listed.oldColumns = slices.DeleteFunc(slices.Clone(columns), func(c string) bool { return slices.Contains(change.Added, c) })
		listed.newColumns = slices.DeleteFunc(columns, func(c string) bool { return slices.Contains(change.Removed, c) })
		out[name] = &listed
	}
	return out
}

func changedColumnsOnly(t *sqlengine.Expr, name string, change *QueryComparison, isNew bool) *sqlengine.Expr {
	if !change.limited() {
		return nil
	}
	names, quoted := change.oldColumns, true
	if isNew {
		names = change.newColumns
	}
	selects := make([]*sqlengine.Expr, 0, len(names))
	for _, name := range names {
		column := sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, &quoted), nil, nil, nil, nil, nil, false)
		if isNew && containsFold(change.Changed, name) {
			column = newCall(changedColumn, column)
		}
		selects = append(selects, sqlengine.AliasExpr(column, sqlengine.ToIdentifier(name, &quoted), nil, false))
	}
	query := selectFrom(t, selects)
	if change.RowsOnly == RowsOnlyRemoved && isNew || change.RowsOnly == RowsOnlyAdded && !isNew {
		query.Set("where", sqlengine.New(sqlengine.KWhere, "this", newCall(keptRows, sqlengine.LiteralString(name))))
	}
	return subqueryInstead(t, query)
}

// namesTableInFull reports whether a column is written as schema.table.column, which a subquery can't stand for.
func namesTableInFull(query, t *sqlengine.Expr) bool {
	for _, c := range query.FindAllList(sqlengine.KColumn) {
		parts := c.Parts()
		for i := 1; i < len(parts)-1; i++ {
			if strings.EqualFold(parts[i].Name(), t.Name()) && (!t.ArgB("db") || strings.EqualFold(parts[i-1].Name(), t.Text("db"))) {
				return true
			}
		}
	}
	return false
}

// readsCTE reports whether t is a reference to a CTE. In WITH a AS (SELECT * FROM a), the inner a is a table.
func readsCTE(t *sqlengine.Expr) bool {
	if t.ArgB("db") || t.ArgB("catalog") {
		return false
	}
	var within *sqlengine.Expr // the CTE that holds t
	for e := t; e != nil; e = e.Parent() {
		if e.IsA(sqlengine.KCTE) {
			within = e
		}
		with := e.ArgE("with_")
		if with == nil {
			continue
		}
		for _, cte := range with.Expressions() {
			if cte == within && !with.ArgB("recursive") {
				break
			}
			if strings.EqualFold(cte.Alias(), t.Name()) {
				return true
			}
		}
	}
	return false
}

// canonicalQuery returns SELECT * FROM (<query>) with every name resolved and, with renameAliases, every
// alias renamed by position, so that the names the author picked for CTEs and aliases don't matter.
func canonicalQuery(query *sqlengine.Expr, d *sqlengine.Dialect, known *comparedColumns, renameAliases bool) (tree *sqlengine.Expr, order []string, err error) {
	query = sqlengine.NormalizeIdentifiers(query.Copy(), d)
	if query.ArgE("limit") == nil && query.ArgE("offset") == nil && query.ArgE("distinct").ArgE("on") == nil {
		query.Set("order", nil) // a table keeps no order, and nothing picks rows by it
	}
	inlineWindows(query)
	if inlined := query.Copy(); inlineCTEs(inlined) {
		query = inlined
	} else if known != nil {
		return nil, nil, errors.New("the query's CTEs could not be expanded")
	}

	wrapped, err := d.ParseOne("SELECT * FROM (SELECT 1) AS "+comparedQueryAlias, nil)
	if err != nil {
		return nil, nil, err
	}
	inner := wrapped.Find(sqlengine.KSubquery)
	if inner == nil {
		return nil, nil, errors.New("could not wrap the query")
	}
	inner.Set("this", query)
	if known != nil {
		listColumns(wrapped, known, d)
	}
	numberUnionStars(wrapped)
	pinPositions(wrapped)
	var traits map[*sqlengine.Expr]starTraits
	if known != nil {
		if traits, err = expandStars(wrapped, d, known); err != nil {
			return nil, nil, err
		}
	}
	if renamesStar(wrapped, traits) {
		return nil, nil, errors.New("the columns of a * are renamed by position")
	}
	order = columnOrder(wrapped, traits)
	markOpenNames(wrapped, d, traits)

	schema := sqlengine.NewSchemaMap()
	if known != nil {
		for _, t := range wrapped.FindAllList(sqlengine.KTable) {
			if t.This().IsA(sqlengine.KIdentifier) {
				qualifyPlaceholders(t)
				addTable(schema, t, known.tables)
			}
		}
	}
	if tree, err = qualifyForCompare(wrapped, schema, d, renameAliases); err != nil {
		return nil, nil, err
	}
	if err := resolveOpenNames(tree, d); err != nil {
		return nil, nil, err
	}
	dropJoinedCopies(tree)
	return tree, order, nil
}

// qualifyForCompare takes the schema's names as they are: they are normalized already, and normalizing
// again would fold the quoted ones.
func qualifyForCompare(e *sqlengine.Expr, schema *sqlengine.SchemaMap, d *sqlengine.Dialect, renameAliases bool) (tree *sqlengine.Expr, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.Errorf("could not resolve the query's names: %v", r)
		}
	}()
	tree = sqlengine.RuleQualify(e, &sqlengine.OptimizeContext{
		Dialect: d,
		Schema:  sqlengine.NewMappingSchema(schema, nil, d, false, nil),
		Kwargs: map[string]any{
			"isolate_tables":              false,
			"validate_qualify_columns":    false,
			"allow_partial_qualification": true,
		},
	})
	if !renameAliases {
		return tree, nil
	}

	aliases := map[string]bool{}
	for _, alias := range tree.FindAllList(sqlengine.KTableAlias) {
		aliases[strings.ToLower(alias.Name())] = true
	}
	delete(aliases, "")
	tree = sqlengine.QualifyTables(tree, "", "", nil, d, true)
	// The renaming misses alias.* and an alias used as a value, such as TO_JSON(alias). The old name would
	// then mean whichever table has it, so two different queries could look the same.
	for _, c := range tree.FindAllList(sqlengine.KColumn, sqlengine.KTableColumn, sqlengine.KAnonymous) {
		if c.IsA(sqlengine.KAnonymous) && (!isCallTo(c, wholeRow) || len(c.Expressions()) > 3) {
			continue
		}
		table := strings.ToLower(c.Text("table"))
		if aliases[table] || (table == "" && aliases[strings.ToLower(c.Name())]) || !c.IsA(sqlengine.KColumn) {
			return nil, errors.New("the query uses a table alias as a value")
		}
	}
	return tree, nil
}

func addTable(schema *sqlengine.SchemaMap, t *sqlengine.Expr, tables []TableColumns) {
	i := slices.IndexFunc(tables, func(x TableColumns) bool { return x.Name == fullTableName(t) })
	if i < 0 {
		return
	}
	for _, part := range []string{t.Text("catalog"), t.Text("db")} {
		next, ok := schema.Get(part)
		if !ok {
			next = sqlengine.NewSchemaMap()
			schema.Set(part, next)
		}
		schema, _ = next.(*sqlengine.SchemaMap)
	}
	columns := sqlengine.NewSchemaMapSize(len(tables[i].Columns))
	for _, c := range tables[i].Columns {
		columns.Set(c, "UNKNOWN")
	}
	schema.Set(t.Name(), columns)
}

// inlineWindows writes the windows that a WINDOW clause names where they are used.
func inlineWindows(query *sqlengine.Expr) {
	for _, sel := range query.FindAllList(sqlengine.KSelect) {
		defined := sel.ArgL("windows")
		if len(defined) == 0 || slices.ContainsFunc(defined, func(w *sqlengine.Expr) bool { return !onlyHas(w, "this", "partition_by", "order", "spec") }) {
			continue
		}
		left := false
		for _, w := range sel.FindAllList(sqlengine.KWindow) {
			if w.ArgE("alias") == nil || w.FindAncestor(sqlengine.KSelect) != sel {
				continue
			}
			i := slices.IndexFunc(defined, func(def *sqlengine.Expr) bool { return def.Name() == w.Alias() })
			if i < 0 || !onlyHas(w, "this", "alias", "over") {
				left = true // it adds to the named window
				continue
			}
			w.Set("alias", nil)
			w.Set("partition_by", copies(defined[i].ArgL("partition_by")))
			for _, key := range []string{"order", "spec"} {
				if part := defined[i].ArgE(key); part != nil {
					w.Set(key, part.Copy())
				}
			}
		}
		if !left {
			sel.Set("windows", nil)
		}
	}
}

// inlineCTEs replaces every reference to a CTE with the CTE's query. It returns false, leaving query
// half-rewritten, when the result might not mean the same.
func inlineCTEs(query *sqlengine.Expr) bool {
	in := &cteInliner{ok: true}
	in.visit(query, nil)
	return in.ok
}

type cteInliner struct {
	ok    bool
	nodes int
}

type cteDefinition struct {
	name  string
	query *sqlengine.Expr
	used  bool
}

func (in *cteInliner) visit(e *sqlengine.Expr, visible []*cteDefinition) {
	if !in.ok || e == nil {
		return
	}
	if with := e.ArgE("with_"); with != nil {
		if len(with.ArgKeys()) != 1 {
			in.ok = in.ok && !with.ArgB("recursive") && !with.ArgB("search") && !with.ArgB("cycle") && !with.ArgB("udfs")
		}
		outer := visible
		visible = slices.Clone(visible)
		for _, cte := range with.Expressions() {
			alias := cte.ArgE("alias")
			if !cte.IsA(sqlengine.KCTE) || alias == nil || len(alias.ArgL("columns")) > 0 || cte.ArgB("scalar") ||
				cte.ArgB("key_expressions") || !cte.This().IsA(sqlengine.KQuery) {
				in.ok = false
				return
			}
			in.visit(cte.This(), visible)
			visible = append(visible, &cteDefinition{name: alias.Name(), query: cte.This()})
		}
		e.Set("with_", nil)
		defer func() {
			// A definition nothing reads can go, unless its name is used in a way not handled below.
			for _, def := range visible[len(outer):] {
				if def.used {
					continue
				}
				for id := range e.FindAll(sqlengine.KIdentifier) {
					in.ok = in.ok && !strings.EqualFold(id.Name(), def.name)
				}
			}
		}()
	}

	for _, key := range e.ArgKeys() {
		for _, child := range childExprs(e.Arg(key)) {
			in.visit(child, visible)
		}
	}
	if in.ok && e.IsA(sqlengine.KTable) && e.This().IsA(sqlengine.KIdentifier) && !e.ArgB("db") && !e.ArgB("catalog") {
		in.replace(e, visible)
	}
}

func (in *cteInliner) replace(table *sqlengine.Expr, visible []*cteDefinition) {
	for i := len(visible) - 1; i >= 0; i-- {
		def := visible[i]
		if !strings.EqualFold(def.name, table.Name()) {
			continue
		}
		if def.name != table.Name() {
			in.ok = false // the same CTE or another table, depending on the platform
			return
		}
		for range def.query.Walk(true, nil) {
			in.nodes++
		}
		if def.used && def.query.Find(volatileKinds...) != nil {
			in.ok = false // each copy would be evaluated on its own
			return
		}
		if in.nodes > maxInlinedNodes || table.Parent() == nil {
			in.ok = false
			return
		}
		sub := subqueryInstead(table, def.query.Copy())
		if sub == nil {
			in.ok = false
			return
		}
		table.Replace(sub)
		def.used = true
		return
	}
}

// subqueryInstead returns a subquery that reads query where table was, or nil if table does more than read.
func subqueryInstead(table, query *sqlengine.Expr) *sqlengine.Expr {
	sub := sqlengine.New(sqlengine.KSubquery, "this", query)
	for _, key := range table.ArgKeys() {
		if !table.ArgB(key) {
			continue
		}
		switch key {
		case "this", "db", "catalog":
		case "alias", "joins", "laterals", "pivots", "sample":
			sub.Set(key, table.Arg(key))
		case "hints": // such as WITH (NOLOCK), which goes for every table that a view or CTE reads
			for _, read := range query.FindAllList(sqlengine.KTable) {
				if !read.ArgB(key) {
					read.Set(key, copies(childExprs(table.Arg(key))))
				}
			}
		default:
			return nil
		}
	}
	if sub.ArgE("alias") == nil {
		sub.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(table.Name(), nil)))
	}
	return sub
}

var volatileKinds = []sqlengine.Kind{
	sqlengine.KRand, sqlengine.KRandn, sqlengine.KRandstr, sqlengine.KUuid,
	sqlengine.KSeq4, sqlengine.KSeq8, sqlengine.KUniform, sqlengine.KNormal,
}

func childExprs(v any) []*sqlengine.Expr {
	switch x := v.(type) {
	case *sqlengine.Expr:
		if x != nil {
			return []*sqlengine.Expr{x}
		}
	case []*sqlengine.Expr:
		return slices.Clone(x)
	case []any:
		var out []*sqlengine.Expr
		for _, item := range x {
			if e, ok := item.(*sqlengine.Expr); ok && e != nil {
				out = append(out, e)
			}
		}
		return out
	}
	return nil
}

// unsplittable says why a query cannot be taken apart by column, if it can't. That relies on finding each
// column by name, down to the tables.
func unsplittable(tree *sqlengine.Expr, d *sqlengine.Dialect) string {
	if hasStructStar(tree, d) {
		return "the query selects all fields of a struct"
	}
	if unionsStar(tree) {
		return "a UNION combines a * whose columns are not known"
	}
	if _, blocked := outputNames(tree); blocked != "" {
		return blocked
	}
	for _, f := range tree.FindAllList(sqlengine.KAnonymous) {
		if isCallTo(f, wholeRow) && f.Expressions()[1].Name() == "true" {
			return "the query uses a table alias as a value"
		}
	}
	if tree.Find(sqlengine.KIntersect, sqlengine.KExcept) != nil {
		return "the query compares whole rows with INTERSECT or EXCEPT"
	}
	return ""
}

// compareColumns compares, for each output column, the part of the query that computes it. blocked says
// why the queries cannot be taken apart that way, if they can't.
func compareColumns(oldTree, newTree *sqlengine.Expr, oldOrder, newOrder []string, d *sqlengine.Dialect) (out *QueryComparison, blocked string) {
	defer func() {
		if r := recover(); r != nil {
			out, blocked = nil, fmt.Sprintf("the query could not be split by column: %v", r)
		}
	}()
	for _, tree := range []*sqlengine.Expr{oldTree, newTree} {
		if blocked = unsplittable(tree, d); blocked != "" {
			return nil, blocked
		}
	}
	oldNames, _ := outputNames(oldTree)
	newNames, _ := outputNames(newTree)

	out = &QueryComparison{Verdict: QueryChanged, oldColumns: oldNames, newColumns: newNames, ordered: inOrder(oldOrder) && inOrder(newOrder)}
	var kept, same []string
	for _, name := range oldNames {
		if slices.Contains(newNames, name) {
			kept = append(kept, name)
		} else {
			out.Removed = append(out.Removed, name)
		}
	}
	for _, name := range newNames {
		if !slices.Contains(oldNames, name) {
			out.Added = append(out.Added, name)
		}
	}
	oldTree, newTree = oldTree.Copy(), newTree.Copy()
	markSelects(oldTree, d)
	markSelects(newTree, d)
	defer func() {
		if out != nil {
			out.dropRepeated()
		}
	}()
	whole := queryPair{before: oldTree, after: newTree}
	sameQuery := func(p queryPair) bool {
		if p.beforeText == p.afterText {
			return true
		}
		p = p.merged(d)
		return treeText(p.before) == treeText(p.after) || (rowsWithin(p.before, p.after) && rowsWithin(p.after, p.before))
	}
	// Most columns are unchanged, so rule them out in groups. Once that has taken too much work, the columns
	// that are left count as changed.
	split := func(names []string, holds func(p queryPair) bool, work int) (changed []string, ok bool) {
		same = nil
		var visit func(names []string, from queryPair)
		visit = func(names []string, from queryPair) {
			if len(names) == 0 {
				return
			}
			if work <= 0 {
				changed = append(changed, names...)
				return
			}
			part := from.columns(names, d)
			work -= len(from.beforeText) + len(from.afterText) + len(part.beforeText) + len(part.afterText)
			switch {
			case holds(part):
				same = append(same, names...)
			case len(names) == 1:
				changed = append(changed, names[0])
			default:
				visit(names[:len(names)/2], part)
				visit(names[len(names)/2:], part)
			}
		}
		visit(names, whole)
		// Columns can match one by one and still be paired up differently, so check them together too.
		return changed, holds(whole.columns(same, d))
	}
	reordered := !slices.Equal(orderAmong(oldOrder, kept), orderAmong(newOrder, kept))
	rows := whole.columns(nil, d)
	ok := sameQuery(rows)
	if ok {
		out.Changed, ok = split(kept, sameQuery, maxSplitWork)
	}
	if !ok {
		out.RowsChanged, out.Changed = true, nil
		for _, direction := range []RowDirection{RowsOnlyRemoved, RowsOnlyAdded} {
			holds := func(p queryPair) bool {
				if direction == RowsOnlyRemoved {
					p.before, p.after = p.after, p.before
				}
				if rowsWithin(p.before, p.after) {
					return true
				}
				p = p.merged(d)
				return rowsWithin(p.before, p.after)
			}
			if !holds(rows) {
				continue
			}
			changed, ok := split(kept, holds, maxSplitWork)
			if !ok {
				changed = kept
			}
			out.RowsOnly, out.Changed, out.Reordered = direction, changed, reordered
			break
		}
		return out, ""
	}
	out.Reordered = reordered
	if len(out.Changed)+len(out.Added)+len(out.Removed) == 0 && !out.Reordered {
		out.Verdict = QueryEquivalent
	}
	return out, ""
}

// maxSplitWork bounds the text of the queries that are compared to find the columns that change. It takes a few
// seconds, and few queries come near it.
const maxSplitWork = 200_000_000

// queryPair holds two versions of a query, marked by markSelects, and their treeText.
type queryPair struct {
	before, after         *sqlengine.Expr
	beforeText, afterText string
}

// columns returns both queries reduced to the given output columns, or to their rows alone.
func (p queryPair) columns(names []string, d *sqlengine.Dialect) queryPair {
	p.before, p.after = columnPart(p.before, names, d), columnPart(p.after, names, d)
	p.beforeText, p.afterText = treeText(p.before), treeText(p.after)
	return p
}

func (p queryPair) merged(d *sqlengine.Dialect) queryPair {
	p.before, p.after = p.before.Copy(), p.after.Copy()
	mergeSubqueries(p.before, d)
	mergeSubqueries(p.after, d)
	return p
}

func outputNames(tree *sqlengine.Expr) (names []string, blocked string) {
	for _, s := range tree.Selects() {
		switch name := s.AliasOrName(); {
		case name == "*" || s.IsStar():
			return nil, "SELECT * reads a table without declared columns"
		case name == "":
			return nil, "an output column has no name"
		case slices.Contains(names, name):
			return nil, "two output columns are named " + name
		default:
			names = append(names, name)
		}
	}
	return names, ""
}

// columnPart returns the query, marked by markSelects, reduced to the given output columns, or to its rows alone.
func columnPart(tree *sqlengine.Expr, names []string, d *sqlengine.Dialect) *sqlengine.Expr {
	tree = tree.Copy()
	selects := make([]*sqlengine.Expr, 0, len(names)+1)
	for _, name := range names {
		for _, s := range tree.Selects() {
			if s.AliasOrName() == name {
				selects = append(selects, s)
			}
		}
	}
	if len(names) == 0 {
		selects = append(selects, sqlengine.LiteralInt(1))
	}
	tree.Set("expressions", selects)
	open := openColumns(tree)
	placeholders := func(tree *sqlengine.Expr) []*sqlengine.Expr {
		return slices.DeleteFunc(tree.FindAllList(sqlengine.KAlias), func(a *sqlengine.Expr) bool { return a.Alias() != "_" })
	}
	written := slices.ContainsFunc(placeholders(tree), func(a *sqlengine.Expr) bool { return treeText(a.This()) != treeText(sqlengine.LiteralInt(1)) })
	tree = sqlengine.PushdownProjections(tree, nil, true, d)
	// A dropped column can hold a subquery that was the only one to read a column further down, so go on
	// until nothing is left to drop, or until a column goes that something still reads.
	for {
		for left := len(tree.FindAllList(sqlengine.KColumn)); ; {
			next := sqlengine.PushdownProjections(tree.Copy(), nil, true, d)
			columns := len(next.FindAllList(sqlengine.KColumn))
			if columns == left || missingColumn(next) != "" {
				break
			}
			tree, left = next, columns
		}
		if !dropUniqueJoins(tree) {
			break
		}
	}
	if !written {
		// A SELECT left without columns gets MAX(1) or 1, depending on whether a dropped column had an
		// aggregate anywhere, even in a subquery of its own. The marks of markSelects say what matters.
		for _, item := range placeholders(tree) {
			item.Set("this", sqlengine.LiteralInt(1))
		}
	}
	for name := range openColumns(tree) {
		if !open[name] {
			panic("it is unclear which table " + name + " comes from")
		}
	}
	if missing := missingColumn(tree); missing != "" {
		panic("it is unclear what defines " + missing)
	}
	sortSubqueryColumns(tree)
	return tree
}

// sortSubqueryColumns puts the columns of each subquery in FROM in the order of their names, as the query
// around it reads them by name.
func sortSubqueryColumns(tree *sqlengine.Expr) {
	for _, sub := range tree.FindAllList(sqlengine.KSubquery) {
		if !sub.Parent().IsA(sqlengine.KFrom, sqlengine.KJoin) || len(sub.AliasColumnNames()) > 0 {
			continue
		}
		operands, _ := setOperands(sub)
		if !operands[0].IsA(sqlengine.KSelect) || operands[0].ArgB("kind") {
			continue
		}
		names, _ := outputNames(operands[0])
		order := make([]int, len(names))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool { return names[order[i]] < names[order[j]] })
		if len(names) == 0 || slices.ContainsFunc(append(operands, sub, sub.This()), usesPositions) ||
			slices.ContainsFunc(operands, func(o *sqlengine.Expr) bool { return len(o.Selects()) != len(names) }) {
			continue
		}
		for _, o := range operands {
			sorted := make([]*sqlengine.Expr, 0, len(names))
			for _, i := range order {
				sorted = append(sorted, o.Selects()[i])
			}
			o.Set("expressions", sorted)
		}
	}
}

// usesPositions reports whether GROUP BY or ORDER BY names columns by their number, or uses all in order.
func usesPositions(query *sqlengine.Expr) bool {
	return slices.ContainsFunc(append(query.ArgE("group").Expressions(), query.ArgE("order").Expressions()...), func(e *sqlengine.Expr) bool {
		return e.IsA(sqlengine.KLiteral, sqlengine.KVar) || (e.IsA(sqlengine.KOrdered) && e.This().IsA(sqlengine.KLiteral, sqlengine.KVar))
	}) || query.ArgE("group").ArgB("all")
}

// singleRowFunctionDialects are the dialects where a function in a SELECT list never returns several rows.
var singleRowFunctionDialects = []string{
	dialectBigQuery, dialectSnowflake, "athena", "trino", "presto", "tsql", "fabric", "synapse", "mysql", dialectOracle,
}

// keepsColumns reports whether dropping an unused column from sel could change the rest of its result.
func keepsColumns(sel *sqlengine.Expr, d *sqlengine.Dialect) bool {
	if sel.ArgB("kind") {
		return true // SELECT AS STRUCT returns the columns as one
	}
	if group := sel.ArgE("group"); group != nil {
		if group.ArgB("all") {
			return true // the columns decide the groups
		}
		for _, g := range group.Expressions() {
			if g.IsA(sqlengine.KLiteral) {
				return true // GROUP BY 1 would point at another column
			}
		}
	}
	if order := sel.ArgE("order"); order != nil {
		for _, o := range order.Expressions() {
			if o.This().IsA(sqlengine.KLiteral, sqlengine.KVar) {
				return true // ORDER BY 1 and ORDER BY ALL
			}
		}
	}
	for _, p := range sel.Selects() {
		if star := p.Find(sqlengine.KStar); p.IsStar() && len(star.ArgL("except_"))+len(star.ArgL("replace"))+len(star.ArgL("rename")) > 0 {
			return true // pruning would read the table's own column instead
		}
		if slices.Contains(singleRowFunctionDialects, d.Name) {
			continue
		}
		for _, f := range p.FindAllList(sqlengine.KAnonymous, sqlengine.KGenerateSeries) {
			if !isOwnCall(f) {
				return true
			}
		}
	}
	return false
}

// markSelects records on each SELECT what pruning its columns must not lose: whether it folds its input
// into one row, since SELECT MAX(x) FROM t would look like SELECT x FROM t, and whether it needs all its
// columns, which pruning leaves alone under DISTINCT.
func markSelects(tree *sqlengine.Expr, d *sqlengine.Dialect) {
	allColumns := func(query *sqlengine.Expr) {
		if !query.ArgB("distinct") {
			query.Set("distinct", sqlengine.New(sqlengine.KDistinct, "expressions", []*sqlengine.Expr{sqlengine.LiteralString("not distinct")}))
		}
	}
	// ORDER BY ... LIMIT after a set operation picks rows by its output columns, which pruning does not see.
	for _, q := range tree.FindAllList(sqlengine.KSetOperation, sqlengine.KSubquery) {
		if q.ArgB("order") && (q.ArgB("limit") || q.ArgB("offset")) {
			allColumns(q.UnnestSubqueryOrParen())
		}
	}
	for _, s := range tree.FindAllList(sqlengine.KSelect) {
		marks := slices.Clone(s.ArgL("operation_modifiers"))
		if s.ArgE("group") == nil {
			marks = append(marks, sqlengine.LiteralString(rowsPerInput(s)))
		}
		if keepsColumns(s, d) {
			allColumns(s)
		}
		if repeatsRows(s, d) {
			marks = append(marks, sqlengine.LiteralString(severalRows))
		}
		s.Set("operation_modifiers", marks)
	}
}

// severalRows marks a SELECT that may return several rows for one of its input or for one group.
const severalRows = "several rows"

// repeatsRows reports whether a function in the SELECT list of s, such as UNNEST, may return several rows.
func repeatsRows(s *sqlengine.Expr, d *sqlengine.Dialect) bool {
	return slices.ContainsFunc(s.Selects(), func(p *sqlengine.Expr) bool {
		return slices.ContainsFunc(p.FindAllList(sqlengine.KUDTF, sqlengine.KUnnest, sqlengine.KInline, sqlengine.KGenerateSeries, sqlengine.KAnonymous), func(f *sqlengine.Expr) bool {
			switch {
			case f.FindAncestor(sqlengine.KSelect) != s || f.ArgKey() == "unnest" || isOwnCall(f):
				return false
			case f.IsA(sqlengine.KAnonymous, sqlengine.KGenerateSeries):
				return !slices.Contains(singleRowFunctionDialects, d.Name)
			}
			return true
		})
	})
}

// rowsPerInput says whether a SELECT without GROUP BY aggregates its whole input.
func rowsPerInput(s *sqlengine.Expr) string {
	perRow := false
	var unknown []string
	for _, p := range s.Selects() {
		perRow = perRow || p.IsStar()
		for _, e := range p.FindAllList(sqlengine.KAggFunc, sqlengine.KAnonymous, sqlengine.KColumn) {
			if e.FindAncestor(sqlengine.KSelect) != s {
				continue
			}
			switch {
			case isOwnCall(e):
			case e.IsA(sqlengine.KAnonymous):
				unknown = append(unknown, strings.ToLower(e.Name()))
			case e.IsA(sqlengine.KAggFunc):
				if !isWindowed(e) {
					return "aggregate"
				}
			case !insideCall(e, p):
				perRow = true
			}
		}
	}
	if s.ArgE("having") != nil {
		return "aggregate"
	}
	if perRow || len(unknown) == 0 {
		return "rows"
	}
	sort.Strings(unknown)
	return "unknown " + strings.Join(slices.Compact(unknown), ",") // may be a user-defined aggregate
}

// insideCall reports whether e is an argument of an aggregate, or of a function that may be one.
func insideCall(e, top *sqlengine.Expr) bool {
	for p := e.Parent(); p != nil && e != top; p = p.Parent() {
		if p.IsA(sqlengine.KAggFunc) || (p.IsA(sqlengine.KAnonymous) && !isOwnCall(p)) {
			return true
		}
		if p == top {
			break
		}
	}
	return false
}

func isWindowed(agg *sqlengine.Expr) bool {
	for e := agg; e.Parent() != nil && e.ArgKey() == "this"; e = e.Parent() {
		switch p := e.Parent(); {
		case p.IsA(sqlengine.KWindow):
			return true
		case !p.IsA(sqlengine.KIgnoreNulls, sqlengine.KRespectNulls, sqlengine.KFilter, sqlengine.KWithinGroup):
			return false
		}
	}
	return false
}

func treeText(e *sqlengine.Expr) string {
	var b strings.Builder
	(&treeWriter{b: &b, reorder: true}).write(e)
	return b.String()
}

// treeWriter writes a syntax tree as text that is equal only for trees that mean the same. Unlike
// generated SQL it cannot lose a construct, and unlike Expr.Hash it keeps the case of names.
type treeWriter struct {
	b *strings.Builder
	// reorder also ignores the order of operands that commute.
	reorder bool
}

// derivedMeta lists the metadata that says where a node came from, or repeats what the tree holds.
var derivedMeta = map[string]bool{
	"dot_parts": true, "is_table": true, "nonnull": true, "query_type": true,
	"line": true, "col": true, "start": true, "end": true,
}

func (w *treeWriter) text(e *sqlengine.Expr) string {
	var b strings.Builder
	(&treeWriter{b: &b, reorder: w.reorder}).write(e)
	return b.String()
}

func (w *treeWriter) list(name string, items []string, sorted bool) {
	if sorted {
		sort.Strings(items)
	}
	w.b.WriteString(name + "(" + strings.Join(items, " ") + ")")
}

func (w *treeWriter) write(e *sqlengine.Expr) {
	for e.IsA(sqlengine.KParen) {
		e = e.This() // the tree already holds the precedence
	}
	if e == nil {
		w.b.WriteString("nil")
		return
	}
	if w.reorder && w.writeReordered(e) {
		return
	}

	w.b.WriteString(e.Kind().Name())
	w.b.WriteByte('(')
	keys := e.ArgKeys()
	sort.Strings(keys)
	for _, key := range keys {
		value := e.Arg(key)
		if value == nil || (key == "desc" && value == false) || (e.IsA(sqlengine.KIdentifier) && key == "quoted") {
			continue // ASC is the default, and names are already in the case they resolve to
		}
		if e.IsA(sqlengine.KJoin) && ((key == "kind" && value == "OUTER" && e.ArgS("side") != "") ||
			(key == "kind" && value == "INNER" && (e.ArgB("on") || e.ArgB("using")))) {
			continue // LEFT OUTER JOIN and INNER JOIN are the long forms of LEFT JOIN and JOIN
		}
		if list, ok := value.([]*sqlengine.Expr); ok && len(list) == 0 {
			continue
		}
		w.b.WriteString(key + "=")
		w.writeValue(value)
		w.b.WriteByte(' ')
	}
	meta := e.Meta()
	names := make([]string, 0, len(meta))
	for name := range meta {
		if !derivedMeta[name] {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		w.b.WriteString("@" + name + "=")
		w.writeValue(meta[name])
		w.b.WriteByte(' ')
	}
	w.b.WriteByte(')')
}

func (w *treeWriter) writeValue(value any) {
	switch x := value.(type) {
	case *sqlengine.Expr:
		w.write(x)
	case []*sqlengine.Expr:
		w.b.WriteByte('[')
		for _, item := range x {
			w.write(item)
			w.b.WriteByte(' ')
		}
		w.b.WriteByte(']')
	case []any:
		w.b.WriteByte('[')
		for _, item := range x {
			w.writeValue(item)
			w.b.WriteByte(' ')
		}
		w.b.WriteByte(']')
	case string:
		w.b.WriteString(strconv.Quote(x))
	default:
		fmt.Fprintf(w.b, "%T:%v", x, x)
	}
}

// writeReordered writes the expressions that have several spellings with one meaning.
func (w *treeWriter) writeReordered(e *sqlengine.Expr) bool {
	switch e.Kind() { //nolint:exhaustive // every other kind has one spelling
	case sqlengine.KAnd, sqlengine.KOr:
		parts := flatten(e, e.Kind())
		operands := make([]string, 0, len(parts))
		for _, operand := range parts {
			operands = append(operands, w.text(operand))
		}
		w.list(e.Kind().Name(), operands, true)
	case sqlengine.KEQ, sqlengine.KNEQ, sqlengine.KNullSafeEQ:
		w.list(e.Kind().Name(), []string{w.text(e.This()), w.text(e.Expression())}, true)
	case sqlengine.KGT:
		w.list("LT", []string{w.text(e.Expression()), w.text(e.This())}, false)
	case sqlengine.KLT:
		w.list("LT", []string{w.text(e.This()), w.text(e.Expression())}, false)
	case sqlengine.KGTE:
		w.list("LTE", []string{w.text(e.Expression()), w.text(e.This())}, false)
	case sqlengine.KLTE:
		w.list("LTE", []string{w.text(e.This()), w.text(e.Expression())}, false)
	default:
		return false
	}
	return true
}

func flatten(e *sqlengine.Expr, kind sqlengine.Kind) []*sqlengine.Expr {
	for e.IsA(sqlengine.KParen) {
		e = e.This()
	}
	if e == nil || e.Kind() != kind {
		return []*sqlengine.Expr{e}
	}
	return append(flatten(e.This(), kind), flatten(e.Expression(), kind)...)
}
