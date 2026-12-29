package sqlparser

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// An unqualified name can mean a column of any source, a column of an outer query, or another output
// column of the same SELECT. Which one wins depends on the platform and on columns the query does not
// show. So where there is a choice, comparing replaces the name with a call that holds every candidate:
// the queries then match only if all of them do, and no candidate is pruned as unused.
const (
	// openName stands for such a name until the sources' columns are known: (name, clause).
	openName = "bruin_open_name"
	// oneOfNames is a resolved one: (name, clause, candidates...).
	oneOfNames = "bruin_one_of"
	// wholeRow is a table alias used as a value, as in TO_JSON(alias): (alias, whether pruning can change it,
	// the order of its columns, columns...). It lists the columns of a subquery so that pruning keeps them.
	wholeRow = "bruin_whole_row"
	// changedColumn marks a column whose values differ in the new version of the table it comes from.
	changedColumn = "bruin_changed"
	// keptRows filters a table that has fewer rows in this version than in the other: (table).
	keptRows = "bruin_kept_rows"
	// otherFields stands for the fields of a struct that nobody named: (struct).
	otherFields = "bruin_other_fields"
	// variable is a name that may be a declared variable: (name, one of the values below).
	variable       = "bruin_variable"
	unchangedValue = "same"
	valueBefore    = "old"
	valueAfter     = "new"

	// selectClause is the argument of a SELECT that holds its output columns.
	selectClause = "expressions"
	functionKind = "FUNCTION" // of CREATE
)

func isCallTo(e *sqlengine.Expr, name string) bool {
	return e.IsA(sqlengine.KAnonymous) && e.Name() == name
}

// isOwnCall reports whether e is a call that comparing added. None of them returns several rows or aggregates.
func isOwnCall(e *sqlengine.Expr) bool {
	return isCallTo(e, oneOfNames) || isCallTo(e, wholeRow) || isCallTo(e, changedColumn) || isCallTo(e, otherFields) || isCallTo(e, keptRows) || isCallTo(e, variable)
}

func newCall(name string, args ...*sqlengine.Expr) *sqlengine.Expr {
	return sqlengine.New(sqlengine.KAnonymous, "this", name, "expressions", args)
}

// aliasesAfterGroupingDialects are the dialects where only the clauses that run after WHERE can name an
// output column of the same SELECT.
var aliasesAfterGroupingDialects = []string{
	dialectBigQuery, "postgres", "athena", "trino", "presto", "tsql", "fabric", "synapse", "mysql", dialectOracle,
}

func seesAliases(clause string, d *sqlengine.Dialect) bool {
	switch clause {
	case "order", "group", "having", "qualify", "windows", "distinct":
		return true
	case "from_", "joins", "laterals":
		return d.Name == "clickhouse"
	default:
		return !slices.Contains(aliasesAfterGroupingDialects, d.Name)
	}
}

// enclosingSelect returns the SELECT that e belongs to, with the clause and the item of it that hold e.
// It returns nil where a name has one meaning, such as the ORDER BY of a set operation.
func enclosingSelect(e *sqlengine.Expr) (sel *sqlengine.Expr, clause string, item *sqlengine.Expr) {
	for p := e.Parent(); p != nil; e, p = p, p.Parent() {
		switch {
		case p.IsA(sqlengine.KSelect):
			return p, e.ArgKey(), e
		case p.IsA(sqlengine.KPivot), p.IsA(sqlengine.KStar) && e.ArgKey() != "replace", e.ArgKey() == "using":
			return nil, "", nil // the names of input columns, not values
		case p.IsA(sqlengine.KSetOperation, sqlengine.KSubquery):
			if key := e.ArgKey(); key == "order" || key == "limit" || key == "offset" {
				return nil, "", nil
			}
		}
	}
	return nil, "", nil
}

// outerSelect returns the SELECT whose names a subquery can also use, if any, and the clause it is in.
func outerSelect(sel *sqlengine.Expr, d *sqlengine.Dialect) (*sqlengine.Expr, string) {
	for e := sel; e.Parent() != nil; e = e.Parent() {
		switch p := e.Parent(); {
		case p.IsA(sqlengine.KCTE):
			return nil, ""
		case p.IsA(sqlengine.KFrom) && !e.IsA(sqlengine.KLateral, sqlengine.KUnnest):
			return nil, ""
		case p.IsA(sqlengine.KJoin) && e.ArgKey() == "this" && !e.IsA(sqlengine.KLateral, sqlengine.KUnnest) && d.Name != dialectDuckDB:
			return nil, "" // DuckDB makes a joined subquery lateral on its own
		case p.IsA(sqlengine.KSelect):
			return p, e.ArgKey()
		}
	}
	return nil, ""
}

// markOpenNames replaces the unqualified names that have several possible meanings with openName calls,
// before the engine picks one of them.
func markOpenNames(tree *sqlengine.Expr, d *sqlengine.Dialect, traits map[*sqlengine.Expr]starTraits) {
	nodes := 0
	aliases := map[string]bool{}
	for _, t := range tree.FindAllList(sqlengine.KTable) {
		aliases[strings.ToLower(t.Name())] = true
	}
	for _, a := range tree.FindAllList(sqlengine.KTableAlias) {
		aliases[strings.ToLower(a.Name())] = true
	}
	sources := map[*sqlengine.Expr][]*querySource{}
	for _, c := range tree.FindAllList(sqlengine.KColumn) {
		parts := c.Parts()
		if c.IsStar() || len(parts) == 0 {
			continue
		}
		name := parts[0].Name()
		isAlias := aliases[strings.ToLower(name)]
		sel, clause, item := enclosingSelect(c)
		if sel == nil || (isAlias && len(parts) > 1) {
			continue
		}
		if isAlias {
			var row *querySource
			isRow := false
			prunable := slices.ContainsFunc(sel.Selects(), func(s *sqlengine.Expr) bool {
				return s != item && s.IsA(sqlengine.KAlias) && strings.EqualFold(s.Alias(), name)
			})
			for s := sel; s != nil; s, _ = outerSelect(s, d) {
				if sources[s] == nil {
					sources[s] = selectSources(s)
				}
				for _, src := range sources[s] {
					matches := src.row && strings.EqualFold(src.alias, name)
					if matches && row == nil {
						row = src
					}
					isRow = isRow || matches
					// The name can also be a column of a subquery, or another output column.
					prunable = prunable || (src.derived && (src.open || src.has(name) || src != row && matches))
				}
			}
			if isRow {
				if row.derived {
					nodes += len(row.columns)
					prunable = prunable || nodes > maxInlinedNodes || len(row.node.AliasColumnNames()) > 0
				}
				args := []*sqlengine.Expr{sqlengine.LiteralString(name), sqlengine.LiteralString(strconv.FormatBool(prunable))}
				if row.derived {
					order := columnOrder(row.node.UnnestSubqueryOrParen(), traits)
					args = append(args, sqlengine.LiteralString(strings.Join(order, orderBreak)))
				}
				if row.derived && !prunable {
					for _, column := range row.columns {
						args = append(args, sqlengine.ColumnExpr(sqlengine.ToIdentifier(column, nil), sqlengine.ToIdentifier(row.alias, nil), nil, nil, nil, nil, false))
					}
				}
				value := newCall(wholeRow, args...)
				if c == item && clause == selectClause {
					value = sqlengine.AliasExpr(value, sqlengine.ToIdentifier(name, nil), nil, false)
				}
				c.Replace(value)
				continue
			}
		}
		outer, _ := outerSelect(sel, d)
		if outer == nil && !slices.ContainsFunc(sel.Selects(), func(s *sqlengine.Expr) bool {
			return s != item && s.IsA(sqlengine.KAlias) && strings.EqualFold(s.Alias(), name) &&
				(!s.This().IsA(sqlengine.KColumn) || s.This().Name() != name)
		}) {
			continue
		}
		open := newCall(openName, sqlengine.LiteralString(name), sqlengine.LiteralString(clause))
		if len(parts) > 1 {
			fields := []*sqlengine.Expr{open}
			for _, part := range parts[1:] {
				fields = append(fields, part.Copy())
			}
			open = sqlengine.DotBuild(fields)
		}
		if c == item && clause == selectClause {
			open = sqlengine.AliasExpr(open, sqlengine.ToIdentifier(c.Name(), nil), nil, false)
		}
		c.Replace(open)
	}
}

// numberUnionStars replaces SELECT * FROM t with t's columns by position where it follows a SELECT that
// names its columns in a UNION, as that says how many t has.
func numberUnionStars(tree *sqlengine.Expr) {
	for _, op := range tree.FindAllList(sqlengine.KSetOperation) {
		if op.Parent().IsA(sqlengine.KSetOperation) {
			continue
		}
		operands, byPosition := setOperands(op)
		if !byPosition {
			continue
		}
		names := operands[0].Selects()
		if len(names) == 0 || slices.ContainsFunc(names, func(s *sqlengine.Expr) bool { return s.IsStar() || s.AliasOrName() == "" }) {
			continue
		}
		for _, sel := range operands[1:] {
			table := sel.ArgE("from_").This()
			if !isPlainStar(sel) || !table.This().IsA(sqlengine.KIdentifier) || readsCTE(table) {
				continue
			}
			columns := make([]*sqlengine.Expr, 0, len(names))
			for i, name := range names {
				column := sqlengine.ToIdentifier(fmt.Sprintf("column %d of %s", i+1, table.Name()), nil)
				alias := sqlengine.ToIdentifier(table.AliasOrName(), nil)
				columns = append(columns, sqlengine.AliasExpr(
					sqlengine.ColumnExpr(column, alias, nil, nil, nil, nil, false), sqlengine.ToIdentifier(name.AliasOrName(), nil), nil, false,
				))
			}
			sel.Set("expressions", columns)
		}
	}
}

// setOperands returns the queries a set operation combines, and whether it matches their columns by position.
func setOperands(e *sqlengine.Expr) (operands []*sqlengine.Expr, byPosition bool) {
	e = e.UnnestSubqueryOrParen()
	if !e.IsA(sqlengine.KSetOperation) {
		return []*sqlengine.Expr{e}, e.IsA(sqlengine.KSelect)
	}
	left, leftOK := setOperands(e.This())
	right, rightOK := setOperands(e.Expression())
	return append(left, right...), leftOK && rightOK && !e.ArgB("by_name") && e.KindText() == "" && e.SideText() == ""
}

// isPlainStar reports whether sel is SELECT * over a single table.
func isPlainStar(sel *sqlengine.Expr) bool {
	table := sel.ArgE("from_").This()
	if len(sel.Selects()) != 1 || !table.IsA(sqlengine.KTable) || len(table.AliasColumnNames()) > 0 {
		return false
	}
	for _, e := range []*sqlengine.Expr{sel, table} {
		if len(e.ArgL("joins"))+len(e.ArgL("laterals"))+len(e.ArgL("pivots")) > 0 {
			return false
		}
	}
	star := sel.Selects()[0]
	if star.IsA(sqlengine.KColumn) {
		star = star.This()
	}
	return star.IsA(sqlengine.KStar) && len(star.ArgL("except_"))+len(star.ArgL("replace"))+len(star.ArgL("rename")) == 0
}

// querySource is one table or subquery that a SELECT reads.
type querySource struct {
	node    *sqlengine.Expr
	alias   string
	columns []string
	// open means columns may be missing some. derived means they come from a subquery, which pruning can change.
	open, derived bool
	// row means the alias can stand for the whole row, as in TO_JSON(alias).
	row bool
}

func (s *querySource) has(name string) bool {
	return slices.ContainsFunc(s.columns, func(c string) bool { return strings.EqualFold(c, name) })
}

// rest lists the columns that stand for others nobody named.
func (s *querySource) rest() []string {
	return slices.DeleteFunc(slices.Clone(s.columns), func(c string) bool { return !strings.HasPrefix(c, otherColumnsPrefix) })
}

// sharing lists the columns that can be called name, in their order: the first of them is what the name means in
// firstDuplicateDialects.
func (s *querySource) sharing(name string) []string {
	return slices.DeleteFunc(slices.Clone(s.columns), func(c string) bool {
		return !strings.EqualFold(c, name) && !strings.HasPrefix(c, otherColumnsPrefix)
	})
}

func selectSources(sel *sqlengine.Expr) []*querySource {
	var out []*querySource
	var add func(e *sqlengine.Expr)
	add = func(e *sqlengine.Expr) {
		if e == nil {
			return
		}
		src := &querySource{node: e, alias: e.AliasOrName(), open: true, row: e.IsA(sqlengine.KTable, sqlengine.KSubquery)}
		query := e
		if e.IsA(sqlengine.KLateral) {
			query = e.This()
		}
		if query.IsA(sqlengine.KSubquery) {
			if inner := query.UnnestSubqueryOrParen(); inner.IsA(sqlengine.KQuery) {
				src.derived = true
				src.columns, src.open = queryColumns(inner)
				if names := e.AliasColumnNames(); len(names) > 0 {
					src.columns = names
				}
				src.open = src.open || len(e.ArgL("pivots")) > 0
			} else {
				add(inner) // parentheses around a join
			}
		}
		out = append(out, src)
		for _, join := range e.ArgL("joins") {
			add(join.This())
		}
		for _, lateral := range e.ArgL("laterals") {
			add(lateral)
		}
	}
	add(sel.ArgE("from_").This())
	for _, join := range sel.ArgL("joins") {
		add(join.This())
	}
	for _, lateral := range sel.ArgL("laterals") {
		add(lateral)
	}
	return out
}

func queryColumns(query *sqlengine.Expr) (names []string, open bool) {
	for e := query; e != nil; e = e.This().UnnestSubqueryOrParen() {
		open = open || e.ArgB("kind") || e.ArgB("by_name") // SELECT AS STRUCT, UNION BY NAME
		if !e.IsA(sqlengine.KSetOperation) {
			break
		}
	}
	for _, s := range query.Selects() {
		open = open || s.IsStar()
		names = append(names, s.AliasOrName())
	}
	return names, open
}

// nameResolver replaces openName calls, and the names the engine could not resolve, with what they can mean.
type nameResolver struct {
	d       *sqlengine.Dialect
	items   map[*sqlengine.Expr]bool // output columns: false while their own names are resolved, then true
	nodes   int
	sources map[*sqlengine.Expr][]*querySource
}

func resolveOpenNames(tree *sqlengine.Expr, d *sqlengine.Dialect) error {
	r := &nameResolver{d: d, items: map[*sqlengine.Expr]bool{}, sources: map[*sqlengine.Expr][]*querySource{}}
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		for _, item := range sel.Selects() {
			if err := r.item(item); err != nil {
				return err
			}
		}
	}
	return r.names(tree)
}

func (r *nameResolver) item(item *sqlengine.Expr) error {
	if done, seen := r.items[item]; seen {
		if !done {
			return errors.New("output columns refer to each other")
		}
		return nil
	}
	r.items[item] = false
	err := r.names(item)
	r.items[item] = true
	return err
}

func (r *nameResolver) names(e *sqlengine.Expr) error {
	for _, n := range e.FindAllList(sqlengine.KAnonymous, sqlengine.KColumn) {
		if n.IsA(sqlengine.KColumn) && n.Text("table") != "" && !n.IsStar() {
			if err := r.qualified(n); err != nil {
				return err
			}
			continue
		}
		if isCallTo(n, openName) || (n.IsA(sqlengine.KColumn) && n.Text("table") == "" && !n.IsStar()) {
			if err := r.resolve(n); err != nil {
				return err
			}
		}
	}
	return nil
}

// qualified replaces alias.name with every column it can mean, when the subquery called alias has columns
// that nobody named.
func (r *nameResolver) qualified(n *sqlengine.Expr) error {
	name := n.Name()
	if strings.HasPrefix(name, otherColumnsPrefix) || isCallTo(n.Parent(), oneOfNames) {
		return nil
	}
	var src *querySource
	for sel := n.FindAncestor(sqlengine.KSelect); sel != nil && src == nil; sel = sel.FindAncestor(sqlengine.KSelect) {
		for _, s := range r.selectSources(sel) {
			if strings.EqualFold(s.alias, n.Text("table")) {
				src = s
			}
		}
	}
	if src == nil || !src.derived {
		return nil
	}
	sharesName := src.has(name) && slices.Contains(firstDuplicateDialects, r.d.Name)
	if sharesName && src.open {
		return errors.Errorf("%s.%s may be one of several columns", src.alias, name)
	}
	rest := src.rest()
	if len(rest) == 0 || (src.has(name) && !sharesName) {
		return nil
	}
	args := []*sqlengine.Expr{sqlengine.LiteralString(name), sqlengine.LiteralString("")}
	for _, c := range src.sharing(name) {
		args = append(args, sqlengine.ColumnExpr(sqlengine.ToIdentifier(c, nil), sqlengine.ToIdentifier(n.Text("table"), nil), nil, nil, nil, nil, false))
	}
	call := newCall(oneOfNames, args...)
	if n.Parent().IsA(sqlengine.KSelect) && n.ArgKey() == selectClause {
		call = sqlengine.AliasExpr(call, sqlengine.ToIdentifier(name, nil), nil, false)
	}
	n.Replace(call)
	return nil
}

func (r *nameResolver) selectSources(sel *sqlengine.Expr) []*querySource {
	if r.sources[sel] == nil {
		r.sources[sel] = selectSources(sel)
	}
	return r.sources[sel]
}

func (r *nameResolver) resolve(n *sqlengine.Expr) error {
	sel, clause, item := enclosingSelect(n)
	if sel == nil {
		return nil // an output column of the query it is attached to, or already replaced
	}
	name, writtenIn := n.Name(), clause
	if n.IsA(sqlengine.KAnonymous) {
		name, writtenIn = n.Expressions()[0].Name(), n.Expressions()[1].Name()
	}
	if n.IsA(sqlengine.KColumn) && n == item {
		n = sqlengine.AliasExpr(n.Copy(), sqlengine.ToIdentifier(name, nil), nil, false)
		item.Replace(n)
		r.items[n] = false
		item, n = n, n.This()
	}

	candidates := []*sqlengine.Expr{}
	exact, open := true, false
	addCandidate := func(c *sqlengine.Expr) error {
		for range c.Walk(true, nil) {
			r.nodes++
		}
		if r.nodes > maxInlinedNodes {
			return errors.New("the query's names have too many possible meanings")
		}
		if !slices.ContainsFunc(candidates, func(x *sqlengine.Expr) bool { return treeText(x) == treeText(c) }) {
			candidates = append(candidates, c)
		}
		return nil
	}

	inner := map[string]bool{}
	for first := true; sel != nil; first = false {
		aliased, passed := false, false
		if visible := seesAliases(clause, r.d); visible && (!first || seesAliases(writtenIn, r.d)) {
			for _, s := range sel.Selects() {
				if s == item {
					passed = true
					continue
				}
				// Only ClickHouse and Snowflake let an output column name a later one.
				if passed && clause == selectClause && r.d.Name != "clickhouse" && r.d.Name != dialectSnowflake {
					break
				}
				if !s.IsA(sqlengine.KAlias) || !strings.EqualFold(s.Alias(), name) {
					continue
				}
				if err := r.item(s); err != nil {
					return err
				}
				if err := addCandidate(s.This().Copy()); err != nil {
					return err
				}
				aliased = true
			}
		}
		if aliased && first && clause == "order" && n.Parent().IsA(sqlengine.KOrdered) && n.Parent().Parent() == item {
			break // ORDER BY <name> alone means the output column everywhere
		}

		certain := false
		sources := r.selectSources(sel)
		for _, src := range sources {
			if inner[strings.ToLower(src.alias)] {
				return errors.New("a subquery reuses a table alias of the query around it")
			}
			open = open || src.open
			// A column that came out of a * may be a guess, so the name can still belong to an outer query.
			certain = certain || (src.derived && src.has(name) && len(src.rest()) == 0)
			var columns []string
			switch {
			case !src.has(name):
				if src.open {
					columns = append(columns, name)
				}
				columns = append(columns, src.rest()...)
				exact = exact && len(src.rest()) == 0
			case slices.Contains(firstDuplicateDialects, r.d.Name):
				columns = src.sharing(name)
				exact = exact && len(src.rest()) == 0
			default:
				columns = append(columns, name)
			}
			for _, c := range columns {
				candidate := sqlengine.LiteralString(c)
				if src.alias == "" {
					exact = false
				} else {
					candidate = sqlengine.ColumnExpr(sqlengine.ToIdentifier(c, nil), sqlengine.ToIdentifier(src.alias, nil), nil, nil, nil, nil, false)
				}
				if err := addCandidate(candidate); err != nil {
					return err
				}
			}
		}
		for _, src := range sources {
			inner[strings.ToLower(src.alias)] = src.alias != ""
		}
		if certain {
			break
		}
		// From here on the item is the one that holds the subquery.
		child := sel
		if sel, clause = outerSelect(sel, r.d); sel != nil {
			_, _, item = enclosingSelect(child)
		}
	}

	switch {
	case len(candidates) == 0 && isCallTo(n.Parent(), variable):
		n.Replace(sqlengine.LiteralString(name))
	case len(candidates) == 0 && !open:
		return errors.Errorf("nothing the query reads has a column %s", name)
	case len(candidates) == 0 && n.IsA(sqlengine.KColumn):
		return nil // a pseudo-column, or a column of something that is not a subquery
	case len(candidates) == 1 && exact:
		n.Replace(candidates[0])
	default:
		args := append([]*sqlengine.Expr{sqlengine.LiteralString(name), sqlengine.LiteralString(writtenIn)}, candidates...)
		n.Replace(newCall(oneOfNames, args...))
	}
	return nil
}

// openColumns returns the names in tree that still have no table.
func openColumns(tree *sqlengine.Expr) map[string]bool {
	names := map[string]bool{}
	for _, c := range tree.FindAllList(sqlengine.KColumn) {
		if c.Text("table") == "" && !c.IsStar() {
			names[c.Name()] = true
		}
	}
	return names
}

// missingColumn returns a column that tree reads from a subquery that does not return it. After pruning,
// that means a definition the result depends on is gone.
func missingColumn(tree *sqlengine.Expr) string {
	ctes := map[string]*querySource{}
	for _, cte := range tree.FindAllList(sqlengine.KCTE) {
		src := &querySource{}
		if src.columns, src.open = queryColumns(cte.This()); len(cte.AliasColumnNames()) > 0 || ctes[strings.ToLower(cte.Alias())] != nil {
			src.open = true
		}
		ctes[strings.ToLower(cte.Alias())] = src
	}
	bySelect := map[*sqlengine.Expr][]*querySource{}
	for _, c := range tree.FindAllList(sqlengine.KColumn) {
		table := c.Text("table")
		if table == "" || c.IsStar() {
			continue
		}
	search:
		for p := c.Parent(); p != nil; p = p.Parent() {
			if !p.IsA(sqlengine.KSelect) {
				continue
			}
			sources, ok := bySelect[p]
			if !ok {
				sources = selectSources(p)
				for _, t := range p.FindAllList(sqlengine.KTable) {
					cte := ctes[strings.ToLower(t.Name())]
					if cte == nil || t.ArgB("db") || len(t.AliasColumnNames()) > 0 || len(t.ArgL("pivots")) > 0 {
						continue
					}
					for _, src := range sources {
						if !src.derived && src.alias == t.AliasOrName() {
							src.derived, src.columns, src.open = true, cte.columns, cte.open
						}
					}
				}
				bySelect[p] = sources
			}
			for _, src := range sources {
				if !strings.EqualFold(src.alias, table) {
					continue
				}
				if src.derived && !src.open && !src.has(c.Name()) {
					return table + "." + c.Name()
				}
				break search
			}
		}
	}
	return ""
}
