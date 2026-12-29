package sqlparser

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// RowChange is a difference between two versions of a query that can change which rows it returns.
type RowChange struct {
	// Kind is one of source, join, join condition, filter, union, group key, distinct, limit, window,
	// value and columns. The last two are output columns that something else uses to decide the rows.
	Kind string `json:"kind"`
	// In is the CTE or subquery that holds the difference, or empty for the outermost query.
	In     string `json:"in,omitempty"`
	Detail string `json:"detail"`
}

// rowEdit is a part of the new query that differs from the old one, and what stood there before.
type rowEdit struct {
	node    int    // the position of the SELECT or set operation among those of the new query
	key     string // the clause, or addedBranch or removedBranch
	item    string // the output column, for the expressions clause
	old     any
	next    *sqlengine.Expr // for a removed branch, the branch of the new query that came right after it
	changes []RowChange
}

type rowExplainer struct {
	d      *sqlengine.Dialect
	nodes  map[*sqlengine.Expr]int
	edits  []*rowEdit
	values []*rowEdit // the output columns that are computed differently
	lists  []*rowEdit // the SELECT lists that return other columns
	// oldCTEs are the CTEs that only the old query has, each with the shared one it stood before.
	oldCTEs []oldCTE
	newCTEs map[string]*sqlengine.Expr // the queries of the ones only the new query has
	gone    map[string]*sqlengine.Expr // the queries of the ones only the old query has
	order   []RowChange                // UNION branches that moved, where that can change the column names
	edit    *rowEdit                   // where add puts what it finds
	// deciding returns the columns of a subquery or CTE, by its alias, that the rows of each version depend
	// on, or nil if there is no telling.
	deciding func(isNew bool) map[string]map[string]bool
}

type oldCTE struct {
	cte    *sqlengine.Expr
	before string
}

const (
	addedBranch   = "added branch"   // node is a branch of a UNION that the old query does not have
	removedBranch = "removed branch" // node is the query that lacks a branch the old one has
)

// repeatMark sets apart the CTEs that share a name.
const repeatMark = " #"

// maxExplainChecks bounds how many variants of a query are compared to explain one change.
const maxExplainChecks = 60

func queryNodes(query *sqlengine.Expr) []*sqlengine.Expr {
	return query.FindAllList(sqlengine.KSelect, sqlengine.KSetOperation)
}

// explainUpstreams lists the changed tables that the rows of a query depend on. complete means that the
// changes in all other tables leave its rows alone.
func explainUpstreams(query *sqlengine.Expr, upstreams map[string]*QueryComparison, tables KnownTables, d *sqlengine.Dialect) (out []RowChange, complete bool) {
	defer func() {
		if r := recover(); r != nil {
			out, complete = nil, false
		}
	}()
	matters := func(changes map[string]*QueryComparison) bool {
		if len(changes) == 0 {
			return false
		}
		before, after := query.Copy(), query.Copy()
		applyUpstreams(before, changes, false)
		applyUpstreams(after, changes, true)
		known := comparedTables(before, after, tables.betweenVersions(changes), d, false)
		for _, renameAliases := range []bool{true, false} {
			if part := rowPart(before, d, known, renameAliases); part != "" && part == rowPart(after, d, known, renameAliases) {
				return false
			}
		}
		return true
	}
	rest := maps.Clone(upstreams)
	for _, name := range slices.Sorted(maps.Keys(upstreams)) {
		change := upstreams[name]
		if !matters(map[string]*QueryComparison{name: change}) {
			continue
		}
		delete(rest, name)
		detail := "reads " + name + ", whose rows may change"
		switch columns := slices.Concat(change.Changed, change.Added, change.Removed); {
		case change.Verdict == QueryUnknown:
			detail = "reads " + name + ", which cannot be compared"
		case change.RowsOnly == RowsOnlyAdded:
			detail = "reads " + name + ", which may have more rows"
		case change.RowsOnly == RowsOnlyRemoved:
			detail = "reads " + name + ", which may have fewer rows"
		case !change.RowsChanged && len(columns) > 0:
			detail = "reads " + name + ", where these columns change: " + strings.Join(columns, ", ")
		}
		out = append(out, RowChange{Kind: "source", Detail: detail})
	}
	return out, !matters(rest)
}

// explainRows lists the differences that the rows depend on. complete means that undoing all of them leaves
// the sources, joins, filters and groups of the old query, and so its rows. It does not cover output columns
// that are also computed differently. The queries are read as they were written, so that the names in the
// result are the author's.
func explainRows(oldQuery, newQuery *sqlengine.Expr, tables KnownTables, d *sqlengine.Dialect) (out []RowChange, complete bool) {
	out, complete = explainRowsWith(oldQuery, newQuery, tables, d)
	if !complete && len(tables.Complete) > 0 { // the columns may be out of date
		if other, ok := explainRowsWith(oldQuery, newQuery, KnownTables{Declared: tables.Declared}, d); ok {
			return other, true
		}
	}
	return out, complete
}

func explainRowsWith(oldQuery, newQuery *sqlengine.Expr, tables KnownTables, d *sqlengine.Dialect) (out []RowChange, complete bool) {
	defer func() {
		if r := recover(); r != nil {
			out, complete = nil, false
		}
	}()
	oldQuery, newQuery = sqlengine.NormalizeIdentifiers(oldQuery.Copy(), d), sqlengine.NormalizeIdentifiers(newQuery.Copy(), d)
	x := &rowExplainer{d: d, nodes: map[*sqlengine.Expr]int{}, newCTEs: map[string]*sqlengine.Expr{}, gone: map[string]*sqlengine.Expr{}}
	// Differences that change nothing would hide the ones that do.
	before, _ := namedQueries(oldQuery)
	after, order := namedQueries(newQuery)
	for _, name := range order {
		if before[name] != nil && after[name] != nil {
			x.alignBranches(name, before[name], after[name])
		}
	}
	before, _ = namedQueries(oldQuery)
	after, order = namedQueries(newQuery)
	for i, n := range queryNodes(newQuery) {
		x.nodes[n] = i
	}
	for _, name := range order {
		if before[name] == nil && name != "" {
			x.newCTEs[name] = after[name]
		}
	}
	for name, query := range before {
		if after[name] == nil && name != "" {
			x.gone[name] = query
		}
	}
	next, kept := "", map[string]bool{}
	for _, cte := range newQuery.ArgE("with_").Expressions() {
		kept[strings.ToLower(cte.Alias())] = true
	}
	for _, cte := range slices.Backward(oldQuery.ArgE("with_").Expressions()) {
		if name := strings.ToLower(cte.Alias()); kept[name] {
			next = name
		} else {
			x.oldCTEs = append(x.oldCTEs, oldCTE{cte: cte, before: next})
		}
	}
	known := comparedTables(oldQuery, newQuery, tables, d, false)
	oldDeciding := sync.OnceValue(func() map[string]map[string]bool { return decidingColumns(oldQuery, d, known) })
	newDeciding := sync.OnceValue(func() map[string]map[string]bool { return decidingColumns(newQuery, d, known) })
	x.deciding = func(isNew bool) map[string]map[string]bool {
		if isNew {
			return newDeciding()
		}
		return oldDeciding()
	}
	for _, name := range order {
		if old := before[name]; old != nil && after[name] != nil {
			in, _, _ := strings.Cut(name, repeatMark)
			x.queries(in, old, after[name])
		}
	}

	partsOf := func(query *sqlengine.Expr) (parts [2]string) {
		for i := range parts {
			parts[i] = rowPart(query, d, known, i == 0)
		}
		return parts
	}
	oldParts, newParts := partsOf(oldQuery), partsOf(newQuery)
	if slices.ContainsFunc([]int{0, 1}, func(i int) bool { return oldParts[i] != "" && oldParts[i] == newParts[i] }) {
		return nil, true
	}
	checks := 0
	same := func(parts [2]string, undo []*rowEdit) (ok bool) {
		defer func() {
			if r := recover(); r != nil {
				ok = false // the edit cannot be undone on its own
			}
		}()
		if checks++; checks > maxExplainChecks {
			return false
		}
		query := x.undone(newQuery, undo)
		return slices.ContainsFunc([]int{0, 1}, func(i int) bool { return parts[i] != "" && parts[i] == rowPart(query, d, known, i == 0) })
	}
	// Start from edits that are enough together, and drop those that turn out not to be needed. Whatever
	// is left when the checks run out is still enough.
	found := slices.DeleteFunc(x.edits, func(e *rowEdit) bool { return len(e.changes) == 0 })
	var enough []*rowEdit
	for _, all := range [][]*rowEdit{found, slices.Concat(x.values, found), slices.Concat(x.lists, found), slices.Concat(x.lists, x.values, found)} {
		if complete = len(all) > 0 && same(oldParts, all); complete {
			enough = all
			break
		}
	}
	if complete {
		var needed func(edits, others []*rowEdit) []*rowEdit
		needed = func(edits, others []*rowEdit) []*rowEdit {
			switch {
			case len(edits) == 0 || same(oldParts, others):
				return nil
			case len(edits) == 1:
				return edits
			}
			half := len(edits) / 2
			first := needed(edits[:half], slices.Concat(edits[half:], others))
			return append(slices.Clone(first), needed(edits[half:], slices.Concat(first, others))...)
		}
		found = needed(enough, nil)
	} else {
		found = slices.DeleteFunc(found, func(e *rowEdit) bool { return same(newParts, []*rowEdit{e}) })
	}
	for _, e := range append(found, &rowEdit{changes: x.order}) {
		for _, c := range e.changes {
			if !slices.Contains(out, c) {
				out = append(out, c)
			}
		}
	}
	return out, complete
}

// undone returns the new query with the old version of each edited part.
func (x *rowExplainer) undone(newQuery *sqlengine.Expr, edits []*rowEdit) *sqlengine.Expr {
	query := newQuery.Copy()
	nodes := queryNodes(query)
	for _, e := range edits {
		node := nodes[e.node]
		switch {
		case e.item != "":
			for _, s := range node.Selects() {
				if old, ok := e.old.(*sqlengine.Expr); ok && s.AliasOrName() == e.item {
					s.Replace(old.Copy())
				}
			}
		case e.key != addedBranch && e.key != removedBranch:
			node.Set(e.key, copyArg(e.old))
		}
	}
	// The branches go last, as they move and copy the nodes that the other edits are about.
	const mark = "bruin_node"
	for _, e := range edits {
		if e.key == addedBranch || e.key == removedBranch {
			nodes[e.node].Meta()[mark] = e.node
		}
		if e.next != nil {
			nodes[x.nodes[e.next]].Meta()[mark] = x.nodes[e.next]
		}
	}
	inOrder := slices.Clone(edits) // removed ones first, so that a UNION never runs out of branches
	slices.SortStableFunc(inOrder, func(a, b *rowEdit) int { return strings.Compare(b.key, a.key) })
	for _, e := range inOrder {
		if e.key != addedBranch && e.key != removedBranch {
			continue
		}
		marked := func(position int) *sqlengine.Expr {
			all := queryNodes(query)
			return all[slices.IndexFunc(all, func(n *sqlengine.Expr) bool { return n.Meta()[mark] == position })]
		}
		node := marked(e.node)
		switch e.key {
		case addedBranch:
			for node.Parent().IsA(sqlengine.KSubquery, sqlengine.KParen) {
				node = node.Parent()
			}
			op := node.Parent()
			if !op.IsA(sqlengine.KSetOperation) {
				panic("a UNION branch without its UNION")
			}
			rest := op.This()
			if rest == node {
				rest = op.Expression()
			}
			query = replaceQuery(query, op, rest.Copy())
		case removedBranch:
			old, _ := e.old.(*sqlengine.Expr)
			op := old.Parent()
			for op.IsA(sqlengine.KSubquery, sqlengine.KParen) {
				op = op.Parent()
			}
			if !op.IsA(sqlengine.KSetOperation) { // it was the whole query, and none of the branches are from it
				op = sqlengine.New(sqlengine.KUnion, "distinct", false)
			}
			union := op.Copy()
			union.Set("with_", nil)
			var first *sqlengine.Expr
			second := old
			if e.next != nil {
				// Put it back before the branch that followed it, as the first one names the columns.
				node = marked(x.nodes[e.next])
				for node.Parent().IsA(sqlengine.KSubquery, sqlengine.KParen) && node.Parent() != query {
					node = node.Parent()
				}
				if up := node.Parent(); up.IsA(sqlengine.KSetOperation) && up.Expression() == node {
					node = up.This()
					first = node
				} else {
					first, second = old, node
				}
			} else {
				for node.Parent().IsA(sqlengine.KSetOperation) { // after the ones put back before
					node = node.Parent()
				}
				first = node
			}
			first, second = first.Copy(), second.Copy()
			first.Set("with_", nil) // replaceQuery moves it to the UNION
			second.Set("with_", nil)
			for _, key := range []string{"order", "limit", "offset"} {
				union.Set(key, nil)
				if node.IsA(sqlengine.KSetOperation) { // it applies to all branches
					union.Set(key, copyArg(first.Arg(key)))
					first.Set(key, nil)
				}
			}
			union.Set("this", first)
			union.Set("expression", second)
			query = replaceQuery(query, node, union)
		}
	}
	for _, n := range queryNodes(query) {
		delete(n.Meta(), mark)
	}
	// What is left of the new query may not read its new CTEs, whose names can stand for something else.
	if with := query.ArgE("with_"); with != nil && len(edits) > 0 {
		for _, cte := range slices.Backward(slices.Clone(with.Expressions())) {
			name := strings.ToLower(cte.Alias())
			if x.newCTEs[name] == nil || slices.ContainsFunc(query.FindAllList(sqlengine.KTable), func(t *sqlengine.Expr) bool {
				return !t.ArgB("db") && strings.EqualFold(t.Name(), name)
			}) {
				continue
			}
			with.Set("expressions", copies(slices.DeleteFunc(with.Expressions(), func(c *sqlengine.Expr) bool { return strings.EqualFold(c.Alias(), name) })))
		}
		if len(with.Expressions()) == 0 {
			query.Set("with_", nil)
		}
	}
	// An undone part may read a CTE that is gone. One that nothing reads makes no difference.
	if len(x.oldCTEs) > 0 && len(edits) > 0 {
		with := query.ArgE("with_")
		if with == nil {
			with = sqlengine.New(sqlengine.KWith)
		}
		ctes := slices.Clone(with.Expressions())
		for _, old := range x.oldCTEs { // from the last to the first
			i := slices.IndexFunc(ctes, func(c *sqlengine.Expr) bool { return strings.EqualFold(c.Alias(), old.before) })
			if i < 0 {
				i = len(ctes)
				if old.before == "" && len(ctes) > 0 && slices.ContainsFunc(x.oldCTEs, func(o oldCTE) bool {
					return o.before == "" && strings.EqualFold(o.cte.Alias(), ctes[len(ctes)-1].Alias())
				}) {
					i-- // before the old ones that came after it
					for i > 0 && slices.ContainsFunc(x.oldCTEs, func(o oldCTE) bool { return o.before == "" && strings.EqualFold(o.cte.Alias(), ctes[i-1].Alias()) }) {
						i--
					}
				}
			} else {
				for i > 0 && slices.ContainsFunc(x.oldCTEs, func(o oldCTE) bool {
					return o.before == old.before && strings.EqualFold(o.cte.Alias(), ctes[i-1].Alias())
				}) {
					i--
				}
			}
			ctes = slices.Insert(ctes, i, old.cte.Copy())
		}
		with = with.Copy()
		with.Set("expressions", copies(ctes))
		query.Set("with_", with)
	}
	return query
}

// replaceQuery puts another query where part was, keeping the CTEs of part, and returns the whole query.
func replaceQuery(query, part, other *sqlengine.Expr) *sqlengine.Expr {
	if with := part.ArgE("with_"); with != nil {
		other.Set("with_", with.Copy())
	}
	if part == query {
		return other
	}
	part.Replace(other)
	return query
}

func copyArg(v any) any {
	switch x := v.(type) {
	case *sqlengine.Expr:
		if x == nil {
			return nil
		}
		return x.Copy()
	case []*sqlengine.Expr:
		return copies(x)
	default:
		return v
	}
}

// rowPart returns the part of a query that decides the rows, whatever the columns hold, as text that is
// equal only for parts that mean the same. It is empty if there is no telling.
func rowPart(query *sqlengine.Expr, d *sqlengine.Dialect, known *comparedColumns, renameAliases bool) (text string) {
	defer func() {
		if r := recover(); r != nil {
			text = ""
		}
	}()
	tree, _, err := canonicalQuery(query, d, known, renameAliases)
	if err != nil {
		return ""
	}
	if unsplittable(tree, d) != "" {
		return treeText(tree) // then everything has to be the same
	}
	markSelects(tree, d)
	tree = columnPart(tree, nil, d)
	mergeSubqueries(tree, d)
	return treeText(tree)
}

// at makes add report differences in one clause of a query.
func (x *rowExplainer) at(before, after *sqlengine.Expr, key string) {
	x.edit = &rowEdit{node: x.nodes[after], key: key, old: before.Arg(key)}
	x.edits = append(x.edits, x.edit)
}

// namedQueries returns the query of each CTE by name, and the outermost query under the empty name. A CTE
// that repeats a name goes by that name, repeatMark and a number.
func namedQueries(query *sqlengine.Expr) (byName map[string]*sqlengine.Expr, order []string) {
	byName = map[string]*sqlengine.Expr{}
	seen := map[string]int{}
	for _, cte := range query.FindAllList(sqlengine.KCTE) {
		name := strings.ToLower(cte.Alias())
		if n := seen[name]; n > 0 {
			name += repeatMark + strconv.Itoa(n)
		}
		seen[strings.ToLower(cte.Alias())]++
		byName[name] = cte.This()
		order = append(order, name)
	}
	byName[""] = query
	return byName, append(order, "")
}

func (x *rowExplainer) addf(kind, in, format string, args ...any) {
	x.edit.changes = append(x.edit.changes, RowChange{Kind: kind, In: in, Detail: fmt.Sprintf(format, args...)})
}

// text returns e as short SQL on one line.
func (x *rowExplainer) text(e *sqlengine.Expr) string {
	return shorten(x.sql(e), 0)
}

// texts returns two expressions as short SQL that shows where they start to differ.
func (x *rowExplainer) texts(a, b *sqlengine.Expr) (string, string) {
	const context = 60
	s, t := []rune(x.sql(a)), []rune(x.sql(b))
	same := 0
	for same < len(s) && same < len(t) && s[same] == t[same] {
		same++
	}
	start := same
	for start > max(0, same-context) && s[start-1] != ' ' {
		start--
	}
	return shorten(string(s), start), shorten(string(t), start)
}

func (x *rowExplainer) sql(e *sqlengine.Expr) string {
	if e.Find(sqlengine.KAnonymous) != nil {
		e = e.Copy()
		for _, call := range e.FindAllList(sqlengine.KAnonymous) {
			if !isCallTo(call, variable) {
				continue
			}
			name := (&rowExplainer{d: x.d}).sql(call.Expressions()[0])
			if call.Expressions()[1].Name() == valueAfter {
				name += " (changed)"
			}
			if shown := sqlengine.New(sqlengine.KVar, "this", name); call == e {
				e = shown
			} else {
				call.Replace(shown)
			}
		}
	}
	sql, err := x.d.Generate(e, &sqlengine.GenerateOptions{NoComments: true})
	if err != nil {
		return "an expression"
	}
	return strings.Join(strings.Fields(sql), " ")
}

// shorten cuts long SQL to a part that begins at start, if the beginning does not reach far enough.
func shorten(sql string, start int) string {
	const maxLength = 100
	runes := []rune(sql)
	if len(runes) <= maxLength {
		return sql
	}
	out := ""
	if start > maxLength/2 {
		runes, out = runes[start:], "..."
	}
	if len(runes) > maxLength {
		return out + string(runes[:maxLength]) + "..."
	}
	return out + string(runes)
}

// queries compares two queries that have the same role, branch by branch if they are UNIONs.
func (x *rowExplainer) queries(in string, before, after *sqlengine.Expr) {
	before, after = before.UnnestSubqueryOrParen(), after.UnnestSubqueryOrParen()
	olds, _ := setOperands(before)
	news, _ := setOperands(after)
	for o, n := before, after; o.IsA(sqlengine.KSetOperation) && n.IsA(sqlengine.KSetOperation); {
		if o.Kind() == n.Kind() && o.ArgB("distinct") != n.ArgB("distinct") {
			x.at(o, n, "distinct")
			if n.ArgB("distinct") {
				x.addf("union", in, "UNION ALL became UNION DISTINCT, which drops repeated rows")
			} else {
				x.addf("union", in, "UNION DISTINCT became UNION ALL, which keeps repeated rows")
			}
		}
		if next := o.This().UnnestSubqueryOrParen(); next.IsA(sqlengine.KSetOperation) || len(olds) == len(news) {
			o = next
		} // or else the new query has more branches, which are compared with the first UNION of the old one
		n = n.This().UnnestSubqueryOrParen()
	}
	if before.IsA(sqlengine.KSetOperation) && after.IsA(sqlengine.KSetOperation) {
		x.limits(in, before, after)
	}
	all, same := slices.Clone(olds), map[*sqlengine.Expr]*sqlengine.Expr{}
	left := slices.Clone(news)
	for _, o := range olds {
		if i := slices.IndexFunc(left, func(n *sqlengine.Expr) bool { return treeText(o) == treeText(n) }); i >= 0 {
			same[o] = left[i]
			left = slices.Delete(left, i, i+1)
		}
	}
	olds, news = withoutMatches(olds, news, treeText)
	if len(olds) != len(news) {
		// Pair the branches that read the same table; the others were added or removed.
		var pairs [][2]*sqlengine.Expr
		olds = slices.DeleteFunc(olds, func(o *sqlengine.Expr) bool {
			i := slices.IndexFunc(news, func(n *sqlengine.Expr) bool {
				return x.sourceName(o.ArgE("from_").This()) == x.sourceName(n.ArgE("from_").This())
			})
			if i < 0 {
				return false
			}
			pairs = append(pairs, [2]*sqlengine.Expr{o, news[i]})
			news = slices.Delete(news, i, i+1)
			return true
		})
		for _, p := range pairs {
			same[p[0]] = p[1]
			x.selects(in, p[0], p[1])
		}
		if len(olds) != len(news) {
			for _, n := range news {
				x.edit = &rowEdit{node: x.nodes[n], key: addedBranch}
				x.edits = append(x.edits, x.edit)
				union := "UNION"
				if n.FindAncestor(sqlengine.KSetOperation).ArgB("distinct") {
					union = "UNION DISTINCT"
				}
				x.addf("union", in, "new %s branch that reads %s", union, x.describe(n.ArgE("from_").This()))
			}
			for _, o := range olds {
				x.edit = &rowEdit{node: x.nodes[after], key: removedBranch, old: o}
				for _, later := range all[slices.Index(all, o)+1:] {
					if x.edit.next == nil {
						x.edit.next = same[later]
					}
				}
				x.edits = append(x.edits, x.edit)
				x.addf("union", in, "removed UNION branch that read %s", x.describe(o.ArgE("from_").This()))
			}
			return
		}
	}
	for i := range olds {
		x.selects(in, olds[i], news[i])
	}
}

// withoutMatches drops the items that both lists have, compared by their text.
func withoutMatches(olds, news []*sqlengine.Expr, text func(*sqlengine.Expr) string) (onlyOld, onlyNew []*sqlengine.Expr) {
	onlyNew = slices.Clone(news)
	for _, o := range olds {
		if i := slices.IndexFunc(onlyNew, func(n *sqlengine.Expr) bool { return text(o) == text(n) }); i >= 0 {
			onlyNew = slices.Delete(onlyNew, i, i+1)
			continue
		}
		onlyOld = append(onlyOld, o)
	}
	return onlyOld, onlyNew
}

func (x *rowExplainer) selects(in string, before, after *sqlengine.Expr) {
	if !before.IsA(sqlengine.KSelect) || !after.IsA(sqlengine.KSelect) {
		return
	}
	x.renameSource(before, after)
	x.at(before, after, "from_")
	x.source(in, before.ArgE("from_").This(), after.ArgE("from_").This())
	x.at(before, after, "joins")
	x.joins(in, before.ArgL("joins"), after.ArgL("joins"))
	for _, clause := range []struct{ key, name string }{{"where", "WHERE"}, {"having", "HAVING"}, {"qualify", "QUALIFY"}} {
		x.at(before, after, clause.key)
		x.filters(in, clause.name, before.ArgE(clause.key).This(), after.ArgE(clause.key).This())
	}

	x.at(before, after, "group")
	removed, added := withoutMatches(groupKeys(before), groupKeys(after), treeText)
	for _, k := range added {
		x.addf("group key", in, "groups by %s", x.text(k))
	}
	for _, k := range removed {
		x.addf("group key", in, "no longer groups by %s", x.text(k))
	}
	if len(removed)+len(added) == 0 {
		// A name can be a column of a table or an alias, and a table may have a column with that name.
		removed, added = withoutMatches(before.ArgE("group").Expressions(), after.ArgE("group").Expressions(), treeText)
		for i := range min(len(removed), len(added)) {
			is, was := x.texts(added[i], removed[i])
			x.addf("group key", in, "groups by %s, which was %s", is, was)
		}
	}
	if before.ArgE("group").ArgB("all") != after.ArgE("group").ArgB("all") {
		x.addf("group key", in, "GROUP BY ALL was added or removed")
	}
	x.at(before, after, "distinct")
	if before.ArgB("distinct") != after.ArgB("distinct") {
		x.addf("distinct", in, "DISTINCT was added or removed")
	}
	x.limits(in, before, after)
	x.at(before, after, "windows")
	if removed, added = withoutMatches(before.ArgL("windows"), after.ArgL("windows"), treeText); len(removed)+len(added) > 0 {
		x.addf("window", in, "a named window changed")
	}
	names := func(sel *sqlengine.Expr) (out []string) {
		for _, s := range sel.Selects() {
			name := s.AliasOrName()
			if s.IsStar() || name == "" {
				name = x.text(s)
			}
			out = append(out, name)
		}
		return out
	}
	if olds, news := names(before), names(after); !slices.Equal(olds, news) {
		missing := func(a, b []string) string {
			return strings.Join(slices.DeleteFunc(slices.Clone(a), func(n string) bool { return slices.Contains(b, n) }), ", ")
		}
		detail := "the rows depend on which columns are selected"
		if list := missing(news, olds); list != "" {
			detail += "; new: " + list
		}
		if list := missing(olds, news); list != "" {
			detail += "; removed: " + list
		}
		x.lists = append(x.lists, &rowEdit{node: x.nodes[after], key: "expressions", old: before.Arg("expressions"), changes: []RowChange{{Kind: "columns", In: in, Detail: detail}}})
	}
	for _, s := range after.Selects() {
		name := s.AliasOrName()
		i := slices.IndexFunc(before.Selects(), func(o *sqlengine.Expr) bool { return o.AliasOrName() == name })
		if i < 0 || name == "" || s.IsStar() || treeText(before.Selects()[i]) == treeText(s) {
			continue
		}
		x.values = append(x.values, &rowEdit{
			node: x.nodes[after], key: "expressions", item: name, old: before.Selects()[i],
			changes: []RowChange{{Kind: "value", In: in, Detail: "the rows depend on " + name + ", which is computed differently"}},
		})
	}
}

func (x *rowExplainer) limits(in string, before, after *sqlengine.Expr) {
	for _, key := range []string{"limit", "offset"} {
		x.at(before, after, key)
		if treeText(before.ArgE(key)) != treeText(after.ArgE(key)) {
			x.addf("limit", in, "%s changed", strings.ToUpper(key))
		}
	}
	x.at(before, after, "order")
	if before.ArgB("limit") && after.ArgB("limit") && treeText(before.ArgE("order")) != treeText(after.ArgE("order")) {
		x.addf("limit", in, "ORDER BY changed, which decides the rows that LIMIT keeps")
	}
}

// renameSource gives the first table of a SELECT the alias it had, unless that name is taken.
func (x *rowExplainer) renameSource(before, after *sqlengine.Expr) {
	o, n := before.ArgE("from_").This(), after.ArgE("from_").This()
	if !o.IsA(sqlengine.KTable) || !n.IsA(sqlengine.KTable) || !n.This().IsA(sqlengine.KIdentifier) || x.sourceName(o) != x.sourceName(n) {
		return
	}
	was, is := o.AliasOrName(), n.AliasOrName()
	if was == is || was == "" || len(n.AliasColumnNames()) > 0 {
		return
	}
	for _, id := range after.FindAllList(sqlengine.KIdentifier) {
		if strings.EqualFold(id.Name(), was) && id.Parent() != n {
			return
		}
	}
	for _, c := range after.FindAllList(sqlengine.KColumn) {
		if parts := c.Parts(); len(parts) > 1 && strings.EqualFold(parts[0].Name(), is) {
			parts[0].Replace(sqlengine.ToIdentifier(was, nil))
		} else if len(parts) == 1 && !c.IsStar() && strings.EqualFold(c.Name(), is) {
			c.Set("this", sqlengine.ToIdentifier(was, nil)) // the whole row
		}
	}
	n.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(was, nil)))
}

// sourceName names what a FROM or JOIN reads: a table, a subquery or a function call.
func (x *rowExplainer) sourceName(e *sqlengine.Expr) string {
	switch {
	case e == nil:
		return "no table"
	case e.IsA(sqlengine.KTable) && e.This().IsA(sqlengine.KIdentifier):
		parts := []string{e.Text("catalog"), e.Text("db"), e.Name()}
		name := strings.Join(slices.DeleteFunc(parts, func(p string) bool { return p == "" }), ".")
		if x.newCTEs[strings.ToLower(name)] != nil {
			return "the new CTE " + name
		}
		return name
	case e.IsA(sqlengine.KSubquery):
		return strings.TrimSpace("a subquery " + e.Alias())
	default:
		e = e.Copy()
		e.Set("alias", nil)
		return x.text(e)
	}
}

// describe is sourceName with the tables behind a CTE that only one version has.
func (x *rowExplainer) describe(e *sqlengine.Expr) string {
	const maxTables = 3
	name, verb := x.sourceName(e), "reads"
	cte := func(t *sqlengine.Expr) (string, *sqlengine.Expr) {
		if t.ArgB("db") || !t.This().IsA(sqlengine.KIdentifier) {
			return "", nil
		}
		key := strings.ToLower(t.Name())
		if x.newCTEs[key] == nil && x.gone[key] != nil {
			verb = "read"
			return key, x.gone[key]
		}
		return key, x.newCTEs[key]
	}
	_, query := cte(e)
	if !e.IsA(sqlengine.KTable) || query == nil {
		return name
	}
	var tables []string
	seen := map[string]bool{}
	var visit func(query *sqlengine.Expr)
	visit = func(query *sqlengine.Expr) {
		for _, t := range query.FindAllList(sqlengine.KTable) {
			if key, inner := cte(t); inner != nil {
				if !seen[key] {
					seen[key] = true
					visit(inner)
				}
			} else if table := x.sourceName(t); !slices.Contains(tables, table) {
				tables = append(tables, table)
			}
		}
	}
	visit(query)
	if n := len(tables) - maxTables; n > 0 {
		tables = append(tables[:maxTables], fmt.Sprintf("%d more", n))
	}
	if len(tables) == 0 {
		return name + ", which " + verb + " no table"
	}
	list := tables[0]
	if last := len(tables) - 1; last > 0 {
		list = strings.Join(tables[:last], ", ") + " and " + tables[last]
	}
	return name + ", which " + verb + " " + list
}

func (x *rowExplainer) source(in string, before, after *sqlengine.Expr) {
	if before.IsA(sqlengine.KSubquery) && after.IsA(sqlengine.KSubquery) {
		if name := after.Alias(); name != "" {
			in = name
		}
		outer := x.edit
		x.queries(in, before.UnnestSubqueryOrParen(), after.UnnestSubqueryOrParen())
		x.edit = outer
		return
	}
	o, n := x.sourceName(before), x.sourceName(after)
	if o == n {
		if a, b := withoutAlias(before), withoutAlias(after); treeText(a) != treeText(b) {
			x.addf("source", in, "reads %s in another way, such as with other arguments, UNPIVOT columns or a time", n)
		}
		return
	}
	if x.inside(before, after) {
		return
	}
	x.addf("source", in, "reads %s instead of %s", x.describe(after), x.describe(before))
}

func withoutAlias(e *sqlengine.Expr) *sqlengine.Expr {
	if e = e.Copy(); e != nil {
		e.Set("alias", nil)
		e.Set("joins", nil)
	}
	return e
}

// inside describes what a CTE does that only one version has, compared with what the other version reads
// in its place. The difference is still undone as a whole.
func (x *rowExplainer) inside(before, after *sqlengine.Expr) bool {
	query := func(e *sqlengine.Expr, ctes map[string]*sqlengine.Expr) (*sqlengine.Expr, string) {
		if e.IsA(sqlengine.KTable) && e.This().IsA(sqlengine.KIdentifier) && !e.ArgB("db") && len(e.ArgL("pivots")) == 0 {
			name := strings.ToLower(e.Name())
			return ctes[name], name
		}
		return nil, ""
	}
	wrap := func(e *sqlengine.Expr) *sqlengine.Expr {
		if e.IsA(sqlengine.KSubquery) && len(e.ArgL("pivots")) == 0 && len(e.AliasColumnNames()) == 0 {
			return e.UnnestSubqueryOrParen()
		}
		sel, err := x.d.ParseOne("SELECT * FROM t", nil)
		if err != nil {
			return nil
		}
		sel.ArgE("from_").Set("this", withoutAlias(e))
		return sel
	}
	a, oldName := query(before, x.gone)
	b, newName := query(after, x.newCTEs)
	var in string
	switch {
	case a == nil && b == nil, before == nil, after == nil:
		return false
	case b != nil:
		in = newName
		delete(x.newCTEs, newName) // so that a CTE that reads itself ends here
		defer func() { x.newCTEs[newName] = b }()
	default:
		in = oldName
	}
	if a != nil {
		delete(x.gone, oldName)
		defer func() { x.gone[oldName] = a }()
	} else {
		a = wrap(before)
	}
	if b == nil {
		b = wrap(after)
	}
	if a == nil || b == nil {
		return false
	}
	outer, edits, values, lists := x.edit, len(x.edits), len(x.values), len(x.lists)
	x.queries(in, a, b)
	var changes []RowChange
	for _, e := range x.edits[edits:] {
		changes = append(changes, e.changes...)
	}
	x.edit, x.edits, x.values, x.lists = outer, x.edits[:edits], x.values[:values], x.lists[:lists]
	if len(changes) == 0 {
		return false
	}
	outer.changes = append(outer.changes, changes...)
	for _, name := range x.computed(before, after, a, b) {
		x.addf("value", in, "the rows depend on %s, which is computed differently", name)
	}
	return true
}

// computed returns the columns that the rows depend on and that query b computes in another way than query
// a, where before and after read these two.
func (x *rowExplainer) computed(before, after, a, b *sqlengine.Expr) (out []string) {
	// items returns what each column is computed from, one text per branch, leaving out the ones that the
	// first table passes on under their own name.
	items := func(query *sqlengine.Expr) (byName map[string]string) {
		byName = map[string]string{}
		operands, _ := setOperands(query)
		for i, o := range operands {
			for j, s := range o.Selects() {
				name := s.AliasOrName()
				if first := operands[0].Selects(); i > 0 && j < len(first) {
					name = first[j].AliasOrName()
				}
				value := s
				if s.IsA(sqlengine.KAlias) {
					value = s.This()
				}
				from := value.Text("table")
				if !s.IsStar() && (!value.IsA(sqlengine.KColumn) || !strings.EqualFold(value.Name(), name) ||
					(from != "" && !strings.EqualFold(from, o.ArgE("from_").This().AliasOrName()))) {
					byName[name] += strconv.Itoa(i) + treeText(value)
				}
			}
		}
		return byName
	}
	was, is := items(a), items(b)
	for _, side := range []struct {
		items map[string]string
		read  *sqlengine.Expr
		isNew bool
	}{{is, after, true}, {was, before, false}} {
		deciding, known := x.deciding(side.isNew)[strings.ToLower(side.read.AliasOrName())]
		for name := range side.items {
			if was[name] != is[name] && (!known || deciding[name]) && !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	slices.Sort(out)
	return out
}

// decidingColumns returns the columns that each subquery or CTE of a query hands on to decide the rows, by
// alias. It is empty if there is no telling.
func decidingColumns(query *sqlengine.Expr, d *sqlengine.Dialect, known *comparedColumns) (out map[string]map[string]bool) {
	out = map[string]map[string]bool{}
	defer func() {
		if r := recover(); r != nil {
			out = nil
		}
	}()
	tree, _, err := canonicalQuery(query, d, known, false)
	if err != nil || unsplittable(tree, d) != "" {
		return nil
	}
	markSelects(tree, d)
	for _, sub := range columnPart(tree, nil, d).FindAllList(sqlengine.KSubquery) {
		alias := strings.ToLower(sub.Alias())
		if out[alias] == nil {
			out[alias] = map[string]bool{}
		}
		operands, _ := setOperands(sub)
		for _, s := range operands[0].Selects() {
			out[alias][s.AliasOrName()] = true
		}
	}
	return out
}

// alignBranches puts the branches of a UNION in the same order in both queries. A UNION returns the same
// rows in any order, but takes the names of its columns from the first branch.
func (x *rowExplainer) alignBranches(in string, before, after *sqlengine.Expr) {
	branches := func(query *sqlengine.Expr) (list, slots []*sqlengine.Expr) {
		query = query.UnnestSubqueryOrParen()
		distinct := query.ArgB("distinct")
		for e := query; ; {
			if !e.IsA(sqlengine.KUnion) {
				return append(list, e), append(slots, e)
			}
			right := e.Expression()
			if e.ArgB("distinct") != distinct || e.ArgB("by_name") || e.SideText() != "" || e.ArgB("limit") || e.ArgB("offset") ||
				!right.IsA(sqlengine.KSelect) || right.ArgB("with_") || (e != query && e.ArgB("with_")) {
				return nil, nil
			}
			list, slots = append(list, right), append(slots, right)
			e = e.This()
		}
	}
	olds, _ := branches(before)
	news, slots := branches(after)
	if len(olds) < 2 || len(news) < 2 || !olds[len(olds)-1].IsA(sqlengine.KSelect) || !news[len(news)-1].IsA(sqlengine.KSelect) || news[len(news)-1].ArgB("with_") {
		return
	}
	slices.Reverse(olds)
	slices.Reverse(news)
	slices.Reverse(slots)
	// Take the new branches in the order of the old ones they match, exactly or by what they read.
	matched := make([]int, len(olds))
	used := map[int]bool{}
	for i := range matched {
		matched[i] = -1
	}
	for _, key := range []func(*sqlengine.Expr) string{treeText, func(e *sqlengine.Expr) string { return x.sourceName(e.ArgE("from_").This()) }} {
		for i, o := range olds {
			for j, n := range news {
				if matched[i] < 0 && !used[j] && key(o) == key(n) {
					matched[i], used[j] = j, true
				}
			}
		}
	}
	var order []int
	for _, j := range matched {
		if j < 0 && len(olds) == len(news) { // one branch became another
			j = slices.IndexFunc(news, func(n *sqlengine.Expr) bool { return !used[slices.Index(news, n)] })
			used[j] = true
		}
		if j >= 0 {
			order = append(order, j)
		}
	}
	for j := range news {
		if !used[j] {
			order = append(order, j)
		}
	}
	if slices.IsSorted(order) {
		return
	}
	names := func(sel *sqlengine.Expr) (out []string, known bool) {
		known = true
		for _, s := range sel.Selects() {
			known = known && !s.IsStar() && s.AliasOrName() != ""
			out = append(out, s.AliasOrName())
		}
		return out, known
	}
	was, wasKnown := names(news[0])
	is, isKnown := names(news[order[0]])
	if order[0] != 0 && (!wasKnown || !isKnown) {
		x.order = append(x.order, RowChange{Kind: "union", In: in, Detail: "the UNION branches are in another order, and the first one names the columns"})
	} else if order[0] != 0 && !slices.Equal(was, is) {
		return
	}
	moved := copies(news)
	for i, j := range order {
		slots[i].Replace(moved[j])
	}
}

func joinType(join *sqlengine.Expr) string {
	words := slices.DeleteFunc([]string{join.MethodText(), join.SideText(), join.KindText(), "JOIN"}, func(w string) bool {
		return w == "" || w == "INNER" || w == "OUTER"
	})
	return strings.Join(words, " ")
}

func (x *rowExplainer) joins(in string, before, after []*sqlengine.Expr) {
	condition := func(join *sqlengine.Expr) string {
		using := join.ArgL("using")
		texts := append(make([]string, 0, len(using)+1), treeText(join.ArgE("on")))
		for _, name := range using {
			texts = append(texts, treeText(name))
		}
		return strings.Join(texts, " ")
	}
	pair := func(o, n *sqlengine.Expr) {
		x.source(in, o.This(), n.This())
		if a, b := joinType(o), joinType(n); a != b {
			x.addf("join", in, "%s on %s was a %s", b, x.describe(n.This()), a)
		}
		if condition(o) != condition(n) {
			x.addf("join condition", in, "other condition to join %s", x.describe(n.This()))
		}
	}
	// A join is the same one if it reads the same table, or else if it has the same alias.
	olds, news := slices.Clone(before), slices.Clone(after)
	for _, name := range []func(*sqlengine.Expr) string{
		func(j *sqlengine.Expr) string { return x.sourceName(j.This()) + " " + condition(j) },
		func(j *sqlengine.Expr) string { return x.sourceName(j.This()) },
		func(j *sqlengine.Expr) string { return strings.ToLower(j.This().Alias()) },
	} {
		olds = slices.DeleteFunc(olds, func(o *sqlengine.Expr) bool {
			i := slices.IndexFunc(news, func(n *sqlengine.Expr) bool { return name(o) != "" && name(o) == name(n) })
			if i < 0 {
				return false
			}
			pair(o, news[i])
			news = slices.Delete(news, i, i+1)
			return true
		})
	}
	for _, n := range news {
		x.addf("join", in, "new %s on %s", joinType(n), x.describe(n.This()))
	}
	for _, o := range olds {
		x.addf("join", in, "removed %s on %s", joinType(o), x.describe(o.This()))
	}
}

func (x *rowExplainer) filters(in, clause string, before, after *sqlengine.Expr) {
	conditions := func(e *sqlengine.Expr) []*sqlengine.Expr {
		if e == nil {
			return nil
		}
		return flatten(e, sqlengine.KAnd)
	}
	removed, added := withoutMatches(conditions(before), conditions(after), treeText)
	if len(removed) == 1 && len(added) == 1 {
		is, was := x.texts(added[0], removed[0])
		x.addf("filter", in, "%s %s was %s", clause, is, was)
		return
	}
	for _, c := range added {
		x.addf("filter", in, "new %s %s", clause, x.text(c))
	}
	for _, c := range removed {
		x.addf("filter", in, "removed %s %s", clause, x.text(c))
	}
}

// groupKeys returns the expressions a SELECT groups by, looking up the ones given by number or by alias.
func groupKeys(sel *sqlengine.Expr) []*sqlengine.Expr {
	items := sel.Selects()
	keys := slices.Clone(sel.ArgE("group").Expressions())
	for i, key := range keys {
		var item *sqlengine.Expr
		if n, err := strconv.Atoi(key.Name()); key.IsA(sqlengine.KLiteral) && err == nil && n >= 1 && n <= len(items) {
			item = items[n-1]
		} else if key.IsA(sqlengine.KColumn) && key.Text("table") == "" {
			if j := slices.IndexFunc(items, func(s *sqlengine.Expr) bool {
				return s.IsA(sqlengine.KAlias) && strings.EqualFold(s.Alias(), key.Name())
			}); j >= 0 {
				item = items[j]
			}
		}
		if item.IsA(sqlengine.KAlias) {
			item = item.This()
		}
		if item != nil {
			keys[i] = item
		}
	}
	return keys
}
