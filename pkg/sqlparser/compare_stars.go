package sqlparser

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// firstDuplicateDialects are the dialects where a name that two columns of a subquery share means the first
// of them. The others reject it, so in SELECT *, b AS a FROM t they show that t has no column a.
var firstDuplicateDialects = []string{dialectDuckDB, "clickhouse", "sqlite"}

// starExpander lists the columns behind each *. The engine can do that too, but it can't tell a column that
// exists from one that comparedTables only guessed, and stops where a guess repeats another column's name.
type starExpander struct {
	d       *sqlengine.Dialect
	known   *comparedColumns
	done    map[*sqlengine.Expr]bool
	traits  map[*sqlengine.Expr]starTraits // of the output columns that came out of a *
	aliases int
	nodes   int // how much was copied
	// described counts the structs of the current SELECT by name.
	described map[string]int
	byName    map[*sqlengine.Expr]bool // the set operations that matchNames has aligned
	added     int                      // the last number given to starTraits.added
	err       error
}

type starTraits struct {
	// loose means the query does not show that the column exists, nor its position.
	loose bool
	// guessed means that schema does not list the column either.
	guessed bool
	// partial means the column stands for the fields of a struct nobody named, which can include a guessed one.
	partial bool
	// added is set if the left side of a UNION BY NAME may lack the column. The right side's order then decides
	// where it goes, which is that of these numbers. Columns that can come in any order have the same one.
	added int
}

type starColumn struct {
	starTraits
	name  string
	value *sqlengine.Expr
	from  string
}

func expandStars(tree *sqlengine.Expr, d *sqlengine.Dialect, known *comparedColumns) (map[*sqlengine.Expr]starTraits, error) {
	x := &starExpander{d: d, known: known, done: map[*sqlengine.Expr]bool{}, traits: map[*sqlengine.Expr]starTraits{}, byName: map[*sqlengine.Expr]bool{}}
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		x.queryAround(sel)
	}
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		if sel.ArgB("kind") { // SELECT AS STRUCT returns the columns as one, in this order
			order := sqlengine.LiteralString(strings.Join(columnOrder(sel, x.traits), orderBreak))
			sel.Set("operation_modifiers", append(slices.Clone(sel.ArgL("operation_modifiers")), order))
		}
	}
	return x.traits, x.err
}

// query expands every * in query, starting from the innermost, as the outer ones copy them.
func (x *starExpander) query(query *sqlengine.Expr) {
	query = query.UnnestSubqueryOrParen()
	if x.done[query] {
		return
	}
	x.done[query] = true
	if query.IsA(sqlengine.KSetOperation) {
		x.query(query.This())
		x.query(query.Expression())
		if query.ArgB("by_name") {
			x.alignOperands(query.This())
			x.alignOperands(query.Expression())
			x.matchNames(query)
		}
		if !isSetOperand(query) {
			x.alignOperands(query)
		}
	}
	if !query.IsA(sqlengine.KSelect) {
		return
	}
	for _, item := range query.Selects() {
		for _, sel := range item.FindAllList(sqlengine.KSelect) {
			x.queryAround(sel)
		}
	}
	hasPartial := false
	for _, src := range selectSources(query) {
		if src.derived {
			x.query(src.node)
			hasPartial = hasPartial || slices.ContainsFunc(src.node.UnnestSubqueryOrParen().Selects(), func(s *sqlengine.Expr) bool { return x.traits[s].partial })
		}
	}
	if !slices.ContainsFunc(query.Selects(), (*sqlengine.Expr).IsStar) {
		return
	}
	var columns []starColumn
	ok := true
	x.described = map[string]int{}
	for _, item := range query.Selects() {
		behind, expanded := x.columns(item, query)
		ok = ok && expanded
		columns = append(columns, behind...)
	}
	if ok {
		columns, ok = x.withoutRepeats(columns)
		if !ok && query.Parent() == nil {
			x.err = errors.New("two output columns have the same name")
		}
	}
	if !ok {
		if hasPartial {
			x.err = errors.New("the query selects all fields of a struct")
		}
		return // the engine may still expand it
	}
	selects := make([]*sqlengine.Expr, 0, len(columns))
	for _, c := range columns {
		item := sqlengine.AliasExpr(c.value, sqlengine.ToIdentifier(c.name, nil), nil, false)
		x.traits[item] = c.starTraits
		selects = append(selects, item)
	}
	query.Set("expressions", selects)
}

// queryAround expands sel along with the set operation it is part of.
func (x *starExpander) queryAround(sel *sqlengine.Expr) {
	for isSetOperand(sel) {
		for sel = sel.Parent(); !sel.IsA(sqlengine.KSetOperation); {
			sel = sel.Parent()
		}
	}
	x.query(sel)
}

// withoutRepeats settles the names that several columns share. As the query is valid, at most one of them
// exists, or a query around this one leaves the name out.
func (x *starExpander) withoutRepeats(columns []starColumn) ([]starColumn, bool) {
	byName := map[string][]int{}
	var partial []*sqlengine.Expr
	for i, c := range columns {
		byName[c.name] = append(byName[c.name], i)
		if c.partial {
			partial = append(partial, c.value)
		}
	}
	for i, c := range columns {
		if c.guessed && len(partial) > 0 {
			columns[i].value = newCall(oneOfNames, slices.Concat([]*sqlengine.Expr{sqlengine.LiteralString(c.name), sqlengine.LiteralString(""), c.value}, copies(partial))...)
		}
	}
	if len(byName) == len(columns) {
		return columns, true
	}
	if slices.Contains(firstDuplicateDialects, x.d.Name) {
		return nil, false
	}
	var out []starColumn
	for i, c := range columns {
		same := byName[c.name]
		written := slices.DeleteFunc(slices.Clone(same), func(j int) bool { return columns[j].loose })
		switch {
		case len(written) > 1:
			return nil, false
		case len(written) == 1 && i != written[0]:
			c.name = repeatedName(c.from, c.name)
			c.guessed = false
		case len(written) == 0 && len(same) > 1:
			if i != same[0] {
				continue
			}
			args := []*sqlengine.Expr{sqlengine.LiteralString(c.name), sqlengine.LiteralString("")}
			for _, j := range same {
				args = append(args, columns[j].value.Copy())
			}
			c.value = newCall(oneOfNames, args...)
		}
		if slices.ContainsFunc(out, func(o starColumn) bool { return o.name == c.name }) {
			return nil, false
		}
		out = append(out, c)
	}
	return out, true
}

// repeatedName names a column that a * may return next to another one with the same name.
func repeatedName(from, name string) string {
	return otherColumnsPrefix + from + " (" + name + ")"
}

// dropRepeated leaves out the repeated names of columns that are listed anyway.
func (c *QueryComparison) dropRepeated() {
	listed := slices.Concat(c.Changed, c.Added, c.Removed)
	drop := func(names []string) []string {
		return slices.DeleteFunc(names, func(name string) bool {
			return strings.HasPrefix(name, otherColumnsPrefix) && slices.ContainsFunc(listed, func(n string) bool { return strings.HasSuffix(name, " ("+n+")") })
		})
	}
	c.Changed, c.Added, c.Removed = drop(c.Changed), drop(c.Added), drop(c.Removed)
}

// columns returns the output columns that item, one entry of a SELECT list, stands for.
func (x *starExpander) columns(item, sel *sqlengine.Expr) ([]starColumn, bool) {
	if !item.IsStar() {
		value := item
		if item.IsA(sqlengine.KAlias) {
			value = item.This()
		}
		return []starColumn{{name: item.AliasOrName(), value: value}}, item.AliasOrName() != ""
	}

	var columns []starColumn
	value, star := structStar(item, sel, x.d)
	if value != nil {
		columns = x.structColumns(value, sel)
	} else {
		star = item
		if item.IsA(sqlengine.KColumn) {
			star = item.This()
		}
		sources, merged := x.starSources(item, sel)
		if sources == nil {
			return nil, false
		}
		for _, name := range merged {
			// Without a table it means what the author's own mention of the column would.
			columns = append(columns, starColumn{name: name, value: sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, nil), nil, nil, nil, nil, nil, false), starTraits: starTraits{loose: true}})
		}
		for i, src := range sources {
			behind, ok := x.sourceColumns(src, sel)
			if !ok {
				return nil, false
			}
			for _, c := range behind {
				if !item.IsA(sqlengine.KStar) || !mergedByUsing(sel, i, c.name) {
					columns = append(columns, c)
				}
			}
		}
	}
	return applyStarOptions(star, columns)
}

// structColumns returns the fields of a struct in sel: all of them if its type is known, or else the ones that a *
// mentions, and one for all others.
func (x *starExpander) structColumns(value, sel *sqlengine.Expr) (columns []starColumn) {
	from := x.describe(value)
	if t := x.typeOf(value, sel, 0); t != nil && len(t.names) > 0 {
		for _, name := range t.names {
			field := sqlengine.DotBuild([]*sqlengine.Expr{value.Copy(), sqlengine.ToIdentifier(name, nil)})
			columns = append(columns, starColumn{name: name, value: field, from: from})
		}
		return columns
	}
	for _, name := range x.known.named {
		field := sqlengine.DotBuild([]*sqlengine.Expr{value.Copy(), sqlengine.ToIdentifier(name, nil)})
		columns = append(columns, starColumn{name: name, value: field, from: from, starTraits: starTraits{loose: true, guessed: true}})
	}
	return append(columns, starColumn{name: otherColumnsPrefix + from, value: newCall(otherFields, value), from: from, starTraits: starTraits{loose: true, partial: true}})
}

// unnestColumns returns the columns of BigQuery's UNNEST(array) AS e WITH OFFSET AS i. The * lists either e or,
// for an array of structs, its fields.
func (x *starExpander) unnestColumns(unnest, sel *sqlengine.Expr) ([]starColumn, bool) {
	names := unnest.AliasColumnNames()
	if x.d.Name != dialectBigQuery || len(names) != 1 {
		return nil, false
	}
	column := func(name string) *sqlengine.Expr {
		return sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, nil), nil, nil, nil, nil, nil, false)
	}
	columns := x.structColumns(column(names[0]), sel)
	if offset := unnest.ArgE("offset"); offset != nil {
		columns = append(columns, starColumn{name: offset.Name(), value: column(offset.Name())})
	}
	return columns, true
}

// applyStarOptions applies EXCEPT, REPLACE and RENAME.
func applyStarOptions(star *sqlengine.Expr, columns []starColumn) ([]starColumn, bool) {
	if star.ArgB("ilike") {
		return nil, false
	}
	except := map[string]bool{}
	for _, e := range star.ArgL("except_") {
		except[e.AliasOrName()] = true
	}
	columns = slices.DeleteFunc(columns, func(c starColumn) bool { return except[c.name] })
	for _, e := range star.ArgL("replace") {
		// Several tables may seem to have the column, but the query is only valid if one does: the one that
		// surely has it, if any.
		target := -1
		for i, c := range columns {
			if c.name == e.AliasOrName() && (target < 0 || (columns[target].loose && !c.loose)) {
				target = i
			}
		}
		if target < 0 || !e.IsA(sqlengine.KAlias) {
			return nil, false
		}
		columns[target].value, columns[target].guessed = e.This(), false
		kept := columns[target]
		columns = slices.DeleteFunc(columns, func(c starColumn) bool { return c.loose && c.name == kept.name && c.value != kept.value })
	}
	renamed := map[int]string{}
	for _, e := range star.ArgL("rename") {
		for i := range columns {
			if e.This() != nil && columns[i].name == e.This().Name() {
				renamed[i] = e.Alias()
			}
		}
	}
	if len(renamed) != len(star.ArgL("rename")) {
		return nil, false
	}
	for i, name := range renamed {
		columns[i].name, columns[i].guessed = name, false
	}
	return columns, true
}

// starSources returns the sources whose columns * or alias.* lists, and the columns that USING merges into one
// for *. It returns nil if that takes more rules than there are here.
func (x *starExpander) starSources(item, sel *sqlengine.Expr) (sources []*querySource, merged []string) {
	if len(sel.ArgL("laterals")) > 0 || len(sel.ArgL("pivots")) > 0 {
		return nil, nil
	}
	sources = selectSources(sel)
	for _, join := range sel.ArgL("joins") {
		if join.IsA(sqlengine.KLateral) || slices.Contains([]string{"SEMI", "ANTI"}, join.KindText()) || join.ArgS("method") != "" {
			return nil, nil
		}
		for _, e := range join.ArgL("using") {
			if !slices.Contains(merged, e.Name()) {
				merged = append(merged, e.Name())
			}
		}
	}
	if len(merged) > 0 && (x.d.S.QUALIFIED_STAR_EXCLUDES_USING_COLUMNS || len(sources) != len(sel.ArgL("joins"))+1) {
		return nil, nil
	}
	if item.IsA(sqlengine.KColumn) {
		sources = slices.DeleteFunc(sources, func(s *querySource) bool { return s.alias != item.Text("table") })
		if len(sources) != 1 {
			return nil, nil
		}
		return sources, nil
	}
	return sources, merged
}

// mergedByUsing reports whether USING merges the column called name of the i-th source of sel into another one.
func mergedByUsing(sel *sqlengine.Expr, i int, name string) bool {
	for j, join := range sel.ArgL("joins") {
		if j+1 >= i && slices.ContainsFunc(join.ArgL("using"), func(e *sqlengine.Expr) bool { return e.Name() == name }) {
			return true
		}
	}
	return false
}

func (x *starExpander) sourceColumns(src *querySource, sel *sqlengine.Expr) ([]starColumn, bool) {
	if src.node.IsA(sqlengine.KUnnest) {
		return x.unnestColumns(src.node, sel)
	}
	isTable := src.node.IsA(sqlengine.KTable)
	if (!isTable && !src.derived) || len(src.node.ArgL("pivots"))+len(src.node.ArgL("laterals"))+len(src.node.AliasColumnNames()) > 0 {
		return nil, false
	}
	if src.alias == "" {
		x.aliases++
		src.alias = fmt.Sprintf("bruin_source_%d", x.aliases)
		src.node.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(src.alias, nil)))
	}
	var columns []starColumn
	add := func(name string, traits starTraits) {
		value := sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, nil), sqlengine.ToIdentifier(src.alias, nil), nil, nil, nil, nil, false)
		columns = append(columns, starColumn{name: name, value: value, from: src.alias, starTraits: traits})
	}
	switch {
	case isTable && !src.node.This().IsA(sqlengine.KIdentifier): // a table function
		for _, name := range x.known.named {
			add(name, starTraits{loose: true, guessed: true})
		}
		add(otherColumnsPrefix+x.describe(src.node.This()), starTraits{loose: true, partial: true})
	case isTable:
		table := src.node.Copy()
		qualifyPlaceholders(table)
		name := fullTableName(table)
		i := slices.IndexFunc(x.known.tables, func(t TableColumns) bool { return t.Name == name })
		if i < 0 {
			return nil, false
		}
		for _, c := range x.known.tables[i].Columns {
			add(c, starTraits{loose: true, guessed: !x.known.declared[name][c] && !strings.HasPrefix(c, otherColumnsPrefix)})
		}
	default:
		query := src.node.UnnestSubqueryOrParen()
		names, open := queryColumns(query)
		if open || slices.Contains(names, "") {
			return nil, false
		}
		for i, item := range query.Selects() {
			add(names[i], x.traits[item])
		}
	}
	return columns, true
}

// alignOperands makes each column of a set operation that combines queries by position depend on all the
// columns that can be at its position, when some of them came out of a * whose order the SQL does not show.
func (x *starExpander) alignOperands(query *sqlengine.Expr) {
	query = query.UnnestSubqueryOrParen()
	operands, byPosition := setOperands(query)
	if !byPosition || len(operands) == 1 || x.byName[query] {
		return
	}
	total := len(operands[0].Selects())
	uniform, ordered := true, make([]bool, len(operands))
	before, after := total, total // how many columns at either end have a known position in every operand
	for n, sel := range operands {
		items := sel.Selects()
		if slices.ContainsFunc(items, (*sqlengine.Expr).IsStar) {
			x.err = errors.New("a UNION combines a * whose columns are not known")
			return
		}
		isLoose := func(s *sqlengine.Expr) bool { return x.traits[s].loose }
		first := slices.IndexFunc(items, isLoose)
		if first < 0 {
			ordered[n] = len(items) == total
			uniform = uniform && ordered[n]
			before, after = min(before, len(items)), min(after, len(items))
			continue
		}
		uniform = false
		before = min(before, first)
		for i := len(items) - 1; !isLoose(items[i]); i-- {
			first = i
		}
		if last := len(items) - first; isLoose(items[len(items)-1]) {
			after = 0
		} else {
			after = min(after, last)
		}
	}
	if uniform {
		return
	}
	if before+after >= total {
		x.err = errors.New("the queries of a UNION seem to return different numbers of columns")
		return
	}
	names, traits := make([]string, 0, total), make([]starTraits, 0, total)
	for _, s := range operands[0].Selects() {
		names = append(names, s.AliasOrName())
		traits = append(traits, x.traits[s])
	}
	for n, sel := range operands {
		if ordered[0] && ordered[n] {
			continue
		}
		order := sqlengine.LiteralString(strings.Join(columnOrder(sel, x.traits), orderBreak))
		outer, items := x.wrap(sel)
		if len(items) < before+after {
			x.err = errors.New("the queries of a UNION seem to return different numbers of columns")
			return
		}
		middle := items[before : len(items)-after]
		if x.nodes += total * len(middle); x.nodes > maxInlinedNodes {
			x.err = errors.New("the query is too large to compare its * by position")
			return
		}
		selects := make([]*sqlengine.Expr, 0, total)
		for i, name := range names {
			var value *sqlengine.Expr
			switch {
			case i < before:
				value = items[i]
			case i >= total-after:
				value = items[len(items)-(total-i)]
			default:
				value = newCall(oneOfNames, append([]*sqlengine.Expr{order.Copy(), sqlengine.LiteralInt(i - before)}, copies(middle)...)...)
			}
			item := sqlengine.AliasExpr(value, sqlengine.ToIdentifier(name, nil), nil, false)
			x.traits[item] = traits[i]
			selects = append(selects, item)
		}
		outer.Set("expressions", selects)
	}
}

// wrap puts sel into a subquery, so that its output can change without touching what its own clauses mean.
// It returns the new query and the columns of sel in it.
func (x *starExpander) wrap(sel *sqlengine.Expr) (outer *sqlengine.Expr, columns []*sqlengine.Expr) {
	x.aliases++
	alias := fmt.Sprintf("bruin_source_%d", x.aliases)
	seen := map[string]bool{}
	items := make([]*sqlengine.Expr, 0, len(sel.Selects()))
	for i, item := range sel.Selects() {
		name := item.AliasOrName()
		if name == "" {
			name = fmt.Sprintf("bruin_column_%d", i)
			item = sqlengine.AliasExpr(item.Copy(), sqlengine.ToIdentifier(name, nil), nil, false)
		}
		if seen[name] {
			x.err = errors.New("two columns of a query in a UNION are named " + name)
		}
		seen[name] = true
		items = append(items, item)
		columns = append(columns, sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, nil), sqlengine.ToIdentifier(alias, nil), nil, nil, nil, nil, false))
	}
	sel.Set("expressions", items)
	outer = sqlengine.New(sqlengine.KSelect)
	sel.Replace(outer)
	source := sqlengine.New(sqlengine.KSubquery, "this", sel, "alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(alias, nil)))
	outer.Set("from_", sqlengine.New(sqlengine.KFrom, "this", source))
	return outer, columns
}

// matchNames gives the operands of a BY NAME set operation the same columns in the same order.
func (x *starExpander) matchNames(op *sqlengine.Expr) {
	if op.KindText() != "" || (op.SideText() != "" && op.SideText() != "FULL") {
		return
	}
	left, right := op.This().UnnestSubqueryOrParen(), op.Expression().UnnestSubqueryOrParen()
	var names []string
	var traits []starTraits // of the combined columns, which take the left side's positions
	for _, side := range []*sqlengine.Expr{left, right} {
		leaves, byPosition := setOperands(side)
		if !byPosition || slices.ContainsFunc(leaves, func(s *sqlengine.Expr) bool {
			return len(s.Selects()) != len(leaves[0].Selects()) || slices.ContainsFunc(s.Selects(), func(item *sqlengine.Expr) bool { return item.IsStar() || item.AliasOrName() == "" })
		}) {
			return
		}
		leftIsOpen := slices.ContainsFunc(traits, func(t starTraits) bool { return t.loose })
		afterLoose := false
		for _, item := range leaves[0].Selects() {
			own := x.traits[item]
			if !own.loose || !afterLoose {
				x.added++
			}
			if afterLoose = own.loose; leftIsOpen && own.added == 0 {
				own.added = x.added
			}
			if i := slices.Index(names, item.AliasOrName()); i >= 0 {
				if traits[i].guessed && traits[i].added == 0 {
					traits[i].added = own.added
				}
				traits[i].guessed = traits[i].guessed && own.guessed
				traits[i].partial = traits[i].partial || own.partial
				continue
			}
			own.loose = own.loose || leftIsOpen // the left side may have it too, at another position
			names, traits = append(names, item.AliasOrName()), append(traits, own)
		}
	}
	for _, side := range []*sqlengine.Expr{left, right} {
		leaves, _ := setOperands(side)
		var own []string
		for _, item := range leaves[0].Selects() {
			own = append(own, item.AliasOrName())
		}
		for _, sel := range leaves {
			outer, items := x.wrap(sel)
			var unnamed []*sqlengine.Expr
			for i, name := range own {
				if strings.HasPrefix(name, otherColumnsPrefix) {
					unnamed = append(unnamed, items[i])
				}
			}
			selects := make([]*sqlengine.Expr, 0, len(names))
			for n, name := range names {
				value := sqlengine.New(sqlengine.KNull)
				if i := slices.Index(own, name); i >= 0 {
					value = items[i].Copy()
				} else if len(unnamed) > 0 && !strings.HasPrefix(name, otherColumnsPrefix) {
					value = newCall(oneOfNames, append([]*sqlengine.Expr{sqlengine.LiteralString(name), sqlengine.LiteralString("")}, copies(unnamed)...)...)
				}
				item := sqlengine.AliasExpr(value, sqlengine.ToIdentifier(name, nil), nil, false)
				x.traits[item] = traits[n]
				selects = append(selects, item)
			}
			outer.Set("expressions", selects)
		}
	}
	x.byName[op] = true
	op.Set("by_name", nil)
	op.Set("side", nil)
}

func isSetOperand(e *sqlengine.Expr) bool {
	p := e.Parent()
	for p.IsA(sqlengine.KSubquery, sqlengine.KParen) && p.Alias() == "" {
		p = p.Parent()
	}
	return p.IsA(sqlengine.KSetOperation)
}

func copies(list []*sqlengine.Expr) []*sqlengine.Expr {
	out := make([]*sqlengine.Expr, 0, len(list))
	for _, e := range list {
		out = append(out, e.Copy())
	}
	return out
}

// pinPositions replaces the numbers in GROUP BY 2, ORDER BY 2 and DISTINCT ON (2) where a * comes before the second column. The
// columns of the * get another order later, so the number has to stand for what the author wrote.
func pinPositions(tree *sqlengine.Expr) {
	for _, q := range tree.FindAllList(sqlengine.KSelect, sqlengine.KSetOperation, sqlengine.KSubquery) {
		items := q.UnnestSubqueryOrParen().Selects()
		star := slices.IndexFunc(items, (*sqlengine.Expr).IsStar)
		if star < 0 {
			continue
		}
		var written strings.Builder
		for _, item := range items {
			written.WriteString(" " + treeText(item))
		}
		for _, clause := range []*sqlengine.Expr{q.ArgE("group"), q.ArgE("order"), q.ArgE("distinct").ArgE("on")} {
			for _, e := range clause.Expressions() {
				if e.IsA(sqlengine.KOrdered) {
					e = e.This()
				}
				if n, err := strconv.Atoi(e.Name()); e.IsA(sqlengine.KVar) || (e.IsA(sqlengine.KLiteral) && (err != nil || n > star)) {
					e.Replace(sqlengine.LiteralString("column " + e.Name() + " of" + written.String()))
				}
			}
		}
	}
}

// unionsStar reports whether a set operation combines columns by position and some come from a *.
func unionsStar(tree *sqlengine.Expr) bool {
	return slices.ContainsFunc(tree.FindAllList(sqlengine.KSetOperation), func(op *sqlengine.Expr) bool {
		operands, _ := setOperands(op)
		return slices.ContainsFunc(operands, func(sel *sqlengine.Expr) bool { return slices.ContainsFunc(sel.Selects(), (*sqlengine.Expr).IsStar) })
	})
}

// renamesStar reports whether an alias such as x(a, b) names columns that come out of a * in an unknown order.
func renamesStar(tree *sqlengine.Expr, traits map[*sqlengine.Expr]starTraits) bool {
	return slices.ContainsFunc(tree.FindAllList(sqlengine.KSubquery, sqlengine.KCTE), func(source *sqlengine.Expr) bool {
		return len(source.AliasColumnNames()) > 0 && slices.ContainsFunc(source.This().UnnestSubqueryOrParen().Selects(), func(s *sqlengine.Expr) bool {
			return s.IsStar() || traits[s].loose
		})
	})
}

const (
	anyOrder   = "\x00" // starts each name of a columnOrder entry whose names can come in any order
	writtenAs  = "\x01" // starts a columnOrder entry that holds a * as it was written
	orderBreak = "\n"
)

// columnOrder returns the output columns of query in order. The ones that a * may list in any order are one
// entry, and a * whose columns are not known is an entry too.
func columnOrder(query *sqlengine.Expr, traits map[*sqlengine.Expr]starTraits) []string {
	query = query.UnnestSubqueryOrParen()
	if query.IsA(sqlengine.KSetOperation) {
		order := columnOrder(query.This(), traits)
		if query.ArgB("by_name") {
			order = append(order, columnOrder(query.Expression(), traits)...)
		}
		return order
	}
	var order []string
	added := map[int][]string{}
	loose := false
	for _, item := range query.Selects() {
		if n := traits[item].added; n > 0 {
			added[n] = append(added[n], item.AliasOrName())
		}
		if item.IsStar() {
			order = append(order, starOrder(item, query, traits)...)
			loose = false
			continue
		}
		name := item.AliasOrName()
		if traits[item].loose {
			if name = anyOrder + name; loose {
				name = order[len(order)-1] + name
				order = order[:len(order)-1]
			}
		}
		loose = traits[item].loose
		order = append(order, name)
	}
	for _, n := range slices.Sorted(maps.Keys(added)) {
		order = append(order, strings.Join(added[n], anyOrder))
	}
	return orderAmong(order, nil)
}

func starOrder(item, sel *sqlengine.Expr, traits map[*sqlengine.Expr]starTraits) []string {
	star, sources := item, selectSources(sel)
	if item.IsA(sqlengine.KColumn) {
		star = item.This()
		sources = slices.DeleteFunc(sources, func(s *querySource) bool { return s.alias != item.Text("table") })
	}
	var order []string
	known := len(sources) > 0 && !item.IsA(sqlengine.KDot) && len(star.ArgKeys()) == 0 &&
		!slices.ContainsFunc(sel.ArgL("joins"), func(j *sqlengine.Expr) bool { return j.ArgB("using") || j.ArgS("method") != "" })
	for _, src := range sources {
		if src.derived {
			order = append(order, columnOrder(src.node, traits)...)
		}
		known = known && src.derived && len(src.node.AliasColumnNames())+len(src.node.ArgL("pivots")) == 0
	}
	if known {
		return order
	}
	return []string{writtenAs + treeText(item) + strings.Join(order, " ")}
}

// inOrder reports whether order, from columnOrder, holds every output column at its position.
func inOrder(order []string) bool {
	return !slices.ContainsFunc(order, func(entry string) bool {
		return strings.HasPrefix(entry, writtenAs) || strings.HasPrefix(entry, anyOrder) || strings.Contains(entry, anyOrder)
	})
}

// orderAmong limits what columnOrder returned to some columns, or to all without any.
func orderAmong(order, columns []string) []string {
	var out []string
	for _, entry := range order {
		if !strings.HasPrefix(entry, writtenAs) {
			names := strings.Split(entry, anyOrder)
			if columns != nil {
				names = slices.DeleteFunc(names, func(n string) bool { return n != "" && !slices.Contains(columns, n) })
			}
			slices.Sort(names)
			entry = strings.Join(names, anyOrder)
		}
		if entry != "" {
			out = append(out, entry)
		}
	}
	return out
}

func hasStructStar(tree *sqlengine.Expr, d *sqlengine.Dialect) bool {
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		for _, item := range sel.Selects() {
			if value, _ := structStar(item, sel, d); value != nil {
				return true
			}
		}
	}
	return false
}

// structStar returns the struct whose fields item selects, and its star, if item is <struct>.*.
func structStar(item, sel *sqlengine.Expr, d *sqlengine.Dialect) (value, star *sqlengine.Expr) {
	switch {
	case item.IsA(sqlengine.KDot) && item.Expression().IsA(sqlengine.KStar):
		value, star = item.This().Copy(), item.Expression()
	case item.IsA(sqlengine.KColumn) && item.This().IsA(sqlengine.KStar):
		star = item.This()
		parts := item.Parts()
		parts = parts[:len(parts)-1]
		path := make([]string, 0, len(parts))
		for _, part := range parts {
			path = append(path, part.Name())
		}
		if len(path) == 0 {
			return nil, nil
		}
		isAlias := false
		for s := sel; s != nil; s, _ = outerSelect(s, d) {
			for _, src := range selectSources(s) {
				isAlias = isAlias || strings.EqualFold(src.alias, path[0])
				if len(path) > 1 && strings.EqualFold(src.alias, path[len(path)-1]) {
					return nil, nil // may be schema.table.*
				}
			}
		}
		columnParts := 1
		if isAlias {
			columnParts = 2
		}
		if len(parts) < columnParts {
			return nil, nil
		}
		value = sqlengine.ColumnExpr(parts[columnParts-1].Copy(), nil, nil, nil, nil, nil, false)
		if isAlias {
			value.Set("table", parts[0].Copy())
		}
		for _, part := range parts[columnParts:] {
			value = sqlengine.DotBuild([]*sqlengine.Expr{value, part.Copy()})
		}
	default:
		return nil, nil
	}
	return value, star
}

// describe returns a short name for a struct or a table function, without its arguments, as those may change.
func (x *starExpander) describe(value *sqlengine.Expr) string {
	value = value.Copy()
	for _, c := range value.FindAllList(sqlengine.KColumn) {
		c.Set("table", nil) // the author may rename the alias
	}
	for _, id := range value.FindAllList(sqlengine.KIdentifier) {
		id.Set("quoted", false)
	}
	name, err := x.d.Generate(value, &sqlengine.GenerateOptions{NoComments: true})
	i := strings.IndexAny(name, "([")
	switch {
	case err != nil || i == 0:
		name = "a struct"
	case i > 0 && name[i] == '(':
		name = name[:i] + "(...)"
	case i > 0:
		name = name[:i] + "[...]"
	}
	if x.described[name]++; x.described[name] > 1 {
		name += " " + strconv.Itoa(x.described[name])
	}
	return name
}
