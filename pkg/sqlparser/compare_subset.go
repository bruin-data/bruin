package sqlparser

import (
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// RowDirection says that the rows of a changed query can only move one way.
type RowDirection string

const (
	// RowsOnlyAdded means that every row the old query returns is still there.
	RowsOnlyAdded RowDirection = "added"
	// RowsOnlyRemoved means that the new query returns no row that the old one doesn't.
	RowsOnlyRemoved RowDirection = "removed"
)

// joinedColumn returns the column of alias that a condition sets equal to something from elsewhere.
func joinedColumn(condition *sqlengine.Expr, alias string) string {
	if !condition.IsA(sqlengine.KEQ) {
		return ""
	}
	own := func(e *sqlengine.Expr) bool {
		return e.IsA(sqlengine.KColumn) && onlyHas(e, "this", "table") && !e.IsStar() && strings.EqualFold(e.Text("table"), alias)
	}
	for _, side := range [][2]*sqlengine.Expr{{condition.This(), condition.Expression()}, {condition.Expression(), condition.This()}} {
		if own(side[0]) && !readsFrom(side[1], alias) {
			return strings.ToLower(side[0].Name())
		}
	}
	return ""
}

// readsFrom reports whether e uses anything of the source called alias. A call that holds a name with several
// meanings, or a query of its own, may do so in ways that columns don't show.
func readsFrom(e *sqlengine.Expr, alias string) bool {
	return slices.ContainsFunc(e.FindAllList(sqlengine.KColumn, sqlengine.KTableColumn, sqlengine.KAnonymous), func(c *sqlengine.Expr) bool {
		if c.IsA(sqlengine.KAnonymous) {
			return isCallTo(c, wholeRow) || isCallTo(c, openName)
		}
		return c.Text("table") == "" || strings.EqualFold(c.Text("table"), alias)
	})
}

// joinsOneRow reports whether a join finds at most one row for each row on its left, as what it reads has one row
// for each value of the columns it joins on.
func joinsOneRow(join *sqlengine.Expr) bool {
	sub := join.This()
	alias := sub.Alias()
	if !sub.IsA(sqlengine.KSubquery) || alias == "" || !onlyHas(sub, "this", "alias") || len(sub.AliasColumnNames()) > 0 ||
		join.ArgB("using") || join.MethodText() != "" {
		return false
	}
	query := sub.This()
	if !query.IsA(sqlengine.KSelect) || query.ArgB("kind") || slices.ContainsFunc(query.Selects(), (*sqlengine.Expr).IsStar) {
		return false
	}
	joined := map[string]bool{}
	if on := join.ArgE("on"); on != nil {
		for _, condition := range flatten(on, sqlengine.KAnd) {
			joined[joinedColumn(condition, alias)] = true
		}
	}
	// fixed reports whether the join sets all of keys, expressions of the subquery, to one value.
	items := query.Selects()
	fixed := func(keys []*sqlengine.Expr) bool {
		return !slices.ContainsFunc(keys, func(key *sqlengine.Expr) bool {
			if n, err := strconv.Atoi(key.Name()); key.IsA(sqlengine.KLiteral) && !key.ArgB("is_string") {
				return err != nil || n < 1 || n > len(items) || !joined[strings.ToLower(items[n-1].AliasOrName())]
			}
			return !slices.ContainsFunc(items, func(s *sqlengine.Expr) bool {
				value := s
				if s.IsA(sqlengine.KAlias) {
					value = s.This()
				}
				return joined[strings.ToLower(s.AliasOrName())] && treeText(value) == treeText(key)
			})
		})
	}
	marks := query.ArgL("operation_modifiers")
	if query.Find(volatileKinds...) != nil || slices.ContainsFunc(marks, func(m *sqlengine.Expr) bool { return m.Name() == severalRows }) {
		return false
	}
	group, distinct := query.ArgE("group"), query.ArgE("distinct")
	switch {
	case group == nil && len(marks) == 1 && marks[0].Name() == "aggregate":
		return true
	case group != nil && len(group.Expressions()) > 0 && onlyHas(group, "expressions") && fixed(group.Expressions()):
		return true
	case distinct != nil && onlyHas(distinct) && !slices.ContainsFunc(items, func(s *sqlengine.Expr) bool { return !joined[strings.ToLower(s.AliasOrName())] }):
		return true
	}
	for _, condition := range flatten(query.ArgE("qualify").This(), sqlengine.KAnd) {
		if partition, ok := numberedInPartition(condition); ok && fixed(partition) {
			return true
		}
	}
	return false
}

// numberedInPartition returns the expressions that ROW_NUMBER() OVER (PARTITION BY ...) = 1 keeps one row for.
func numberedInPartition(condition *sqlengine.Expr) (partition []*sqlengine.Expr, ok bool) {
	if !condition.IsA(sqlengine.KEQ) {
		return nil, false
	}
	window, number := condition.This(), condition.Expression()
	if !number.IsA(sqlengine.KLiteral) {
		window, number = number, window
	}
	if !number.IsA(sqlengine.KLiteral) || number.ArgB("is_string") {
		return nil, false
	}
	if !window.IsA(sqlengine.KWindow) || !window.This().IsA(sqlengine.KRowNumber) || window.ArgE("alias") != nil {
		return nil, false // with an alias, a named window may add to the partition
	}
	partition = window.ArgL("partition_by")
	// A number is a constant here, not the position of a column.
	return partition, !slices.ContainsFunc(partition, func(p *sqlengine.Expr) bool { return p.IsA(sqlengine.KLiteral) })
}

// dropJoinedCopies rewrites COALESCE(a.k, b.k) as a.k where b is joined on a.k = b.k, unless the join returns rows
// of b without one of a: b.k is then the same or NULL. This is what the k of USING (k) turns into.
func dropJoinedCopies(tree *sqlengine.Expr) {
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		for _, join := range sel.ArgL("joins") {
			alias := join.This().AliasOrName()
			if !slices.Contains([]string{"", "LEFT"}, join.SideText()) || !slices.Contains([]string{"", "INNER", "OUTER"}, join.KindText()) ||
				join.MethodText() != "" || join.ArgE("on") == nil || alias == "" {
				continue
			}
			for _, condition := range flatten(join.ArgE("on"), sqlengine.KAnd) {
				key := joinedColumn(condition, alias)
				if key == "" {
					continue
				}
				other := condition.This()
				if strings.EqualFold(other.Text("table"), alias) {
					other = condition.Expression()
				}
				if !other.IsA(sqlengine.KColumn) || !onlyHas(other, "this", "table") {
					continue
				}
				want := treeText(other)
				for _, c := range sel.FindAllList(sqlengine.KCoalesce) {
					rest := c.Expressions()
					if c.FindAncestor(sqlengine.KSelect) != sel || !onlyHas(c, "this", "expressions") || len(rest) == 0 || treeText(c.This()) != want ||
						!rest[0].IsA(sqlengine.KColumn) || !strings.EqualFold(rest[0].Text("table"), alias) || !strings.EqualFold(rest[0].Name(), key) {
						continue
					}
					if len(rest) == 1 {
						c.Replace(c.This())
					} else {
						c.Set("expressions", copies(rest[1:]))
					}
				}
			}
		}
	}
}

// dropUniqueJoins removes each LEFT JOIN that neither adds nor removes a row and whose columns nothing reads.
func dropUniqueJoins(tree *sqlengine.Expr) (dropped bool) {
	for _, sel := range tree.FindAllList(sqlengine.KSelect) {
		if slices.ContainsFunc(sel.Selects(), (*sqlengine.Expr).IsStar) || len(sel.ArgL("laterals"))+len(sel.ArgL("pivots")) > 0 ||
			slices.ContainsFunc(sel.ArgL("joins"), func(j *sqlengine.Expr) bool { return j.ArgB("using") || j.MethodText() != "" }) {
			continue
		}
		for i := len(sel.ArgL("joins")) - 1; i >= 0; i-- {
			joins := sel.ArgL("joins")
			join := joins[i]
			if join.SideText() != "LEFT" || !slices.Contains([]string{"", "OUTER"}, join.KindText()) || !joinsOneRow(join) {
				continue
			}
			if !readsJoin(sel, join) {
				sel.Set("joins", slices.Delete(slices.Clone(joins), i, i+1))
				dropped = true
			}
		}
	}
	return dropped
}

// readsJoin reports whether sel may use a column of what join reads, other than in the join itself.
func readsJoin(sel, join *sqlengine.Expr) bool {
	alias := join.This().AliasOrName()
	for _, c := range sel.FindAllList(sqlengine.KColumn, sqlengine.KTableColumn, sqlengine.KAnonymous) {
		if c.IsA(sqlengine.KAnonymous) {
			if isCallTo(c, wholeRow) || isCallTo(c, openName) {
				return true
			}
		} else if table := c.Text("table"); table == "" || strings.EqualFold(table, alias) {
			within := c
			for within != nil && within != join {
				within = within.Parent()
			}
			if within == nil {
				return true
			}
		}
	}
	return false
}

// rowsWithin reports whether every row that query a returns is also one of query b, as often. Both are marked by
// markSelects and have the same output columns. It only follows operations that keep that true: a filter, a join
// or a UNION of fewer rows returns fewer rows, but an aggregate, a window or a LIMIT can return others.
func rowsWithin(a, b *sqlengine.Expr) bool {
	return a.Find(volatileKinds...) == nil && b.Find(volatileKinds...) == nil && queryWithin(a, b)
}

func queryWithin(a, b *sqlengine.Expr) bool {
	if treeText(a) == treeText(b) {
		return true
	}
	if a.IsA(sqlengine.KSetOperation) || b.IsA(sqlengine.KSetOperation) {
		return unionWithin(a, b)
	}
	if !a.IsA(sqlengine.KSelect) || !b.IsA(sqlengine.KSelect) {
		return false
	}
	for _, key := range append(a.ArgKeys(), b.ArgKeys()...) {
		switch key {
		case "from_", "joins", "where", "having", "qualify":
		case "limit", "offset":
			if a.ArgB(key) || b.ArgB(key) {
				return false
			}
		default:
			if !sameArg(a, b, key) {
				return false
			}
		}
	}
	aggregates := !returnsKeys(a)
	if a.ArgE("group") == nil {
		aggregates = !slices.ContainsFunc(a.ArgL("operation_modifiers"), func(m *sqlengine.Expr) bool { return m.Name() == "rows" })
	}
	windows := a.ArgB("qualify") || b.ArgB("qualify") || a.ArgB("windows") || slices.ContainsFunc(a.FindAllList(sqlengine.KWindow), func(w *sqlengine.Expr) bool {
		return w.FindAncestor(sqlengine.KSelect) == a
	})
	if distinct := a.ArgE("distinct"); distinct != nil && !onlyHas(distinct) {
		return false // DISTINCT ON picks a row, and markSelects marks a query that needs all its columns
	}
	if sameInput := sameArg(a, b, "from_") && sameArg(a, b, "joins") && sameArg(a, b, "where"); !sameInput {
		if aggregates || windows || !filterWithin(a, b, "where") || !sourcesWithin(a, b) {
			return false
		}
	}
	return (sameArg(a, b, "having") || (!windows && filterWithin(a, b, "having"))) && filterWithin(a, b, "qualify")
}

// returnsKeys reports whether sel returns nothing but the values it groups by. Fewer input rows then mean fewer
// groups, while an aggregate of a group that stays could change.
func returnsKeys(sel *sqlengine.Expr) bool {
	group := sel.ArgE("group")
	if group == nil || !onlyHas(group, "expressions") || sel.ArgB("having") {
		return false
	}
	for i, s := range sel.Selects() {
		value := s
		if s.IsA(sqlengine.KAlias) {
			value = s.This()
		}
		if !value.IsA(sqlengine.KLiteral) && !slices.ContainsFunc(group.Expressions(), func(key *sqlengine.Expr) bool {
			return treeText(key) == treeText(value) || (key.IsA(sqlengine.KLiteral) && !key.ArgB("is_string") && key.Name() == strconv.Itoa(i+1) &&
				value.Find(sqlengine.KAggFunc, sqlengine.KAnonymous, sqlengine.KWindow) == nil)
		}) {
			return false
		}
	}
	return len(group.Expressions()) > 0
}

func sameArg(a, b *sqlengine.Expr, key string) bool {
	x, y := childExprs(a.Arg(key)), childExprs(b.Arg(key))
	if len(x) == 0 && len(y) == 0 {
		return a.ArgB(key) == b.ArgB(key) && a.ArgS(key) == b.ArgS(key)
	}
	return slices.EqualFunc(x, y, func(p, q *sqlengine.Expr) bool { return treeText(p) == treeText(q) })
}

// filterWithin reports whether every row that passes the conditions of a clause in a also passes those in b.
func filterWithin(a, b *sqlengine.Expr, key string) bool {
	applied, needed := a.ArgE(key), b.ArgE(key)
	if key != "on" {
		applied, needed = applied.This(), needed.This()
	}
	if applied == nil || needed == nil {
		return needed == nil
	}
	return !slices.ContainsFunc(flatten(needed, sqlengine.KAnd), func(q *sqlengine.Expr) bool { return !implies(applied, q) })
}

func sourcesWithin(a, b *sqlengine.Expr) bool {
	for _, q := range []*sqlengine.Expr{a, b} {
		if len(q.ArgL("laterals"))+len(q.ArgL("pivots")) > 0 || slices.ContainsFunc(q.Selects(), (*sqlengine.Expr).IsStar) {
			return false
		}
	}
	x, y := a.ArgE("from_").This(), b.ArgE("from_").This()
	if x == nil || y == nil || !sourceWithin(x, y) {
		return false
	}
	sameLeft := treeText(x) == treeText(y) // whether the rows on the left of the next join are the same
	isLeft := func(j *sqlengine.Expr) bool {
		return j.SideText() == "LEFT" && j.MethodText() == "" && slices.Contains([]string{"", "OUTER"}, j.KindText()) && !j.ArgB("using")
	}
	isInner := func(j *sqlengine.Expr) bool {
		return j.SideText() == "" && j.MethodText() == "" && slices.Contains([]string{"", "INNER", "CROSS"}, j.KindText())
	}
	fewer, more := a.ArgL("joins"), b.ArgL("joins")
	var left []string            // the sources that only a has
	var passed []*sqlengine.Expr // the joins that only b has
	for len(fewer)+len(more) > 0 {
		if len(fewer) > 0 && len(more) > 0 {
			p, q := fewer[0], more[0]
			same := treeText(p) == treeText(q)
			if same || (isInner(p) && isInner(q) && sameExcept(p, q, "this", "on", "kind") && filterWithin(p, q, "on") && sourceWithin(p.This(), q.This())) {
				if !sameLeft && !isInner(p) && !isLeft(p) {
					return false // a RIGHT or FULL JOIN returns a row for what the left side lacks
				}
				sameLeft = sameLeft && same
				fewer, more = fewer[1:], more[1:]
				continue
			}
		}
		switch {
		case len(more) > 0 && isLeft(more[0]): // keeps every row, and may repeat it
			passed = append(passed, more[0])
			more = more[1:]
		case len(fewer) > 0 && (isInner(fewer[0]) || isLeft(fewer[0])) && joinsOneRow(fewer[0]): // may drop a row, but not repeat it
			left = append(left, strings.ToLower(fewer[0].This().Alias()))
			fewer = fewer[1:]
		default:
			return false
		}
		sameLeft = false
	}
	// Two such sources can have the same name, and what both queries read from it then differs.
	return !slices.ContainsFunc(passed, func(j *sqlengine.Expr) bool {
		return slices.Contains(left, strings.ToLower(j.This().AliasOrName())) && readsJoin(b, j)
	})
}

func sourceWithin(a, b *sqlengine.Expr) bool {
	if treeText(a) == treeText(b) {
		return true
	}
	return a.IsA(sqlengine.KSubquery) && b.IsA(sqlengine.KSubquery) && onlyHas(a, "this", "alias") && onlyHas(b, "this", "alias") &&
		sameArg(a, b, "alias") && queryWithin(a.This(), b.This())
}

func unionWithin(a, b *sqlengine.Expr) bool {
	distinct := a.ArgB("distinct")
	if !a.IsA(sqlengine.KSetOperation) {
		distinct = b.ArgB("distinct")
	}
	branches, ok := unionBranches(a, distinct)
	others, otherOK := unionBranches(b, distinct)
	if !ok || !otherOK || (distinct && (len(branches) == 1 || len(others) == 1)) {
		return false // a UNION DISTINCT drops rows that a single branch repeats
	}
	names, blocked := outputNames(branches[0])
	otherNames, otherBlocked := outputNames(others[0])
	if blocked != "" || otherBlocked != "" || !slices.Equal(names, otherNames) {
		return false // the first branch names the columns
	}
	branches, others = withoutMatches(branches, others, treeText)
	for _, branch := range branches {
		i := slices.IndexFunc(others, func(o *sqlengine.Expr) bool { return queryWithin(branch, o) })
		if i < 0 {
			return false
		}
		others = slices.Delete(slices.Clone(others), i, i+1)
	}
	return true
}

// unionBranches returns the queries that a UNION combines by position, if it is nothing but that.
func unionBranches(query *sqlengine.Expr, distinct bool) (branches []*sqlengine.Expr, ok bool) {
	for query.IsA(sqlengine.KSubquery, sqlengine.KParen) && onlyHas(query, "this") {
		query = query.This()
	}
	if query.IsA(sqlengine.KSelect) {
		return []*sqlengine.Expr{query}, true
	}
	if !query.IsA(sqlengine.KUnion) || !onlyHas(query, "this", "expression", "distinct") || query.ArgB("distinct") != distinct {
		return nil, false
	}
	left, leftOK := unionBranches(query.This(), distinct)
	right, rightOK := unionBranches(query.Expression(), distinct)
	return append(left, right...), leftOK && rightOK
}
