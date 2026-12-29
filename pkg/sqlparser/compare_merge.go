package sqlparser

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// subqueryMerger rewrites FROM (SELECT a FROM t WHERE p) x as FROM t x WHERE p, so that moving columns or
// a filter in or out of a subquery doesn't look like a change. It works on a query whose names are all
// resolved, and leaves alone what it does not know.
type subqueryMerger struct {
	d       *sqlengine.Dialect
	aliases map[string]int               // how many sources have each alias
	columns map[string][]*sqlengine.Expr // the columns read from each alias
}

func mergeSubqueries(tree *sqlengine.Expr, d *sqlengine.Dialect) {
	if len(openColumns(tree)) > 0 || tree.Find(sqlengine.KTableColumn, sqlengine.KCTE) != nil ||
		slices.ContainsFunc(tree.FindAllList(sqlengine.KAnonymous), func(f *sqlengine.Expr) bool { return isCallTo(f, wholeRow) }) {
		return // an alias may be used in ways that columns don't show
	}
	m := &subqueryMerger{d: d, aliases: map[string]int{}, columns: map[string][]*sqlengine.Expr{}}
	for _, a := range tree.FindAllList(sqlengine.KTableAlias) {
		m.aliases[strings.ToLower(a.Name())]++
	}
	for _, t := range tree.FindAllList(sqlengine.KTable) {
		if t.ArgE("alias") == nil {
			m.aliases[strings.ToLower(t.Name())]++
		}
	}
	for _, c := range tree.FindAllList(sqlengine.KColumn) {
		alias := strings.ToLower(c.Text("table"))
		m.columns[alias] = append(m.columns[alias], c)
	}
	subqueries := tree.FindAllList(sqlengine.KSubquery)
	slices.Reverse(subqueries) // the inner ones first
	for _, sub := range subqueries {
		m.merge(sub)
	}
	renumberAliases(tree)
}

// onlyHas reports whether e has no arguments or metadata besides the given ones.
func onlyHas(e *sqlengine.Expr, keys ...string) bool {
	for _, key := range e.ArgKeys() {
		if !slices.Contains(keys, key) && (e.ArgB(key) || len(childExprs(e.Arg(key))) > 0) {
			return false
		}
	}
	for name := range e.Meta() {
		if !derivedMeta[name] {
			return false
		}
	}
	return true
}

func (m *subqueryMerger) merge(sub *sqlengine.Expr) {
	alias, inner := strings.ToLower(sub.Alias()), sub.This()
	if !sub.Parent().IsA(sqlengine.KFrom, sqlengine.KJoin) || sub.ArgKey() != "this" || alias == "" || m.aliases[alias] != 1 ||
		len(sub.AliasColumnNames()) > 0 || !onlyHas(sub, "this", "alias") ||
		!inner.IsA(sqlengine.KSelect) || !onlyHas(inner, "expressions", "from_", "where", "operation_modifiers") {
		return
	}
	marks := inner.ArgL("operation_modifiers")
	source := inner.ArgE("from_").This()
	if len(marks) != 1 || marks[0].Name() != "rows" || source == nil || len(source.AliasColumnNames()) > 0 {
		return
	}
	switch {
	case source.IsA(sqlengine.KTable) && source.This().IsA(sqlengine.KIdentifier) && onlyHas(source, "this", "db", "catalog", "alias"):
	case source.IsA(sqlengine.KSubquery) && onlyHas(source, "this", "alias"):
	default:
		return
	}
	where, outer := inner.ArgE("where"), sub.FindAncestor(sqlengine.KSelect)
	sourceAlias := strings.ToLower(source.AliasOrName())
	if where != nil && (!sub.Parent().IsA(sqlengine.KFrom) || sub.Parent().Parent() != outer || m.aliases[sourceAlias] != 1 ||
		m.d.Name == dialectOracle || // ROWNUM counts the rows that pass the whole WHERE
		!onlyHas(outer, "expressions", "from_", "joins", "where", "group", "having", "qualify", "windows", "order", "limit", "offset", "distinct", "operation_modifiers")) {
		return
	}
	for _, join := range outer.ArgL("joins") {
		if join.ArgB("using") || join.MethodText() != "" {
			return // the columns to join on are found by name
		}
		// A filter on the first table does the same before and after a join that keeps that table's rows.
		if where != nil && (!slices.Contains([]string{"", "LEFT"}, join.SideText()) ||
			!slices.Contains([]string{"", "INNER", "OUTER", "CROSS"}, join.KindText()) || where.Find(volatileKinds...) != nil) {
			return
		}
	}

	// Every column that is read must be one of the source's own.
	definitions := map[string]*sqlengine.Expr{}
	for _, s := range inner.Selects() {
		name := strings.ToLower(s.AliasOrName())
		if _, repeated := definitions[name]; repeated {
			return
		}
		value := s
		if s.IsA(sqlengine.KAlias) {
			value = s.This()
		}
		isColumn := value.IsA(sqlengine.KColumn) && onlyHas(value, "this", "table") && !value.IsStar() &&
			strings.EqualFold(value.Text("table"), sourceAlias)
		if !isColumn && !value.IsA(sqlengine.KLiteral) {
			return
		}
		if definitions[name] = nil; isColumn {
			definitions[name] = value
		}
	}
	for _, c := range m.columns[alias] {
		value := definitions[strings.ToLower(c.Name())]
		if value == nil || c.IsStar() || !onlyHas(c, "this", "table") || isCallTo(c.Parent(), oneOfNames) {
			return
		}
		// Elsewhere the name can matter: STRUCT(x.a) has a field a.
		if value.Name() != c.Name() && !c.Parent().IsA(sqlengine.KAlias, sqlengine.KBinary, sqlengine.KGroup, sqlengine.KOrdered) {
			return
		}
	}

	for _, c := range m.columns[alias] {
		c.Set("this", definitions[strings.ToLower(c.Name())].This().Copy())
	}
	if where != nil {
		for _, c := range m.columns[sourceAlias] {
			c.Set("table", sqlengine.ToIdentifier(sub.Alias(), nil))
			m.columns[alias] = append(m.columns[alias], c)
		}
		condition := where.This()
		if own := outer.ArgE("where"); own != nil {
			condition = sqlengine.New(sqlengine.KAnd, "this", own.This(), "expression", condition)
		}
		outer.Set("where", sqlengine.New(sqlengine.KWhere, "this", condition))
	}
	source.Set("alias", sub.ArgE("alias"))
	sub.Replace(source)
}

var generatedAlias = regexp.MustCompile(`^_\d+$`)

// renumberAliases closes the gaps that merging leaves in the names the engine gave to aliases.
func renumberAliases(tree *sqlengine.Expr) {
	names := map[string]string{}
	aliases := tree.FindAllList(sqlengine.KTableAlias)
	for _, a := range aliases {
		if _, repeated := names[a.Name()]; repeated || !generatedAlias.MatchString(a.Name()) {
			return
		}
		names[a.Name()] = fmt.Sprintf("_%d", len(names))
	}
	for _, a := range aliases {
		a.Set("this", sqlengine.ToIdentifier(names[a.Name()], nil))
	}
	for _, c := range tree.FindAllList(sqlengine.KColumn) {
		if name, ok := names[c.Text("table")]; ok {
			c.Set("table", sqlengine.ToIdentifier(name, nil))
		}
	}
}
