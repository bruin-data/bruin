package sqlengine

import (
	"fmt"
	"strconv"
	"strings"
)

// QueryCapRows makes query return at most n rows, keeping a smaller limit it already has. It modifies
// query and returns the result, which is a new query around it when the existing limit can't be
// compared to n: a percentage, a parameter, or a WITH TIES that can return more than n rows.
func QueryCapRows(query *Expr, n int, d *Dialect) *Expr {
	query.splitLimitBy()

	limit := query.ArgE("limit")
	count := limit.Expression()
	if limit.IsA(KFetch) {
		if count = limit.ArgE("count"); count == nil {
			count = LiteralInt(1)
		}
	}
	if limit == nil || limit.isLimitAll() || count.IsA(KNull) {
		return query.QueryLimit(LiteralInt(n), false)
	}

	options := limit.ArgE("limit_options")
	if existing, ok := intLiteral(count); ok && !options.ArgB("percent") {
		// A negative limit is ClickHouse's way to ask for the last rows.
		switch withTies := options.ArgB("with_ties"); {
		case existing <= n && -existing <= n && !withTies:
			return query
		case existing > n || existing == n && withTies:
			return query.QueryLimit(LiteralInt(n), false)
		}
	}

	columns, order, ok := liftColumnsAndOrder(query, d)
	if !ok {
		if !keepsSubqueryRows[d.Name] {
			return query.QueryLimit(LiteralInt(n), false)
		}
		columns, order = []*Expr{Star()}, nil
	}

	// T-SQL allows neither a CTE nor OPTION in a subquery, and ClickHouse allows no FORMAT there.
	outer := map[string]any{}
	for _, key := range []string{"with_", "options", "for_", "settings", "format"} {
		if v := query.Arg(key); truthy(v) {
			outer[key] = v
			query.Set(key, nil)
		}
	}
	wrapped := SelectExpr(columns...).SelectFrom(query.QuerySubquery("_bruin_limited", false), false)
	for key, v := range outer {
		wrapped.Set(key, v)
	}
	if len(order) > 0 {
		wrapped.Set("order", New(KOrder, "expressions", order))
	}
	return wrapped.QueryLimit(LiteralInt(n), false)
}

// keepsSubqueryRows lists the dialects where SELECT * FROM (query) allows duplicate and unnamed columns
// in query and returns its rows in order.
var keepsSubqueryRows = map[string]bool{"clickhouse": true, "duckdb": true, "postgres": true}

// liftColumnsAndOrder returns the projections and sort keys that make a SELECT around query return its
// columns in its row order. It gives the columns of query unique names, and adds the sort keys that
// aren't selected. When it can't, because SELECT * hides the columns for example, it returns false and
// leaves query as it is.
func liftColumnsAndOrder(query *Expr, d *Dialect) (columns, order []*Expr, ok bool) {
	projections := query.Selects()
	star := false
	for _, p := range projections {
		star = star || p.IsStar()
	}
	source := ""
	if star {
		// The columns of a single source have distinct names, and all of them can be sorted by.
		if len(projections) != 1 || !query.IsA(KSelect) || len(query.ArgL("joins")) > 0 || len(query.ArgL("laterals")) > 0 {
			return nil, nil, false
		}
		source = query.ArgE("from_").This().AliasOrName()
	}

	names := make([]string, len(projections)) // of the columns of the subquery
	uses := map[string]int{}
	for i, p := range projections {
		names[i] = p.OutputName()
		uses[strings.ToLower(names[i])]++
	}
	explicit := false // whether the outer query has to list its columns
	for i, name := range names {
		if !star && (name == "" || uses[strings.ToLower(name)] > 1) {
			names[i] = fmt.Sprintf("_bruin_col_%d", i+1)
			explicit = true
		}
	}
	// The names of a set operation are those of its first SELECT, so leave them alone. A dialect that
	// needs no unique names keeps its own, such as count().
	if explicit && (!query.IsA(KSelect) || keepsSubqueryRows[d.Name]) {
		return nil, nil, false
	}

	// Find the column of the subquery behind each sort key, adding one for a key that isn't selected.
	var hidden []*Expr
	for _, o := range query.ArgE("order").Expressions() {
		outer := o.Copy()
		outer.Set("with_fill", nil) // the subquery has filled the gaps
		key := o.This()
		switch column := outputColumn(key, projections, names); {
		case key.IsA(KLiteral) || isOrderByAll(key):
		case star:
			if key.Find(KQuery) != nil {
				return nil, nil, false
			}
			for _, column := range collectSeq(outer.FindAll(KColumn)) {
				if column.TableName() == source {
					column.Set("table", nil)
					column.Set("db", nil)
					column.Set("catalog", nil)
				}
			}
		case column != nil:
			outer.Set("this", column)
		case !query.IsA(KSelect) || truthy(query.Arg("distinct")):
			return nil, nil, false
		default:
			name := fmt.Sprintf("_bruin_order_%d", len(hidden)+1)
			hidden = append(hidden, AliasExpr(key, name, nil, true))
			outer.Set("this", New(KColumn, "this", ToIdentifier(name, nil)))
			explicit = true
		}
		order = append(order, outer)
	}

	columns = []*Expr{Star()}
	if explicit {
		columns = make([]*Expr, len(projections))
		inner := make([]*Expr, len(projections), len(projections)+len(hidden))
		for i, p := range projections {
			inner[i] = p
			columns[i] = New(KColumn, "this", outputIdentifier(p, names[i]))
			if original := p.OutputName(); original != names[i] {
				inner[i] = AliasExpr(p.Unalias(), names[i], nil, true)
				if original != "" {
					columns[i] = New(KAlias, "this", columns[i], "alias", outputIdentifier(p, original))
				}
			}
		}
		query.Set("expressions", append(inner, hidden...))
	}

	return columns, order, true
}

// outputColumn returns the output column that a sort key names or repeats the expression of, or nil.
func outputColumn(key *Expr, projections []*Expr, names []string) *Expr {
	for i, p := range projections {
		// An output name takes precedence over a column of the tables.
		if key.IsA(KColumn) && key.TableName() == "" && strings.EqualFold(key.Name(), p.OutputName()) {
			return New(KColumn, "this", outputIdentifier(p, names[i]))
		}
	}
	for i, p := range projections {
		if key.Equal(p.Unalias()) {
			return New(KColumn, "this", outputIdentifier(p, names[i]))
		}
	}
	return nil
}

// outputIdentifier returns the identifier for name, with the quotes that the output name of the
// projection p has.
func outputIdentifier(p *Expr, name string) *Expr {
	id := p.ArgE("alias")
	if !p.IsA(KAlias) {
		id = p.This()
	}
	if id.IsA(KIdentifier) && id.Name() == name {
		return id.Copy()
	}
	return ToIdentifier(name, nil)
}

// isOrderByAll reports whether a sort key is the ALL of ClickHouse's and DuckDB's ORDER BY ALL.
func isOrderByAll(key *Expr) bool {
	return key.IsA(KColumn, KVar) && strings.EqualFold(key.Name(), "ALL")
}

// intLiteral returns the value of an integer literal, possibly negated.
func intLiteral(e *Expr) (int, bool) {
	negative := e.IsA(KNeg)
	if negative {
		e = e.This()
	}
	if !e.IsA(KLiteral) || e.ArgB("is_string") {
		return 0, false
	}
	v, err := strconv.Atoi(e.ThisS())
	if negative {
		v = -v
	}
	return v, err == nil
}
