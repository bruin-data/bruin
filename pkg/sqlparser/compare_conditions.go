package sqlparser

import (
	"math/big"
	"regexp"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// maxImplySteps bounds how many pairs of conditions implies looks at.
const maxImplySteps = 5000

// implies reports whether every row that p is true for is also one that q is true for, as with x > 2 and x > 1.
func implies(p, q *sqlengine.Expr) bool {
	steps := maxImplySteps
	return follows(p, true, q, true, &steps)
}

// follows reports whether q has the value isQ, true or false, wherever p has the value isP. A condition that is
// NULL has neither.
func follows(p *sqlengine.Expr, isP bool, q *sqlengine.Expr, isQ bool, steps *int) bool {
	if *steps--; *steps < 0 {
		return false
	}
	p, isP = withoutNot(p, isP)
	q, isQ = withoutNot(q, isQ)
	if p == nil || q == nil {
		return false
	}
	if isP == isQ && treeText(p) == treeText(q) {
		return true
	}
	parts, everyP := conditionParts(p, isP)
	needed, everyQ := conditionParts(q, isQ)
	// a IN (1, 2) is a = 1 OR a = 2, which only matters next to an OR.
	if p.IsA(sqlengine.KIn) && isP && q.IsA(sqlengine.KOr) {
		parts = listedValues(p)
	} else if q.IsA(sqlengine.KIn) && !isQ && p.IsA(sqlengine.KOr) {
		needed, everyQ = listedValues(q), true
	}
	fromP := func(part *sqlengine.Expr) bool { return follows(part, isP, q, isQ, steps) }
	toQ := func(part *sqlengine.Expr) bool { return follows(p, isP, part, isQ, steps) }
	notFromP := func(part *sqlengine.Expr) bool { return !fromP(part) }
	notToQ := func(part *sqlengine.Expr) bool { return !toQ(part) }
	switch {
	case len(needed) > 0 && everyQ:
		return !slices.ContainsFunc(needed, notToQ)
	case len(parts) > 0 && !everyP: // only one of them has to have the value, and it can be any
		return !slices.ContainsFunc(parts, notFromP)
	case len(needed)+len(parts) > 0:
		return slices.ContainsFunc(needed, toQ) || slices.ContainsFunc(parts, fromP)
	}
	return comparisonFollows(p, isP, q, isQ)
}

// withoutNot returns what e negates, if anything, and the value that has when e has the value is.
func withoutNot(e *sqlengine.Expr, is bool) (*sqlengine.Expr, bool) {
	for e.IsA(sqlengine.KParen, sqlengine.KNot) {
		is = is != e.IsA(sqlengine.KNot)
		e = e.This()
	}
	if e.IsA(sqlengine.KNEQ) {
		return sqlengine.New(sqlengine.KEQ, "this", e.This().Copy(), "expression", e.Expression().Copy()), !is
	}
	return e, is
}

// conditionParts returns the conditions that e combines. If e has the value is, then so does every one of them, or
// else at least one.
func conditionParts(e *sqlengine.Expr, is bool) (parts []*sqlengine.Expr, every bool) {
	switch {
	case e.IsA(sqlengine.KAnd):
		return flatten(e, sqlengine.KAnd), is
	case e.IsA(sqlengine.KOr):
		return flatten(e, sqlengine.KOr), !is
	case e.IsA(sqlengine.KBetween) && onlyHas(e, "this", "low", "high"):
		return []*sqlengine.Expr{
			sqlengine.New(sqlengine.KGTE, "this", e.This().Copy(), "expression", e.ArgE("low").Copy()),
			sqlengine.New(sqlengine.KLTE, "this", e.This().Copy(), "expression", e.ArgE("high").Copy()),
		}, is
	}
	return nil, false
}

// listedValues returns a = 1 and a = 2 for a IN (1, 2).
func listedValues(in *sqlengine.Expr) (parts []*sqlengine.Expr) {
	if onlyHas(in, "this", "expressions") {
		for _, value := range in.Expressions() {
			parts = append(parts, sqlengine.New(sqlengine.KEQ, "this", in.This().Copy(), "expression", value.Copy()))
		}
	}
	return parts
}

// comparison says that value is equal to one of others, or is on one side of the only one.
type comparison struct {
	value  *sqlengine.Expr
	op     sqlengine.Kind
	others []*sqlengine.Expr
}

var mirroredComparisons = map[sqlengine.Kind]sqlengine.Kind{
	sqlengine.KEQ: sqlengine.KEQ, sqlengine.KGT: sqlengine.KLT, sqlengine.KGTE: sqlengine.KLTE,
	sqlengine.KLT: sqlengine.KGT, sqlengine.KLTE: sqlengine.KGTE,
}

// comparisons returns the ways to read e as a comparison: a < b is also b > a.
func comparisons(e *sqlengine.Expr) []comparison {
	if e.IsA(sqlengine.KIn) && onlyHas(e, "this", "expressions") && len(e.Expressions()) > 0 {
		return []comparison{{value: e.This(), op: sqlengine.KEQ, others: e.Expressions()}}
	}
	mirrored, ok := mirroredComparisons[e.Kind()]
	if !ok || !onlyHas(e, "this", "expression") {
		return nil
	}
	return []comparison{
		{value: e.This(), op: e.Kind(), others: []*sqlengine.Expr{e.Expression()}},
		{value: e.Expression(), op: mirrored, others: []*sqlengine.Expr{e.This()}},
	}
}

func comparisonFollows(p *sqlengine.Expr, isP bool, q *sqlengine.Expr, isQ bool) bool {
	ps := comparisons(p)
	if q.IsA(sqlengine.KIs) && onlyHas(q, "this", "expression") && q.Expression().IsA(sqlengine.KNull) {
		// What is compared with a result is not NULL.
		return !isQ && slices.ContainsFunc(ps, func(c comparison) bool { return treeText(c.value) == treeText(q.This()) })
	}
	qs := comparisons(q)
	if isP != isQ {
		return false
	}
	if !isP {
		ps, qs = qs, ps // both are NULL for the same rows, so this is the same as q being true only where p is
	}
	return slices.ContainsFunc(ps, func(c comparison) bool {
		return slices.ContainsFunc(qs, func(o comparison) bool { return treeText(c.value) == treeText(o.value) && c.within(o) })
	})
}

// within reports whether o holds wherever c does. Both are about the same value.
func (c comparison) within(o comparison) bool {
	if o.op == sqlengine.KEQ {
		return c.op == sqlengine.KEQ && !slices.ContainsFunc(c.others, func(v *sqlengine.Expr) bool {
			return !slices.ContainsFunc(o.others, func(w *sqlengine.Expr) bool { return treeText(v) == treeText(w) })
		})
	}
	limit, above := o.others[0], o.op == sqlengine.KGT || o.op == sqlengine.KGTE
	if c.op != sqlengine.KEQ && above != (c.op == sqlengine.KGT || c.op == sqlengine.KGTE) {
		return false
	}
	apart := (o.op == sqlengine.KGT || o.op == sqlengine.KLT) && c.op != o.op
	return !slices.ContainsFunc(c.others, func(v *sqlengine.Expr) bool {
		if above {
			return !atMost(limit, v, apart)
		}
		return !atMost(v, limit, apart)
	})
}

var dateLiteral = regexp.MustCompile(`^\d{4}-\d\d-\d\d( \d\d:\d\d:\d\d)?$`)

// atMost reports whether a is never more than b, or with less, always less, for constants and for dates that are
// counted from the same one.
func atMost(a, b *sqlengine.Expr, less bool) bool {
	x, y := number(a, false), number(b, false)
	switch {
	case x != nil && y != nil && less:
		// Next to a column of floats both are rounded, which can make them equal but never swaps them.
		f, _ := x.Float32()
		g, _ := y.Float32()
		return f < g
	case x != nil && y != nil:
		return x.Cmp(y) <= 0
	case a.IsA(sqlengine.KLiteral) && b.IsA(sqlengine.KLiteral):
		if dateLiteral.MatchString(a.Name()) && dateLiteral.MatchString(b.Name()) && len(a.Name()) == len(b.Name()) {
			return a.Name() < b.Name() || (!less && a.Name() == b.Name())
		}
		return !less && treeText(a) == treeText(b)
	case less:
		return false
	case treeText(a) == treeText(b):
		return true
	case a.Kind() != b.Kind():
		return false
	case a.IsA(sqlengine.KCast):
		return a.This().IsA(sqlengine.KLiteral) && a.This().ArgB("is_string") && sameExcept(a, b, "this") && atMost(a.This(), b.This(), false)
	case a.IsA(sqlengine.KDateTrunc, sqlengine.KTimestampTrunc, sqlengine.KDatetimeTrunc):
		return sameExcept(a, b, "this") && atMost(a.This(), b.This(), false)
	}
	back := a.IsA(sqlengine.KDateSub, sqlengine.KTimestampSub, sqlengine.KDatetimeSub, sqlengine.KSub)
	if !back && !a.IsA(sqlengine.KDateAdd, sqlengine.KTimestampAdd, sqlengine.KDatetimeAdd, sqlengine.KTsOrDsAdd, sqlengine.KAdd) {
		return false
	}
	by, other, text := a.Expression(), b.Expression(), !a.IsA(sqlengine.KSub, sqlengine.KAdd)
	if by.IsA(sqlengine.KInterval) && other.IsA(sqlengine.KInterval) {
		if !sameExcept(by, other, "this") {
			return false
		}
		by, other, text = by.This(), other.This(), true
	}
	if by, other := number(by, text), number(other, text); by == nil || other == nil || (by.Cmp(other) < 0) == back && by.Cmp(other) != 0 {
		return false
	}
	return sameExcept(a, b, "this", "expression") && atMost(a.This(), b.This(), false)
}

// number returns the value of a number, which with text can also be written as text, as in INTERVAL '7' DAY.
func number(e *sqlengine.Expr, text bool) *big.Rat {
	negative := e.IsA(sqlengine.KNeg)
	if negative {
		e = e.This()
	}
	if !e.IsA(sqlengine.KLiteral) || (e.ArgB("is_string") && !text) || strings.ContainsAny(e.Name(), "eE/") {
		return nil
	}
	n, ok := new(big.Rat).SetString(e.Name())
	if !ok {
		return nil
	}
	if negative {
		n.Neg(n)
	}
	return n
}

// sameExcept reports whether a and b are the same kind of expression and only differ in the given arguments.
func sameExcept(a, b *sqlengine.Expr, args ...string) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	for _, key := range append(a.ArgKeys(), b.ArgKeys()...) {
		if !slices.Contains(args, key) && !sameArg(a, b, key) {
			return false
		}
	}
	return true
}
