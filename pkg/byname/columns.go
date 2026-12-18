package byname

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

const noName = "an expression without a name (add AS <name>)"

// NoNamesError says why a query's column names can't be read from its SQL.
type NoNamesError struct {
	Reason string
	// Star is set when the final SELECT has a `*`; its names come from the tables it reads.
	Star bool
	Err  error
	// unsized: the number of columns isn't fixed either (BY NAME, SELECT AS, COLUMNS), so a column list can't name them.
	unsized bool
	// listed: tables a `*` under a column list (t(a), c(a, b)) reads; with one unknown, the list alone would name it.
	listed []string
	// duplicate: the name that appears twice
	duplicate string
}

func (e *NoNamesError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("query column names unknown: %s: %v", e.Reason, e.Err)
	}
	return "query column names unknown: " + e.Reason
}

func (e *NoNamesError) Unwrap() error { return e.Err }

// QueryColumns returns the names of the query's final SELECT, in order: each column's alias or plain column
// name. The query must be one SELECT. Names it can't be sure of (a `*`, no name, BY NAME) give a NoNamesError.
func QueryColumns(query, dialect string) (names []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			names, err = nil, &NoNamesError{Reason: fmt.Sprintf("parser panic: %v", r)}
		}
	}()

	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return nil, &NoNamesError{Reason: "unknown dialect", Err: err}
	}
	stmts, err := d.Parse(query, nil)
	if err != nil {
		return nil, &NoNamesError{Reason: "parse error", Err: err}
	}
	var parsed *sqlengine.Expr
	for _, s := range stmts {
		if s == nil || s.IsA(sqlengine.KSemicolon) {
			continue
		}
		if parsed != nil {
			return nil, &NoNamesError{Reason: "more than one statement"}
		}
		parsed = s
	}
	if parsed == nil {
		return nil, &NoNamesError{Reason: "not a SELECT"}
	}
	names, err = selectColumns(parsed, d)
	var nn *NoNamesError
	if errors.As(err, &nn) && nn.Star {
		w := &starWalk{seen: map[starVisit]bool{}, d: d}
		if serr := starSources(sqlengine.BuildScope(parsed), false, w); serr != nil {
			return nil, serr
		}
		nn.listed = w.listed
	}
	return names, err
}

// starSources applies selectColumns to each CTE and subquery a `*` reads: qualify would invent the names it refuses
// (_col_0 for count(*), x for CAST(x AS INT)). A column list (q(n)) names them instead; listed gets the tables under one.
func starSources(scope *sqlengine.Scope, underList bool, w *starWalk) error {
	for scope != nil && scope.Expression.IsA(sqlengine.KSetOperation) && len(scope.UnionScopes) > 0 {
		scope = scope.UnionScopes[0]
	}
	if scope == nil || !scope.Expression.IsA(sqlengine.KSelect) || w.seen[starVisit{scope, underList}] {
		return nil
	}
	w.seen[starVisit{scope, underList}] = true
	for _, sel := range scope.Expression.Selects() {
		if !expandsStar(sel) {
			continue
		}
		table := ""
		if sel.IsA(sqlengine.KColumn) {
			table = sel.Text("table")
		}
		from := scope
		if table != "" && sourceName(scope, table) == "" {
			// t.* over a source of an enclosing query, as in LATERAL (SELECT t.*): the nearest one that selects it
			from = nil
			for s := scope; from == nil && s.CanBeCorrelated && s.Parent != nil; s = s.Parent {
				if sourceName(s.Parent, table) != "" {
					from = s.Parent
				}
			}
			if from == nil {
				continue // not a source, e.g. a STRUCT column (s.*): left to the expansion
			}
		}
		for _, name := range from.SelectedSources().Keys() {
			src, _ := from.SelectedSources().Get(name)
			if table != "" && !strings.EqualFold(table, name) {
				continue
			}
			if !src.Source.IsScope() {
				t := src.Source.Table
				if t != nil && len(t.AliasColumnNames()) > 0 && len(from.SelectedSources().Keys()) > 1 {
					// qualify isolates each joined table in a subquery and drops its column list
					return &NoNamesError{Reason: fmt.Sprintf("a * reads %q, a joined table with a column list (rename the columns in a subquery)", name)}
				}
				if t != nil && (underList || len(t.AliasColumnNames()) > 0) {
					w.listed = append(w.listed, sqlparser.TableName(t, w.d))
				}
				continue
			}
			if err := starSource(name, src, table != "", underList, w); err != nil {
				return err
			}
		}
	}
	return nil
}

// starWalk is one walk of starSources: the tables under a column list, and the scopes already checked.
type starWalk struct {
	listed []string
	seen   map[starVisit]bool
	d      *sqlengine.Dialect // nested SELECTs use the same name rules as the final one
}

type starVisit struct {
	scope     *sqlengine.Scope
	underList bool
}

// sourceName is the name under which scope selects the source table, ignoring case, or "".
func sourceName(scope *sqlengine.Scope, table string) string {
	for _, name := range scope.SelectedSources().Keys() {
		if strings.EqualFold(name, table) {
			return name
		}
	}
	return ""
}

// starSource checks one CTE, subquery, VALUES or UNNEST that a `*` (or name.* when qualified) reads.
func starSource(name string, src sqlengine.SelectedSource, qualified, underList bool, w *starWalk) error {
	inner := src.Source.Scope
	query := inner.Expression
	if query.IsA(sqlengine.KLateral) {
		query = query.This().Unnest()
	}
	named := len(src.Node.AliasColumnNames())
	if p := query.Parent(); p != nil {
		named += len(p.AliasColumnNames())
	}
	switch {
	case query.IsA(sqlengine.KValues):
		if rows := query.Expressions(); len(rows) == 0 || named < len(rows[0].Expressions()) {
			return &NoNamesError{Reason: fmt.Sprintf("a * reads VALUES %q without column names (name them: %s(a, b))", name, name)}
		}
		return nil
	case query.IsA(sqlengine.KUnnest) && underList:
		return &NoNamesError{Reason: fmt.Sprintf("a column list over a * that reads UNNEST %q (list the columns)", name)}
	case query.IsA(sqlengine.KUnnest):
		return unnestNamed(query, qualified)
	}
	_, err := selectColumns(query, w.d)
	var nn *NoNamesError
	underList = underList || named > 0
	switch {
	case err == nil:
		return nil
	case errors.As(err, &nn) && nn.Star && inner.Expression.IsA(sqlengine.KSelect, sqlengine.KSetOperation):
		return starSources(inner, underList, w)
	case errors.As(err, &nn) && nn.Star && inner.Expression.IsA(sqlengine.KLateral) && len(inner.SubqueryScopes) == 1:
		return starSources(inner.SubqueryScopes[0], underList, w)
	case errors.As(err, &nn) && !nn.unsized && named > 0 && slices.ContainsFunc(query.Unnest().Selects(), expandsStar):
		// a * next to the unnamed column has its tables' width, so the list may not reach that column
		return &NoNamesError{Reason: fmt.Sprintf("a * reads %q: a column list over a * and a column without a name (add AS <name>)", name)}
	case errors.As(err, &nn) && !nn.unsized && named > 0 && named >= len(query.Unnest().Selects()):
		return nil
	case errors.As(err, &nn):
		return &NoNamesError{Reason: fmt.Sprintf("a * reads %q: %s", name, nn.Reason)}
	default:
		return err
	}
}

// unnestNamed: a `*` over UNNEST of STRUCTs takes the first STRUCT's field names, which must all be given; the
// WITH OFFSET column's place among them is unsure, so a plain `*` over it stops.
func unnestNamed(unnest *sqlengine.Expr, qualified bool) error {
	if !qualified && unnest.ArgE("offset") != nil {
		return &NoNamesError{Reason: "a * reads UNNEST ... WITH OFFSET (list the columns)"}
	}
	for _, arr := range unnest.Expressions() {
		if !arr.IsA(sqlengine.KArray) || len(arr.Expressions()) == 0 || !arr.Expressions()[0].IsA(sqlengine.KStruct) {
			continue
		}
		for _, f := range arr.Expressions()[0].Expressions() {
			if !f.IsA(sqlengine.KPropertyEQ, sqlengine.KAlias) {
				return &NoNamesError{Reason: "a * reads UNNEST of a STRUCT with an unnamed field (add AS <name>)"}
			}
		}
	}
	return nil
}

// selectColumns is QueryColumns on a parsed query.
func selectColumns(parsed *sqlengine.Expr, d *sqlengine.Dialect) (names []string, err error) {
	if !parsed.IsA(sqlengine.KQuery) {
		return nil, &NoNamesError{Reason: "not a SELECT"}
	}

	// Selects() unwraps parentheses and gives the leftmost SELECT; BY NAME (and CORRESPONDING) also takes the other branches' columns.
	leftmost := parsed.Unnest()
	for ; leftmost.IsA(sqlengine.KSetOperation); leftmost = leftmost.This().Unnest() {
		if leftmost.ArgB("by_name") {
			return nil, &NoNamesError{Reason: "a set operation BY NAME or CORRESPONDING (select the columns by name around it)", unsized: true}
		}
	}
	if leftmost.Text("kind") != "" {
		return nil, &NoNamesError{Reason: "SELECT AS " + leftmost.Text("kind") + " (select the columns instead)", unsized: true}
	}

	star := false
	for _, sel := range parsed.Selects() {
		inner := sel
		if sel.IsA(sqlengine.KAlias) {
			inner = sel.This()
		}
		switch {
		case sel.IsA(sqlengine.KAlias) && expandsStar(inner):
			return nil, &NoNamesError{Reason: "a * with an alias gives every column the same name (remove the alias)"}
		case expandsStar(sel):
			star = true // the other columns are still checked
		case inner.IsA(sqlengine.KColumns) || (inner.IsA(sqlengine.KAnonymous) && strings.EqualFold(inner.Name(), "UNPACK")):
			return nil, &NoNamesError{Reason: "COLUMNS(...) or UNPACK(...) gives several columns (list them instead)", unsized: true}
		case sel.IsA(sqlengine.KAlias) && sel.Alias() != "":
			names = append(names, storedName(sel.ArgE("alias"), sel.Alias(), d))
		case sel.IsA(sqlengine.KColumn) && sel.Name() != "":
			names = append(names, storedName(sel.ArgE("this"), sel.Name(), d))
		default:
			return nil, &NoNamesError{Reason: noName}
		}
	}
	if star {
		return nil, &NoNamesError{Reason: "a * in the final SELECT", Star: true}
	}
	if len(names) == 0 {
		return nil, &NoNamesError{Reason: "no output columns"}
	}
	if err := duplicateName(names, exactNames(d)); err != nil {
		return nil, err
	}
	return names, nil
}

// nameCase is how the platform treats name case. Vertica shares Postgres' parser rule (lower case), but it keeps
// the case a name was created with and compares names ignoring case, quoted ones too.
func nameCase(d *sqlengine.Dialect) string {
	if d.Name == "vertica" {
		return sqlengine.NormCaseInsensitive
	}
	return d.NormalizationStrategy
}

// foldsCase: the platform stores unquoted names in one case and quoted ones exactly (Snowflake, Postgres),
// so names are kept in that stored form and compared exactly.
func foldsCase(d *sqlengine.Dialect) bool {
	return d != nil && (nameCase(d) == sqlengine.NormUppercase || nameCase(d) == sqlengine.NormLowercase)
}

// exactNames: names where case matters, folded (Snowflake, Postgres) or case-sensitive (ClickHouse).
func exactNames(d *sqlengine.Dialect) bool {
	return foldsCase(d) || (d != nil && nameCase(d) == sqlengine.NormCaseSensitive && !caseInsensitiveColumns[d.Name])
}

// caseInsensitiveColumns: dialects whose table names are case-sensitive but column names are not.
var caseInsensitiveColumns = map[string]bool{"starrocks": true, "doris": true, "mysql": true}

func exactNamesFor(dialect string) bool {
	d, err := sqlengine.GetDialect(dialect)
	return err == nil && exactNames(d)
}

// storedName is the name as the platform stores it (unquoted city → CITY on Snowflake), as qualify gives it.
func storedName(id *sqlengine.Expr, name string, d *sqlengine.Dialect) string {
	if !foldsCase(d) || id == nil || !id.IsA(sqlengine.KIdentifier) {
		return name
	}
	return d.NormalizeIdentifier(id.Copy()).ThisS()
}

// storedNames gives names the platform creates unquoted (declared columns, SCD2's history columns) in its stored form.
func storedNames(names []string, dialect string) []string {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil || !foldsCase(d) {
		return names
	}
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = storedName(sqlengine.ToIdentifier(n, nil), n, d)
	}
	return out
}

// sameName compares two names: exactly where case matters on the platform, otherwise ignoring case.
func sameName(a, b string, exact bool) bool {
	if exact {
		return a == b
	}
	return strings.EqualFold(a, b)
}

// duplicateName fails on a name that appears twice: it can't be inserted by name.
func duplicateName(names []string, exact bool) error {
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		k := n
		if !exact {
			k = strings.ToLower(n)
		}
		if seen[k] {
			return &NoNamesError{Reason: fmt.Sprintf("the column name %q appears twice (give one of them an alias)", n), duplicate: n}
		}
		seen[k] = true
	}
	return nil
}

// expandsStar reports a * the outer SELECT expands (*, t.*, s.*); IsStar() also looks inside scalar subqueries.
func expandsStar(e *sqlengine.Expr) bool {
	return !e.IsA(sqlengine.KSubquery) && e.IsStar()
}

// leftToRun: cases only the run's check can decide (a *, a parse error, a script).
func (e *NoNamesError) leftToRun() bool {
	return e.Star || e.Err != nil || strings.HasPrefix(e.Reason, "parser panic") ||
		e.Reason == "more than one statement" || e.Reason == "not a SELECT"
}

// NameProblem is why the query's own columns can't be inserted by name (a column without a name, a name
// twice), or nil. A `*` and anything that isn't one SELECT are left to the run's check.
func NameProblem(query, dialect string) error {
	names, err := QueryColumns(query, dialect)
	var nn *NoNamesError
	if errors.As(err, &nn) && nn.leftToRun() {
		return nil
	}
	if err != nil {
		return err
	}
	return duplicateName(names, exactNamesFor(dialect))
}
