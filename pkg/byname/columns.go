package byname

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// NoNamesError says why a query's column names can't be read from its SQL.
type NoNamesError struct {
	Reason string
	// Star is set when the final SELECT has a `*`; its names come from the tables it reads.
	Star bool
	Err  error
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
	if parsed == nil || !parsed.IsA(sqlengine.KQuery) {
		return nil, &NoNamesError{Reason: "not a SELECT"}
	}

	// Selects() unwraps parentheses and gives the leftmost SELECT; BY NAME (and CORRESPONDING) also takes the other branches' columns.
	leftmost := parsed.Unnest()
	for ; leftmost.IsA(sqlengine.KSetOperation); leftmost = leftmost.This().Unnest() {
		if leftmost.ArgB("by_name") {
			return nil, &NoNamesError{Reason: "a set operation BY NAME or CORRESPONDING (select the columns by name around it)"}
		}
	}
	if leftmost.Text("kind") != "" {
		return nil, &NoNamesError{Reason: "SELECT AS " + leftmost.Text("kind") + " (select the columns instead)"}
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
			return nil, &NoNamesError{Reason: "COLUMNS(...) or UNPACK(...) gives several columns (list them instead)"}
		case sel.IsA(sqlengine.KAlias) && sel.Alias() != "":
			names = append(names, sel.Alias())
		case sel.IsA(sqlengine.KColumn) && sel.Name() != "":
			names = append(names, sel.Name())
		default:
			return nil, &NoNamesError{Reason: "an expression without a name (add AS <name>)"}
		}
	}
	if star {
		return nil, &NoNamesError{Reason: "a * in the final SELECT", Star: true}
	}
	if len(names) == 0 {
		return nil, &NoNamesError{Reason: "no output columns"}
	}
	if err := duplicateName(names); err != nil {
		return nil, err
	}
	return names, nil
}

// duplicateName fails on a name that appears twice, ignoring case: it can't be inserted by name.
func duplicateName(names []string) error {
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		if seen[strings.ToLower(n)] {
			return &NoNamesError{Reason: fmt.Sprintf("the column name %q appears twice (give one of them an alias)", n)}
		}
		seen[strings.ToLower(n)] = true
	}
	return nil
}

// expandsStar reports a * the outer SELECT expands (*, t.*, s.*); IsStar() also looks inside scalar subqueries.
func expandsStar(e *sqlengine.Expr) bool {
	return !e.IsA(sqlengine.KSubquery) && e.IsStar()
}
