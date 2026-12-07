package sqlparser

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// OutputColumnNames returns the columns a single query writes, in SELECT order, written as
// identifiers of the dialect so a quoted name keeps its quotes. It fails when a name can't be
// known from the SQL alone: SELECT *, an expression without an alias, a repeated name, a set
// operation matched BY NAME, or a BigQuery SELECT AS STRUCT/VALUE.
func OutputColumnNames(query, dialect string) (names []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			names, err = nil, fmt.Errorf("failed to parse the query: %v", r)
		}
	}()

	d, err := getDialect(normalizeDialect(dialect))
	if err != nil {
		return nil, err
	}
	stmts, err := d.Parse(query, nil)
	if err != nil {
		return nil, errors.Wrap(err, "failed to parse the query")
	}
	var queries []*sqlengine.Expr
	for _, stmt := range stmts {
		if stmt != nil && !stmt.IsA(sqlengine.KSemicolon) {
			queries = append(queries, stmt)
		}
	}
	if len(queries) != 1 || !queries[0].IsA(sqlengine.KQuery) {
		return nil, errors.New("the asset must be a single SELECT query")
	}

	first := queries[0].Unnest()
	for first.IsA(sqlengine.KSetOperation) {
		if first.ArgB("by_name") {
			return nil, errors.New("a set operation matched BY NAME can't be read from its first SELECT; list the columns in a wrapping SELECT")
		}
		first = first.This().Unnest()
	}
	if kind := first.Text("kind"); kind != "" {
		return nil, errors.Errorf("SELECT AS %s returns a single column; list the columns instead", kind)
	}

	seen := map[string]string{}
	for _, sel := range queries[0].Selects() {
		var ident *sqlengine.Expr
		switch {
		case sel.IsStar():
			return nil, errors.Errorf("'%s' hides the column names; list the columns instead", sqlOf(d, sel))
		case sel.IsA(sqlengine.KAlias):
			ident = sel.ArgE("alias")
		case sel.IsA(sqlengine.KColumn):
			ident = sel.ArgE("this")
		}
		if ident == nil || ident.Name() == "" {
			return nil, errors.Errorf("'%s' has no column name; give it one with AS", sqlOf(d, sel))
		}

		// The dialect decides whether case matters, e.g. Postgres keeps quoted "Id" and "id" apart.
		key := d.NormalizeIdentifier(ident.Copy()).Name()
		if caseInsensitiveColumns[dialect] {
			key = strings.ToLower(key)
		}
		if prev, ok := seen[key]; ok {
			return nil, errors.Errorf("the column name '%s' is used twice ('%s' and '%s'); rename one with AS", ident.Name(), prev, sqlOf(d, sel))
		}
		seen[key] = sqlOf(d, sel)

		name, err := d.Generate(ident, nil)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to write the column name '%s'", ident.Name())
		}
		names = append(names, name)
	}

	return names, nil
}

// The parser treats these engines as case-sensitive because of their table names, but their
// column names never differ by case, even quoted.
var caseInsensitiveColumns = map[string]bool{"mysql": true, "doris": true, "starrocks": true}

func sqlOf(d *sqlengine.Dialect, e *sqlengine.Expr) string {
	s, err := d.Generate(e, nil)
	if err != nil {
		return e.Name()
	}
	return s
}
