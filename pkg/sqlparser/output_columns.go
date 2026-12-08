package sqlparser

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// OutputColumnNames returns the columns a single query writes, in SELECT order, written as
// identifiers of the dialect so a quoted name keeps its quotes. It fails when a name can't be
// known from the SQL alone: SELECT * or an expression without an alias.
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

		name, err := d.Generate(ident, nil)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to write the column name '%s'", ident.Name())
		}
		names = append(names, name)
	}

	return names, nil
}

func sqlOf(d *sqlengine.Dialect, e *sqlengine.Expr) string {
	s, err := d.Generate(e, nil)
	if err != nil {
		return e.Name()
	}
	return s
}
