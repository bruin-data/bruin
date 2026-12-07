package sqlparser

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// OutputColumnNames returns the columns a single query writes, in SELECT order, written as
// identifiers of the dialect so a quoted name keeps its quotes. It fails when a name can't be
// known from the SQL alone: SELECT *, an expression without an alias, or a repeated name.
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

		key := strings.ToLower(ident.Name())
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

// TrimTrailingSemicolon drops the query's last semicolon even when a comment follows it, and
// ends a query that finishes in a comment with a newline so SQL appended after it still runs.
func TrimTrailingSemicolon(query, dialect string) string {
	query = strings.TrimSpace(query)
	d, err := getDialect(normalizeDialect(dialect))
	if err != nil {
		return strings.TrimSuffix(query, ";")
	}
	tokens, err := d.TokenizeScript(query)
	if err != nil || len(tokens) == 0 {
		return strings.TrimSuffix(query, ";")
	}

	runes := []rune(query)
	last := tokens[len(tokens)-1]
	end := int(last.End) + 1
	if last.Type == sqlengine.TK_SEMICOLON {
		runes = append(runes[:last.Start:last.Start], runes[end:]...)
		end = int(last.Start)
	}
	trimmed := strings.TrimSpace(string(runes))
	if len([]rune(trimmed)) > end {
		return trimmed + "\n"
	}
	return trimmed
}

func sqlOf(d *sqlengine.Dialect, e *sqlengine.Expr) string {
	s, err := d.Generate(e, nil)
	if err != nil {
		return e.Name()
	}
	return s
}
