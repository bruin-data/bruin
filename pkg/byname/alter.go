package byname

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// ColumnAdder writes the ALTER that adds a new column to a table, as ingestr's destination dialects do. Each
// platform's client implements it in its own package; a platform whose client doesn't can't add columns yet.
type ColumnAdder interface {
	AddColumnSQL(table string, col sqlparser.Column) (string, error)
}

// BatchColumnAdder is a ColumnAdder that adds several columns in one ALTER.
type BatchColumnAdder interface {
	BatchAddColumnsSQL(table string, cols []sqlparser.Column) (string, error)
}

func (c *Cache) adder(connection string) ColumnAdder {
	if c == nil || c.Adder == nil {
		return nil
	}
	return c.Adder(connection)
}

// AddsColumns reports whether the connection's platform adds a query's new columns with ALTER.
func (c *Cache) AddsColumns(connection string) bool {
	return c.adder(connection) != nil
}

// AddColumns returns the ALTER statements that add the new columns the last check found for the asset (none when
// there are none), or the reason a new column has no type.
func AddColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	adder := c.adder(connection)
	if adder == nil {
		return nil, nil
	}
	cols, untyped := c.NewColumns(connection, a.Name)
	if len(cols) == 0 {
		return nil, nil
	}
	if untyped != nil {
		return nil, untyped
	}
	if batch, ok := adder.(BatchColumnAdder); ok {
		stmt, err := batch.BatchAddColumnsSQL(a.Name, cols)
		if err != nil {
			return nil, err
		}
		return []string{stmt}, nil
	}
	stmts := make([]string, len(cols))
	for i, col := range cols {
		stmt, err := adder.AddColumnSQL(a.Name, col)
		if err != nil {
			return nil, err
		}
		stmts[i] = stmt
	}
	return stmts, nil
}

// QuoteColumn quotes one column name as the by-name insert's column list does: never split on dots.
func QuoteColumn(name, dialect string) (string, error) {
	return quoteColumn(name, dialect)
}

// quoteColumn quotes one column name as the insert's column list does: never split on dots.
func quoteColumn(name, dialect string) (string, error) {
	quote := true
	q, err := sqlengine.ToIdentifier(name, &quote).SQL(dialect, nil)
	if err != nil {
		return "", fmt.Errorf("quoting the column %q: %w", name, err)
	}
	return q, nil
}
