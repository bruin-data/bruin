package byname

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// ColumnAdder writes the ALTER statements that add new columns to the asset's table, named as the insert names it:
// one for all where the platform allows it. A platform whose client doesn't implement it can't add columns yet.
type ColumnAdder interface {
	AddColumnsSQL(a *pipeline.Asset, cols []sqlparser.Column) ([]string, error)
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
	return adder.AddColumnsSQL(a, cols)
}

// NullRelaxer writes the ALTER statements that drop NOT NULL from the table's columns the query leaves out, which
// get NULL; each column comes as the table read gives it, its type included. Platforms whose ColumnAdder doesn't
// implement it keep NOT NULL, and the database fails the insert.
type NullRelaxer interface {
	DropNotNullSQL(a *pipeline.Asset, columns []sqlparser.Column) ([]string, error)
}

func (c *Cache) relaxer(connection string) NullRelaxer {
	r, _ := c.adder(connection).(NullRelaxer)
	return r
}

// RelaxColumns returns the ALTER statements that drop NOT NULL from the columns the last check found for the
// asset (none when there are none).
func RelaxColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	r := c.relaxer(connection)
	if r == nil {
		return nil, nil
	}
	cols := c.RelaxColumns(connection, a.Name)
	if len(cols) == 0 {
		return nil, nil
	}
	return r.DropNotNullSQL(a, cols)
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

// ParseColumnType parses a column type with main's type parser for the dialect; nil when it doesn't parse.
func ParseColumnType(t, dialect string) (dt *sqlengine.Expr) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			dt = nil
		}
	}()
	dt = sqlengine.DataTypeBuild(t, d, true, false)
	if dt.DTypeOf() == sqlengine.DT_USERDEFINED {
		return nil
	}
	return dt
}

// AlterTarget is the database and table an ALTER TABLE statement names, unquoted, read with main's parser.
func AlterTarget(stmt, dialect string) (db, table string, err error) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return "", "", err
	}
	parsed, err := d.Parse(stmt, nil)
	if err != nil {
		return "", "", err
	}
	if len(parsed) != 1 || parsed[0] == nil || !parsed[0].IsA(sqlengine.KAlter) {
		return "", "", errors.New("not one ALTER TABLE statement")
	}
	t := parsed[0].ArgE("this")
	if t == nil || !t.IsA(sqlengine.KTable) {
		return "", "", errors.New("the ALTER names no table")
	}
	if p := t.ArgE("db"); p != nil {
		db = p.Name()
	}
	return db, t.Name(), nil
}

// AlterTable is the full table name an ALTER TABLE statement names, unquoted, its parts joined with dots.
func AlterTable(stmt, dialect string) (string, error) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return "", err
	}
	parsed, err := d.Parse(stmt, nil)
	if err != nil {
		return "", err
	}
	if len(parsed) != 1 || parsed[0] == nil || !parsed[0].IsA(sqlengine.KAlter) {
		return "", errors.New("not one ALTER TABLE statement")
	}
	t := parsed[0].ArgE("this")
	if t == nil || !t.IsA(sqlengine.KTable) {
		return "", errors.New("the ALTER names no table")
	}
	var parts []string
	for _, k := range []string{"catalog", "db"} {
		if p := t.ArgE(k); p != nil && p.Name() != "" {
			parts = append(parts, p.Name())
		}
	}
	return strings.Join(append(parts, t.Name()), "."), nil
}

// IsUnsizedText reports whether t is a string type without a length, as the SQL types give a literal's (a bare
// VARCHAR), which platforms with a short default widen.
func IsUnsizedText(t, dialect string) bool {
	dt := ParseColumnType(t, dialect)
	return dt != nil && len(dt.Expressions()) == 0 && sqlengine.DataType_TEXT_TYPES.Has(dt.DTypeOf())
}
