package byname

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// ChangeAction is how a column takes the query's type.
type ChangeAction int

const (
	// ChangeAlter changes the column's type with ALTER, which keeps its values.
	ChangeAlter ChangeAction = iota
	// ChangeCast converts the query's value to the column's type; the table stays as it is.
	ChangeCast
	// ChangeAddFields adds the query's new struct fields to the column.
	ChangeAddFields
	// ChangeRebuild rebuilds the table with the column's new type, converting its values.
	ChangeRebuild
)

// TypeChange is an existing column whose type changes, or whose query value is converted, with the types written in
// the platform's dialect: From is the column's type, Query the query's, To the column's after the change.
type TypeChange struct {
	Column string
	From   string
	Query  string
	To     string
	Lossy  bool
	Action ChangeAction
	// Convert: the query's value is converted to To on insert, as the platform doesn't take it as it is.
	Convert bool
	// Value is that conversion, an expression of the quoted column; empty when the platform doesn't make it yet.
	Value string
	// Fields: the column's struct fields change through the platform's API before the insert (new fields added, or
	// NOT NULL dropped from the fields the query leaves out), as its SQL can't change them.
	Fields bool
}

// RebuildChanges are the changes the last check found that rebuild the asset's table.
func RebuildChanges(c *Cache, connection string, a *pipeline.Asset) []TypeChange {
	if c == nil {
		return nil
	}
	var out []TypeChange
	for _, ch := range c.TypeChanges(connection, a.Name) {
		if ch.Action == ChangeRebuild {
			out = append(out, ch)
		}
	}
	return out
}

// StructFieldChanger changes struct columns' fields with the platform's API, where its SQL can't: it adds a
// change's new fields and drops NOT NULL from the fields the query leaves out.
type StructFieldChanger interface {
	ChangeStructFields(ctx context.Context, table string, changes []TypeChange) error
}

// StructFieldChanges are the changes the last check found whose struct fields change through the platform's API,
// and the platform's client that changes them (nil when none).
func StructFieldChanges(c *Cache, connection string, a *pipeline.Asset) ([]TypeChange, StructFieldChanger) {
	if c == nil {
		return nil, nil
	}
	sc, _ := c.adder(connection).(StructFieldChanger)
	if sc == nil {
		return nil, nil
	}
	var out []TypeChange
	for _, ch := range c.TypeChanges(connection, a.Name) {
		if ch.Fields {
			out = append(out, ch)
		}
	}
	return out, sc
}

// ValueConversions are the changes the last check found whose query value the run converts.
func ValueConversions(c *Cache, connection string, a *pipeline.Asset) []TypeChange {
	if c == nil {
		return nil
	}
	var out []TypeChange
	for _, ch := range c.TypeChanges(connection, a.Name) {
		if ch.Value != "" {
			out = append(out, ch)
		}
	}
	return out
}

// ColumnWidener plans and writes the changes that let existing columns take the query's types, by the platform's
// own tested rules. Platforms whose ColumnAdder doesn't implement it don't change types yet.
type ColumnWidener interface {
	// PlanTypeChanges decides how each column, given with its table type (From) and query type (Query), takes the
	// query's type; it leaves out the columns that need nothing. An error is a change the platform can't make.
	PlanTypeChanges(ctx context.Context, table string, columns []TypeChange) ([]TypeChange, error)
	// WidenColumnsSQL writes the ALTER statements for the changes made with ALTER, named as the insert names them.
	WidenColumnsSQL(a *pipeline.Asset, changes []TypeChange) ([]string, error)
}

func (c *Cache) widener(connection string) ColumnWidener {
	w, _ := c.adder(connection).(ColumnWidener)
	return w
}

// WidenColumns returns the ALTER statements for the type changes the last check found for the asset (none when
// there are none).
func WidenColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	w := c.widener(connection)
	if w == nil {
		return nil, nil
	}
	var alters []TypeChange
	for _, ch := range c.TypeChanges(connection, a.Name) {
		if ch.Action == ChangeAlter {
			alters = append(alters, ch)
		}
	}
	if len(alters) == 0 {
		return nil, nil
	}
	return w.WidenColumnsSQL(a, alters)
}

// sameType: the two types are written the same, case and spacing aside.
func sameType(a, b string) bool {
	norm := func(s string) string { return strings.ToUpper(strings.Join(strings.Fields(s), "")) }
	return norm(a) == norm(b)
}

// ConvertHint is the query expression that gives the column the table's type: a CAST, or on a dialect that can't
// CAST between array element types, the array rebuilt in order from its CAST elements.
func ConvertHint(column, typ, dialect string) string {
	quote := func(name string) (string, error) { return QuoteColumn(name, dialect) }
	if exactArrays[dialect] { // BigQuery: quoted only when it must be, as names aren't case sensitive
		quote = func(name string) (string, error) { return sqlengine.ToIdentifier(name, nil).SQL(dialect, nil) }
	}
	if q, err := quote(column); err == nil {
		column = q
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	if exactArrays[dialect] && strings.HasPrefix(upper, "ARRAY<") && strings.HasSuffix(upper, ">") {
		element := strings.TrimSpace(typ)[len("ARRAY<") : len(strings.TrimSpace(typ))-1]
		return fmt.Sprintf("ARRAY(SELECT CAST(x AS %s) FROM UNNEST(%s) AS x WITH OFFSET AS o ORDER BY o) AS %s", element, column, column)
	}
	return fmt.Sprintf("CAST(%s AS %s) AS %s", column, typ, column)
}

// exactArrays are the dialects that insert an array only into one of the same element type.
var exactArrays = map[string]bool{"bigquery": true}
