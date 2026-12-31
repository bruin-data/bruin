package sqlparser

import (
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

type TableColumns struct {
	Name    string
	Columns []string
	// Types are the columns' types, in the same order; a missing or empty one is unknown.
	Types []string
}

// Column is an output column of a query; Type is "" when it can't be told from the SQL.
type Column struct {
	Name string
	Type string
	// Required: a table's column that is NOT NULL without a default, so an insert that leaves it out fails; where the
	// client reads it. PrimaryKey: it is in the table's primary key.
	Required   bool
	PrimaryKey bool
	// Definition is the column as the table's DDL writes it, for an ALTER that restates the whole column (MySQL).
	Definition string
	// Hidden: a column SELECT * leaves out (MySQL and Oracle INVISIBLE, SQL Server HIDDEN).
	Hidden bool
}

// ExpandColumnNames returns the query's output names with each * expanded from tables, in table order.
func ExpandColumnNames(query, dialectName string, tables []TableColumns) ([]string, error) {
	cols, err := ExpandColumns(query, dialectName, tables)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names, nil
}

// ExpandColumns returns the query's output columns with each * expanded from tables, in table order, and their
// types where the SQL and the tables' known types tell them. Types never cause an error: any doubt leaves "".
func ExpandColumns(query, dialectName string, tables []TableColumns) (cols []Column, err error) {
	defer func() {
		if r := recover(); r != nil {
			cols, err = nil, errors.Errorf("expanding columns: %v", r)
		}
	}()

	d, err := getDialect(dialectName)
	if err != nil {
		return nil, err
	}
	parsed, err := d.ParseOne(query, nil)
	if err != nil {
		return nil, errors.Wrap(err, "parse error")
	}
	if !parsed.IsA(sqlengine.KQuery) {
		return nil, errors.New("the query is not a SELECT")
	}
	padded, depth := sameDepth(tables)
	if depth == 3 {
		// the query's dataset.table gets the same placeholder project, or it matches every project's table
		for tbl := range parsed.FindAll(sqlengine.KTable) {
			if tbl.Text("db") != "" && tbl.Text("catalog") == "" {
				tbl.Set("catalog", sqlengine.ToIdentifier(defaultCatalog, nil))
			}
		}
	}

	// Unknown types first, so nothing made up flows into the types. A STRUCT built from an UNKNOWN column
	// stays untyped and its `.*` can't expand: then unknown types become VARCHAR (known ones stay) for the
	// names, and no type is given, as a VARCHAR could have flowed into any of them.
	cols, nested, err := expandWith(parsed, d, padded, "UNKNOWN")
	if err != nil || hasStar(cols) {
		cols, _, err = expandWith(parsed, d, padded, "VARCHAR")
		if err != nil {
			return nil, err
		}
		if hasStar(cols) {
			return nil, errors.New("a * could not be expanded")
		}
		return cols, nil
	}
	if parsed.Unnest().IsA(sqlengine.KSetOperation) {
		// the annotator coerces a set operation's column types (INT64 + FLOAT64 → FLOAT64) only for a query
		// that reads it, so the types are read through SELECT * FROM (<query>)
		nested = nil
		if body, err := parsed.SQL(d.Name, nil); err == nil {
			if wrapped, err := d.ParseOne("SELECT * FROM ("+body+") AS __bruin_q", nil); err == nil {
				if wcols, q, err := expandWith(wrapped, d, padded, "UNKNOWN"); err == nil && slices.Equal(wcols, cols) {
					nested = q
				}
			}
		}
		if nested == nil {
			return cols, nil
		}
	}
	readTypes(cols, nested, d)
	return cols, nil
}

// expandWith qualifies the query with the tables' columns, giving unknown types the placeholder, and returns
// the output names (no types yet) and the qualified tree.
func expandWith(parsed *sqlengine.Expr, d *sqlengine.Dialect, tables []TableColumns, placeholder string) ([]Column, *qualified, error) {
	// Where unquoted names fold to one case (Snowflake, Postgres), the names are already in their stored form:
	// quoted, so qualify keeps them as they are ("MyId" stays MyId).
	folds := d.NormalizationStrategy == sqlengine.NormUppercase || d.NormalizationStrategy == sqlengine.NormLowercase
	schema := &rawSchema{tables: make(map[string]*sqlengine.SchemaMap, len(tables)), nested: map[string]any{}}
	for _, t := range tables {
		if t.Name == "" || len(t.Columns) == 0 {
			continue
		}
		if _, dup := schema.tables[t.Name]; dup {
			continue
		}
		cols := sqlengine.NewSchemaMapSize(len(t.Columns))
		for i, c := range t.Columns {
			if folds {
				q := true
				quoted, err := sqlengine.ToIdentifier(c, &q).SQL(d.Name, nil)
				if err != nil {
					return nil, nil, errors.Wrap(err, "quoting a column name")
				}
				c = quoted
			}
			if _, seen := cols.Get(c); !seen {
				typ := placeholder
				if i < len(t.Types) && t.Types[i] != "" {
					typ = t.Types[i]
				}
				cols.AppendNew(c, typ)
			}
		}
		schema.keys = append(schema.keys, t.Name)
		schema.tables[t.Name] = cols
	}
	nested := schemaDictToSchemaObject(alignSchemaCasing(schema, parsed))
	optimized, _, oerr := sqlengine.OptimizeForLineage(parsed, nested, d, nil, []sqlengine.OptimizerRule{sqlengine.RuleQualify})
	if oerr != nil {
		return nil, nil, errors.Wrap(oerr, "schema error")
	}

	// The leftmost branch names a set operation's columns; extractColumns alone may find another branch first.
	leftmost := optimized.Unnest()
	for leftmost.IsA(sqlengine.KSetOperation) {
		leftmost = leftmost.This().Unnest()
	}
	selected, err := extractColumns(leftmost)
	if err != nil {
		return nil, nil, err
	}
	if len(selected) == 0 {
		return nil, nil, errors.New("the query has no output columns")
	}
	cols := make([]Column, len(selected))
	for i, c := range selected {
		if c.name == "" {
			return nil, nil, errors.New("a * could not be expanded")
		}
		cols[i] = Column{Name: c.name}
	}
	return cols, &qualified{tree: optimized, schema: nested}, nil
}

type qualified struct {
	tree   *sqlengine.Expr
	schema *sqlengine.SchemaMap
}

func hasStar(cols []Column) bool {
	for _, c := range cols {
		if c.Name == "*" || strings.HasSuffix(c.Name, ".*") {
			return true
		}
	}
	return false
}

// readTypes fills each column's type from main's annotator (sqlengine.RuleAnnotateTypes) on the qualified
// query, read with lineage's extractColumns, in the dialect's own type names. A failure leaves them unknown.
func readTypes(cols []Column, q *qualified, d *sqlengine.Dialect) {
	defer func() {
		if recover() != nil {
			for i := range cols {
				cols[i].Type = ""
			}
		}
	}()
	ctx := &sqlengine.OptimizeContext{Dialect: d, Schema: sqlengine.NewMappingSchema(q.schema, nil, d, true, nil)}
	selected, err := extractColumns(sqlengine.RuleAnnotateTypes(q.tree.Copy(), ctx).Unnest())
	if err != nil {
		return
	}
	for i := 0; i < len(cols) && i < len(selected); i++ {
		cols[i].Type = typeSQL(selected[i].dataType, d)
	}
}

// typeSQL renders an annotated type in the dialect, or "" when it is missing or has an UNKNOWN part.
func typeSQL(t *sqlengine.Expr, d *sqlengine.Dialect) string {
	if t == nil {
		return ""
	}
	for n := range t.FindAll(sqlengine.KDataType) {
		if n.DTypeOf() == sqlengine.DT_UNKNOWN {
			return ""
		}
	}
	sql, err := t.SQL(d.Name, nil)
	if err != nil {
		return ""
	}
	return sql
}

// sameDepth gives shorter names (BigQuery's dataset.table next to project.dataset.table) a placeholder
// catalog, as the schema takes one nesting level; the query's short name still finds its table.
func sameDepth(tables []TableColumns) ([]TableColumns, int) {
	depth := 0
	for _, t := range tables {
		depth = max(depth, strings.Count(t.Name, ".")+1)
	}
	out := make([]TableColumns, len(tables))
	for i, t := range tables {
		out[i] = t
		if t.Name != "" {
			out[i].Name = strings.Repeat(defaultCatalog+".", depth-strings.Count(t.Name, ".")-1) + t.Name
		}
	}
	return out, depth
}

const defaultCatalog = "__bruin_default"
