package sqlparser

import (
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

type TableColumns struct {
	Name    string
	Columns []string
}

// ExpandColumnNames returns the query's output names with each * expanded from tables, in table order.
// Only the lineage steps names need: parse, schema, qualify (expands *), read the final SELECT; order is kept.
func ExpandColumnNames(query, dialectName string, tables []TableColumns) (names []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			names, err = nil, errors.Errorf("expanding columns: %v", r)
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

	schema := &rawSchema{tables: make(map[string]*sqlengine.SchemaMap, len(tables)), nested: map[string]any{}}
	for _, t := range tables {
		if t.Name == "" || len(t.Columns) == 0 {
			continue
		}
		if _, dup := schema.tables[t.Name]; dup {
			continue
		}
		cols := sqlengine.NewSchemaMapSize(len(t.Columns))
		for _, c := range t.Columns {
			if _, seen := cols.Get(c); !seen {
				cols.AppendNew(c, "")
			}
		}
		schema.keys = append(schema.keys, t.Name)
		schema.tables[t.Name] = cols
	}
	nested := schemaDictToSchemaObject(alignSchemaCasing(schema, parsed))

	rules := []sqlengine.OptimizerRule{sqlengine.RuleQualify}
	optimized, oerr := sqlengine.OptimizeSafe(parsed, nested, d, rules)
	if oerr != nil {
		base, _ := getDialect("")
		optimized, oerr = sqlengine.OptimizeSafe(parsed, nested, base, rules)
	}
	if oerr != nil {
		lenient, lerr := sqlengine.OptimizeSafeWith(parsed, nested, d, rules, map[string]any{"validate_qualify_columns": false, "allow_partial_qualification": true})
		if lerr != nil {
			return nil, errors.Wrap(oerr, "schema error")
		}
		optimized = lenient
	}

	cols, err := extractColumns(optimized)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, errors.New("the query has no output columns")
	}
	names = make([]string, 0, len(cols))
	for _, c := range cols {
		if c.name == "" || c.name == "*" || strings.HasSuffix(c.name, ".*") {
			return nil, errors.New("a * could not be expanded")
		}
		names = append(names, c.name)
	}
	return names, nil
}
