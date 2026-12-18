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

	// Where unquoted names fold to one case (Snowflake, Postgres), the names are already in their stored form:
	// quoted, so qualify keeps them as they are ("MyId" stays MyId).
	folds := d.NormalizationStrategy == sqlengine.NormUppercase || d.NormalizationStrategy == sqlengine.NormLowercase
	schema := &rawSchema{tables: make(map[string]*sqlengine.SchemaMap, len(tables)), nested: map[string]any{}}
	padded, depth := sameDepth(tables)
	if depth == 3 {
		// the query's dataset.table gets the same placeholder project, or it matches every project's table
		for tbl := range parsed.FindAll(sqlengine.KTable) {
			if tbl.Text("db") != "" && tbl.Text("catalog") == "" {
				tbl.Set("catalog", sqlengine.ToIdentifier(defaultCatalog, nil))
			}
		}
	}
	for _, t := range padded {
		if t.Name == "" || len(t.Columns) == 0 {
			continue
		}
		if _, dup := schema.tables[t.Name]; dup {
			continue
		}
		cols := sqlengine.NewSchemaMapSize(len(t.Columns))
		for _, c := range t.Columns {
			if folds {
				q := true
				quoted, err := sqlengine.ToIdentifier(c, &q).SQL(d.Name, nil)
				if err != nil {
					return nil, errors.Wrap(err, "quoting a column name")
				}
				c = quoted
			}
			if _, seen := cols.Get(c); !seen {
				// only names are known; BigQuery fails to parse an empty type, and an UNKNOWN field
				// leaves a STRUCT built from it untyped, so its `.*` can't expand
				cols.AppendNew(c, "VARCHAR")
			}
		}
		schema.keys = append(schema.keys, t.Name)
		schema.tables[t.Name] = cols
	}
	nested := schemaDictToSchemaObject(alignSchemaCasing(schema, parsed))
	optimized, _, oerr := sqlengine.OptimizeForLineage(parsed, nested, d, nil, []sqlengine.OptimizerRule{sqlengine.RuleQualify})
	if oerr != nil {
		return nil, errors.Wrap(oerr, "schema error")
	}

	// The leftmost branch names a set operation's columns; extractColumns alone may find another branch first.
	leftmost := optimized.Unnest()
	for leftmost.IsA(sqlengine.KSetOperation) {
		leftmost = leftmost.This().Unnest()
	}
	cols, err := extractColumns(leftmost)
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
