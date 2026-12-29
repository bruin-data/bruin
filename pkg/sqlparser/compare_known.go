package sqlparser

import (
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// KnownTables is what the caller knows about the tables that two versions of a query read.
type KnownTables struct {
	// Declared holds columns that may not be all a table has, so they only help to name what changes.
	Declared Schema
	// Complete holds the tables whose every column is known, in order. The comparison relies on them.
	Complete []TableColumns
}

// changedTable is what a table that differs between the versions is called in the new one.
func changedTable(name string) string { return name + " (changed)" }

// betweenVersions returns what is known about the tables once applyUpstreams has put the changes in upstreams into the queries.
func (k KnownTables) betweenVersions(upstreams map[string]*QueryComparison) KnownTables {
	if len(upstreams) == 0 {
		return k
	}
	k.Complete = slices.DeleteFunc(slices.Clone(k.Complete), func(t TableColumns) bool {
		for name := range upstreams {
			if SameTable(t.Name, name) {
				return true
			}
		}
		return false
	})
	for name, change := range upstreams {
		// The queries themselves list the columns of a table whose changes are limited to some.
		if change.RowsChanged && change.ordered && !change.limited() {
			k.Complete = append(k.Complete, TableColumns{Name: name, Columns: change.oldColumns}, TableColumns{Name: changedTable(name), Columns: change.newColumns})
		}
	}
	return k
}

// completeTable returns the one entry of tables that t can stand for. Its columns get the names they have in a
// normalized query.
func completeTable(t *sqlengine.Expr, tables []TableColumns, d *sqlengine.Dialect) (TableColumns, bool) {
	read := strings.TrimLeft(fullTableName(t), ".")
	read = strings.ReplaceAll(read, noQualifier+".", "")
	var found *TableColumns
	for i := range tables {
		if strings.Contains(read, "*") || len(tables[i].Columns) == 0 || !SameTable(read, tables[i].Name) {
			continue
		}
		if found != nil {
			return TableColumns{}, false
		}
		found = &tables[i]
	}
	if found == nil {
		return TableColumns{}, false
	}
	out := TableColumns{Name: found.Name, Types: found.Types, Columns: slices.Clone(found.Columns)}
	// Where unquoted names fold to one case, the names are already as the database stores them.
	if d.NormalizationStrategy != sqlengine.NormUppercase && d.NormalizationStrategy != sqlengine.NormLowercase {
		quoted := true
		for i, c := range out.Columns {
			out.Columns[i] = d.NormalizeIdentifier(sqlengine.ToIdentifier(c, &quoted)).Name()
		}
	}
	return out, true
}

// listColumns replaces every table whose columns are all known with a subquery that lists them. Everything that
// holds for a subquery's columns then holds for the table's: a * has an order, and a name has one meaning. A
// column that the query reads and the list lacks makes the comparison fail, as the list is out of date.
func listColumns(query *sqlengine.Expr, known *comparedColumns, d *sqlengine.Dialect) {
	if len(known.complete) == 0 {
		return
	}
	for _, t := range query.FindAllList(sqlengine.KTable) {
		if !t.This().IsA(sqlengine.KIdentifier) || t.Parent() == nil {
			continue
		}
		table, ok := completeTable(t, known.complete, d)
		if !ok {
			continue
		}
		quoted := true
		selects := make([]*sqlengine.Expr, 0, len(table.Columns))
		for _, name := range table.Columns {
			column := sqlengine.ColumnExpr(sqlengine.ToIdentifier(name, &quoted), nil, nil, nil, nil, nil, false)
			selects = append(selects, sqlengine.AliasExpr(column, sqlengine.ToIdentifier(name, &quoted), nil, false))
		}
		if sub := subqueryInstead(t, selectFrom(t, selects)); sub != nil {
			t.Replace(sub)
		}
	}
}

// listedInBoth returns the tables that can be replaced with a list of their columns wherever either query reads
// them, so that the two stay comparable.
func listedInBoth(oldQuery, newQuery *sqlengine.Expr, tables []TableColumns, d *sqlengine.Dialect) []TableColumns {
	tables = slices.Clone(tables)
	if len(tables) == 0 {
		return tables
	}
	for _, query := range []*sqlengine.Expr{oldQuery, newQuery} {
		query = sqlengine.NormalizeIdentifiers(query.Copy(), d)
		var pseudo []string // such as BigQuery's _TABLE_SUFFIX, which no list holds
		for _, c := range query.FindAllList(sqlengine.KColumn) {
			if strings.HasPrefix(c.Name(), "_") {
				pseudo = append(pseudo, c.Name())
			}
		}
		for _, t := range query.FindAllList(sqlengine.KTable) {
			if !t.This().IsA(sqlengine.KIdentifier) {
				continue
			}
			table, ok := completeTable(t, tables, d)
			if ok && (namesTableInFull(query, t) || slices.ContainsFunc(pseudo, func(p string) bool { return !slices.Contains(table.Columns, p) })) {
				tables = slices.DeleteFunc(tables, func(x TableColumns) bool { return x.Name == table.Name })
			}
		}
	}
	return tables
}

// selectFrom returns SELECT <selects> FROM <t>, with nothing of t but its name.
func selectFrom(t *sqlengine.Expr, selects []*sqlengine.Expr) *sqlengine.Expr {
	table := sqlengine.New(sqlengine.KTable)
	for _, key := range []string{"this", "db", "catalog"} {
		if part := t.ArgE(key); part != nil {
			table.Set(key, part.Copy())
		}
	}
	return sqlengine.New(sqlengine.KSelect, "expressions", selects, "from_", sqlengine.New(sqlengine.KFrom, "this", table))
}

// valueType is the part of a type that says which columns a * over a struct returns. A nil one is unknown.
type valueType struct {
	names  []string // the fields of a struct
	fields []*valueType
	of     *valueType // what an array holds
}

func (t *valueType) field(name string) *valueType {
	if t == nil {
		return nil
	}
	if i := slices.IndexFunc(t.names, func(n string) bool { return strings.EqualFold(n, name) }); i >= 0 {
		return t.fields[i]
	}
	return nil
}

func (t *valueType) item() *valueType {
	if t == nil {
		return nil
	}
	return t.of
}

// shared returns what t and o have in common, or nil if they are not structs with the same fields.
func (t *valueType) shared(o *valueType) *valueType {
	if t == nil || o == nil || !slices.Equal(t.names, o.names) {
		return nil
	}
	out := &valueType{names: t.names, of: t.of.shared(o.of)}
	for i := range t.fields {
		out.fields = append(out.fields, t.fields[i].shared(o.fields[i]))
	}
	return out
}

func (x *starExpander) parseType(sql string) *valueType {
	if sql == "" {
		return nil
	}
	cast, err := x.d.ParseOne("SELECT CAST(NULL AS "+sql+")", nil)
	if err != nil {
		return nil
	}
	return x.dataType(cast.Find(sqlengine.KDataType))
}

func (x *starExpander) dataType(t *sqlengine.Expr) *valueType {
	out := &valueType{}
	for _, e := range t.Expressions() {
		switch {
		case e.IsA(sqlengine.KColumnDef):
			out.names = append(out.names, x.d.NormalizeIdentifier(e.This().Copy()).Name())
			out.fields = append(out.fields, x.dataType(e.ArgE("kind")))
		case e.IsA(sqlengine.KDataType):
			out.of = x.dataType(e)
		}
	}
	return out
}

// maxTypeDepth bounds how many queries typeOf looks through.
const maxTypeDepth = 30

// typeOf returns the type of e, an expression of sel, as far as the query and the known tables tell it.
func (x *starExpander) typeOf(e, sel *sqlengine.Expr, depth int) *valueType {
	if e == nil || sel == nil || depth > maxTypeDepth {
		return nil
	}
	depth++
	switch {
	case e.IsA(sqlengine.KAlias, sqlengine.KParen, sqlengine.KAnyValue, sqlengine.KLimit, sqlengine.KOrder,
		sqlengine.KIgnoreNulls, sqlengine.KRespectNulls):
		return x.typeOf(e.This(), sel, depth)
	case e.IsA(sqlengine.KCoalesce):
		return x.commonType(append([]*sqlengine.Expr{e.This()}, e.Expressions()...), sel, depth)
	case e.IsA(sqlengine.KIf):
		return x.commonType([]*sqlengine.Expr{e.ArgE("true"), e.ArgE("false")}, sel, depth)
	case e.IsA(sqlengine.KCase):
		values := []*sqlengine.Expr{e.ArgE("default")}
		for _, branch := range e.ArgL("ifs") {
			values = append(values, branch.ArgE("true"))
		}
		return x.commonType(values, sel, depth)
	case e.IsA(sqlengine.KArrayAgg):
		return &valueType{of: x.typeOf(e.This(), sel, depth)}
	case e.IsA(sqlengine.KBracket):
		return x.typeOf(e.This(), sel, depth).item()
	case e.IsA(sqlengine.KDot):
		if e.Expression().IsA(sqlengine.KIdentifier) {
			return x.typeOf(e.This(), sel, depth).field(e.Expression().Name())
		}
	case e.IsA(sqlengine.KStruct):
		out := &valueType{}
		for _, item := range e.Expressions() {
			name, value := item.AliasOrName(), item
			if item.IsA(sqlengine.KPropertyEQ) {
				name, value = item.This().Name(), item.Expression()
			} else if !item.IsA(sqlengine.KColumn, sqlengine.KAlias) || item.IsStar() {
				return nil
			}
			out.names = append(out.names, name)
			out.fields = append(out.fields, x.typeOf(value, sel, depth))
		}
		return out
	case e.IsA(sqlengine.KArray) && len(e.Expressions()) == 1 && e.Expressions()[0].UnnestSubqueryOrParen().IsA(sqlengine.KSelect):
		return &valueType{of: x.rowType(e.Expressions()[0].UnnestSubqueryOrParen(), depth)}
	case e.IsA(sqlengine.KColumn) && !e.IsStar():
		parts := e.Parts()
		names := make([]string, 0, len(parts))
		for _, p := range parts {
			names = append(names, p.Name())
		}
		return x.typeOfName(names, sel, depth)
	}
	return nil
}

// commonType returns what is known of the type of all values, leaving out those that are missing or NULL.
func (x *starExpander) commonType(values []*sqlengine.Expr, sel *sqlengine.Expr, depth int) (common *valueType) {
	values = slices.DeleteFunc(values, func(v *sqlengine.Expr) bool { return v == nil || v.IsA(sqlengine.KNull) })
	for i, value := range values {
		t := x.typeOf(value, sel, depth)
		if i > 0 {
			t = t.shared(common)
		}
		common = t
	}
	return common
}

// rowType returns the type of what SELECT AS STRUCT, or a SELECT of one value, returns.
func (x *starExpander) rowType(query *sqlengine.Expr, depth int) *valueType {
	selects := query.Selects()
	if query.KindText() != "STRUCT" {
		if len(selects) != 1 || query.ArgB("kind") {
			return nil
		}
		return x.typeOf(selects[0], query, depth)
	}
	x.query(query)
	out := &valueType{}
	for _, s := range query.Selects() {
		if s.IsStar() || s.AliasOrName() == "" || x.traits[s].loose {
			return nil
		}
		out.names = append(out.names, s.AliasOrName())
		out.fields = append(out.fields, x.typeOf(s, query, depth))
	}
	return out
}

// typeOfName returns the type of a dotted name: [alias.]column[.field...], or an alias that stands for its row.
func (x *starExpander) typeOfName(names []string, sel *sqlengine.Expr, depth int) *valueType {
	for s := sel; s != nil; s, _ = outerSelect(s, x.d) {
		sources := selectSources(s)
		for _, src := range sources {
			if src.alias == "" || !strings.EqualFold(src.alias, names[0]) || src.node.IsA(sqlengine.KUnnest) {
				continue
			}
			if len(names) == 1 {
				if !src.derived || src.open || slices.ContainsFunc(sources, func(o *querySource) bool { return o.open || o.has(names[0]) }) {
					return nil // or a column has the same name
				}
				row := &valueType{}
				for _, c := range src.columns {
					row.names = append(row.names, c)
					row.fields = append(row.fields, x.columnType(src, c, s, depth))
				}
				return row
			}
			return fieldType(x.columnType(src, names[1], s, depth), names[2:])
		}
		if len(sources) == 1 && sources[0].node.IsA(sqlengine.KTable) {
			return fieldType(x.columnType(sources[0], names[0], s, depth), names[1:])
		}
		open := false
		for _, src := range sources {
			if src.node.IsA(sqlengine.KUnnest) && x.d.Name == dialectBigQuery {
				if slices.ContainsFunc(src.node.AliasColumnNames(), func(n string) bool { return strings.EqualFold(n, names[0]) }) {
					return fieldType(x.columnType(src, names[0], s, depth), names[1:])
				}
				continue
			}
			if src.has(names[0]) {
				return fieldType(x.columnType(src, names[0], s, depth), names[1:])
			}
			open = open || src.open
		}
		if open {
			return nil
		}
	}
	return nil
}

func fieldType(t *valueType, path []string) *valueType {
	for _, name := range path {
		t = t.field(name)
	}
	return t
}

// columnType returns the type of a column of src, a source of sel.
func (x *starExpander) columnType(src *querySource, name string, sel *sqlengine.Expr, depth int) *valueType {
	switch {
	case src.node.IsA(sqlengine.KUnnest):
		if len(src.node.Expressions()) != 1 {
			return nil
		}
		return x.typeOf(src.node.Expressions()[0], sel, depth).item()
	case src.derived && len(src.node.AliasColumnNames()) == 0 && len(src.node.ArgL("pivots")) == 0:
		operands, byPosition := setOperands(src.node)
		i := slices.IndexFunc(src.columns, func(c string) bool { return strings.EqualFold(c, name) })
		if !byPosition || i < 0 || src.open {
			return nil
		}
		var out *valueType
		for n, o := range operands {
			if i >= len(o.Selects()) {
				return nil
			}
			t := x.typeOf(o.Selects()[i], o, depth)
			if n > 0 {
				t = t.shared(out)
			}
			out = t
		}
		return out
	case src.node.IsA(sqlengine.KTable) && src.node.This().IsA(sqlengine.KIdentifier):
		table, ok := completeTable(src.node, x.known.complete, x.d)
		if !ok {
			return nil
		}
		if i := slices.Index(table.Columns, name); i >= 0 && i < len(table.Types) {
			return x.parseType(table.Types[i])
		}
	}
	return nil
}
