package sqlparser

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// cmdLineage runs the lineage command. A missing (null) schema is an error, whose message keeps
// its historical wording ("'NoneType' object is not iterable").
func cmdLineage(c map[string]any) (any, error) {
	query := str(c["query"])
	dialect := str(c["dialect"])
	rawSchema := c["schema"]
	schema, err := toRawSchema(rawSchema)
	if err != nil {
		return nil, err
	}
	return getColumnLineage(query, schema, dialect)
}

// optimizeWithFallbacks runs rules with the schema in the query's dialect, then baseRules in the base dialect,
// then rules leniently. strictErr is the first attempt's error; err is set only when all three fail.
func optimizeWithFallbacks(parsed *sqlengine.Expr, schema *rawSchema, d *sqlengine.Dialect, rules, baseRules []sqlengine.OptimizerRule) (optimized *sqlengine.Expr, strictErr, err error) {
	nested := schemaDictToSchemaObject(alignSchemaCasing(schema, parsed))
	optimized, strictErr = sqlengine.OptimizeSafe(parsed, nested, d, rules)
	if strictErr == nil {
		return optimized, nil, nil
	}
	base, _ := getDialect("")
	optimized, err = sqlengine.OptimizeSafe(parsed, nested, base, baseRules)
	if err == nil {
		return optimized, strictErr, nil
	}
	// A column that can't be placed, such as one from an upstream asset that declares no
	// columns, keeps empty upstreams instead of failing the whole query, as in sqlglot's
	// lineage. This runs last so queries the strict passes handle keep their results.
	lenient, lerr := sqlengine.OptimizeSafeWith(parsed, nested, d, rules, map[string]any{"validate_qualify_columns": false, "allow_partial_qualification": true})
	if lerr != nil {
		return nil, strictErr, err
	}
	return lenient, strictErr, nil
}

// rawSchema is the {"table.path": {"col": "type"}} mapping Bruin passes, preserving order.
type rawSchema struct {
	keys   []string
	tables map[string]*sqlengine.SchemaMap
	// nested holds values that are not flat column maps (nested catalog/db maps).
	nested map[string]any
}

func toRawSchema(v any) (*rawSchema, error) {
	switch s := v.(type) {
	case nil:
		// a null schema is an error
		return nil, &pyError{"'NoneType' object is not iterable"}
	case Schema:
		if s == nil {
			return nil, &pyError{"'NoneType' object is not iterable"}
		}
		rs := &rawSchema{tables: make(map[string]*sqlengine.SchemaMap, len(s)), nested: map[string]any{}}
		keys := make([]string, 0, len(s))
		for k := range s {
			keys = append(keys, k)
		}
		// Take tables in sorted key order, the order a JSON-encoded Schema has, so results are
		// deterministic.
		sort.Strings(keys)
		rs.keys = keys
		for _, k := range keys {
			if s[k] == nil {
				// A nil column map stays nil (a JSON null).
				rs.tables[k] = nil
				continue
			}
			cols := sqlengine.NewSchemaMapSize(len(s[k]))
			colKeys := make([]string, 0, len(s[k]))
			for ck := range s[k] {
				colKeys = append(colKeys, ck)
			}
			sort.Strings(colKeys)
			for _, ck := range colKeys {
				cols.AppendNew(ck, s[k][ck]) // distinct map keys
			}
			rs.tables[k] = cols
		}
		return rs, nil
	case map[string]any:
		rs := &rawSchema{tables: make(map[string]*sqlengine.SchemaMap, len(s)), nested: map[string]any{}}
		keys := make([]string, 0, len(s))
		for k := range s {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		rs.keys = keys
		for _, k := range keys {
			rs.tables[k] = anyToSchemaMap(s[k])
		}
		return rs, nil
	case map[string]map[string]string:
		return toRawSchema(Schema(s))
	}
	return nil, &pyError{fmt.Sprintf("unsupported schema type %T", v)}
}

func anyToSchemaMap(v any) *sqlengine.SchemaMap {
	if v == nil {
		return nil
	}
	m := sqlengine.NewSchemaMap()
	obj, ok := v.(map[string]any)
	if !ok {
		if ms, ok := v.(map[string]string); ok {
			keys := make([]string, 0, len(ms))
			for k := range ms {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				m.Set(k, ms[k])
			}
		}
		return m
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		switch x := obj[k].(type) {
		case map[string]any:
			m.Set(k, anyToSchemaMap(x))
		default:
			m.Set(k, x)
		}
	}
	return m
}

// alignSchemaCasing returns a copy of schema that also lists each table whose name matches a
// table in parsed only case-insensitively under the query's spelling of the name.
func alignSchemaCasing(schema *rawSchema, parsed *sqlengine.Expr) *rawSchema {
	queryTables := map[string]bool{}
	var ordered []string
	for table := range parsed.FindAll(sqlengine.KTable) {
		var parts []string
		for _, p := range table.Parts() {
			parts = append(parts, p.Name())
		}
		if len(parts) > 0 {
			n := strings.Join(parts, ".")
			if !queryTables[n] {
				queryTables[n] = true
				ordered = append(ordered, n)
			}
		}
	}
	lowerToQuery := map[string]string{}
	for _, qt := range ordered {
		lowerToQuery[pyLower(qt)] = qt
	}
	out := &rawSchema{
		keys:   make([]string, 0, len(schema.keys)),
		tables: make(map[string]*sqlengine.SchemaMap, len(schema.keys)),
		nested: map[string]any{},
	}
	for _, k := range schema.keys {
		out.keys = append(out.keys, k)
		out.tables[k] = schema.tables[k]
	}
	for _, k := range schema.keys {
		if qk, ok := lowerToQuery[pyLower(k)]; ok {
			if _, exists := out.tables[qk]; !exists {
				out.keys = append(out.keys, qk)
				out.tables[qk] = schema.tables[k]
			}
		}
	}
	return out
}

// schemaDictToSchemaObject nests the dotted table paths of schema into a catalog / db / table
// SchemaMap.
func schemaDictToSchemaObject(schema *rawSchema) *sqlengine.SchemaMap {
	result := sqlengine.NewSchemaMap()
	for _, path := range schema.keys {
		current := result
		parts := strings.Split(path, ".")
		for _, part := range parts[:len(parts)-1] {
			v, ok := current.Get(part)
			if !ok {
				nm := sqlengine.NewSchemaMap()
				current.Set(part, nm)
				current = nm
				continue
			}
			nm, isMap := v.(*sqlengine.SchemaMap)
			if !isMap {
				// Nesting below a part that is not a map (a table without columns) is an error;
				// the message keeps its historical wording.
				panic(&pyError{"'str' object does not support item assignment"})
			}
			current = nm
		}
		current.Set(parts[len(parts)-1], schemaValue(schema.tables[path]))
	}
	return result
}

// schemaValue converts a table's column map to a SchemaMap value, turning a nil map into an
// untyped nil.
func schemaValue(m *sqlengine.SchemaMap) any {
	if m == nil {
		return nil
	}
	return m
}

// flatSchemaMap returns the raw {"a.b": {...}} mapping as a SchemaMap (keys are not split).
func flatSchemaMap(schema *rawSchema) *sqlengine.SchemaMap {
	m := sqlengine.NewSchemaMapSize(len(schema.keys))
	for _, k := range schema.keys {
		m.AppendNew(k, schemaValue(schema.tables[k])) // rawSchema keys are distinct
	}
	return m
}

type lineageCol struct {
	Name     string           `json:"name"`
	Upstream []UpstreamColumn `json:"upstream"`
	Type     string           `json:"type,omitempty"`
}

func lineageError(msg string) map[string]any {
	errs := []string{}
	if msg != "" {
		errs = append(errs, msg)
	}
	return map[string]any{"columns": []any{}, "non_selected_columns": []any{}, "errors": errs}
}

// getColumnLineage computes the upstream columns of each output column of query, plus the
// columns used in WHERE / JOIN / GROUP BY that are not selected. Failures are reported in the
// response's errors field rather than as an error.
func getColumnLineage(query string, schema *rawSchema, dialectName string) (out any, err error) {
	d, derr := getDialect(dialectName)
	if derr != nil {
		return lineageError("Parse error: " + derr.Error()), nil //nolint:nilerr // reported in the response's errors field
	}
	parsed, perr := d.ParseOne(query, nil)
	if perr != nil {
		return lineageError("Parse error: " + perr.Error()), nil //nolint:nilerr // reported in the response's errors field
	}
	var variables map[string]bool
	if parsed.IsA(sqlengine.KBlock) {
		variables = declaredVariables(parsed, schema)
		parsed = lastWrittenStatement(parsed, d, schema)
	}
	isMerge := parsed.IsA(sqlengine.KMerge)
	parsed, targetColumns := unwrapWrittenQuery(parsed, d, schema)
	// After unwrapping, so the columns a statement writes are never taken for variables.
	replaceVariables(parsed, variables)
	if !parsed.IsA(sqlengine.KQuery) {
		return lineageError("Failed to parse query"), nil
	}

	rules := []sqlengine.OptimizerRule{
		sqlengine.RuleQualify, sqlengine.RuleUnnestSubqueries, sqlengine.RuleMergeSubqueries, sqlengine.RuleAnnotateTypes,
	}
	optimized, strictErr, oerr := optimizeWithFallbacks(parsed, schema, d, rules, nil)
	diagnostics := []string{}
	var qualification *sqlengine.OptimizeError
	if errors.As(strictErr, &qualification) && qualification.ColumnIssue != "" {
		diagnostics = append(diagnostics, fmt.Sprintf("%s (inferred lineage is unverified): %s", qualification.ColumnIssue, strictErr))
	}
	if oerr != nil {
		return lineageError("Schema Error: " + oerr.Error()), nil //nolint:nilerr // reported in the response's errors field
	}

	cols, cerr := extractColumns(optimized)
	if cerr != nil {
		return lineageError("Failed to extract columns: " + cerr.Error()), nil //nolint:nilerr // reported in the response
	}

	recordFailure := func(stage string) {
		if r := recover(); r != nil {
			diagnostics = append(diagnostics, fmt.Sprintf(partialLineagePrefix+"%s: %v", stage, r))
		}
	}
	scope := sqlengine.BuildScope(optimized)
	// Lineage uses a MappingSchema built from the raw (flat) schema; if it can't be built, no
	// column gets lineage.
	var lineageSchema *sqlengine.MappingSchema
	schemaOK := func() (ok bool) {
		defer recordFailure("schema")
		lineageSchema = sqlengine.NewMappingSchema(flatSchemaMap(schema), nil, d, true, nil)
		return true
	}()

	// Like LineageColumn, LineageAll resolves repeated names to the first
	// projection. Keep each output's own type and position in cols below.
	var byColumn map[string]*sqlengine.LineageNode
	if schemaOK {
		_, nodes, lerr := sqlengine.LineageAll(optimized, sqlengine.LineageOptions{
			Schema: lineageSchema, Dialect: d, Scope: scope, TrimSelects: false, Copy: false,
		})
		if lerr == nil {
			byColumn = nodes
		}
	}

	// The columns a CREATE or INSERT column list names take the query's projections by position.
	outputNames := make([]string, len(cols))
	for i, col := range cols {
		outputNames[i] = col.name
		if len(targetColumns) == len(cols) && col.name != "*" {
			outputNames[i] = targetColumns[i]
		}
	}

	result := []lineageCol{}
	for i, col := range cols {
		outputName := outputNames[i]
		func() {
			defer recordFailure(outputName)
			ll := byColumn[col.name]
			if ll == nil {
				if !schemaOK {
					return
				}
				n, lerr := sqlengine.LineageColumn(col.name, optimized, sqlengine.LineageOptions{
					Schema: lineageSchema, Dialect: d, Scope: scope, TrimSelects: false, Copy: false,
				})
				if lerr != nil {
					diagnostics = append(diagnostics, fmt.Sprintf(partialLineagePrefix+"%s: %v", outputName, lerr))
					return
				}
				ll = n
			}
			type pair struct{ column, table string }
			seen := map[pair]bool{}
			var cl []pair
			for _, ds := range ll.Walk() {
				if len(ds.Downstream) != 0 {
					continue
				}
				func() {
					defer recordFailure(outputName)
					this := ds.Expression.This()
					if this.IsA(sqlengine.KLiteral) || this.IsA(sqlengine.KAnonymous) {
						return
					}
					if ds.Expression.IsA(sqlengine.KTable) {
						nameParts := strings.Split(ds.Name, ".")
						colName := strings.Trim(nameParts[len(nameParts)-1], `"`)
						p := pair{colName, mergeParts(ds.Expression)}
						if !seen[p] {
							seen[p] = true
							cl = append(cl, p)
						}
					}
				}()
			}
			sort.SliceStable(cl, func(i, j int) bool { return cl[i].table < cl[j].table })
			ups := make([]UpstreamColumn, 0, len(cl))
			for _, p := range cl {
				ups = append(ups, UpstreamColumn{Column: p.column, Table: p.table})
			}
			result = append(result, lineageCol{Name: outputName, Upstream: ups, Type: col.typ})
		}()
	}
	if isMerge {
		result = mergeSameNameColumns(result)
	}
	sort.SliceStable(result, func(i, j int) bool { return result[i].Name < result[j].Name })

	nonSelected := []lineageCol{}
	func() {
		defer recordFailure("non-selected columns")
		byName := map[string]int{}
		for _, c := range extractNonSelectedColumns(optimized) {
			idx, ok := byName[c.name]
			if !ok {
				idx = len(nonSelected)
				byName[c.name] = idx
				nonSelected = append(nonSelected, lineageCol{Name: c.name, Upstream: []UpstreamColumn{}})
			}
			nonSelected[idx].Upstream = append(nonSelected[idx].Upstream, UpstreamColumn{Column: c.name, Table: c.table})
		}
	}()

	for i := range result {
		sortUpstreamByColumnLower(result[i].Upstream)
	}
	for i := range nonSelected {
		sortUpstreamByColumnLower(nonSelected[i].Upstream)
	}

	// Columns always carry a type key (possibly ""); non-selected ones never do.
	columnsOut := make([]map[string]any, 0, len(result))
	for _, c := range result {
		columnsOut = append(columnsOut, map[string]any{"name": c.Name, "upstream": c.Upstream, "type": c.Type})
	}
	nonSelOut := make([]map[string]any, 0, len(nonSelected))
	for _, c := range nonSelected {
		nonSelOut = append(nonSelOut, map[string]any{"name": c.Name, "upstream": c.Upstream})
	}
	return map[string]any{"columns": columnsOut, "non_selected_columns": nonSelOut, "errors": diagnostics}, nil
}

// unwrapWrittenQuery returns the query a CREATE ... AS, INSERT ... SELECT or MERGE statement
// writes, and the target column each of its projections writes, normalized for d (nil when the
// projections keep their own names). Other statements are returned unchanged.
func unwrapWrittenQuery(parsed *sqlengine.Expr, d *sqlengine.Dialect, schema *rawSchema) (*sqlengine.Expr, []string) {
	if parsed.IsA(sqlengine.KMerge) {
		return mergeQuery(parsed, d, schema)
	}
	if !parsed.IsA(sqlengine.KCreate, sqlengine.KInsert) {
		return parsed, nil
	}
	query := parsed.Expression()
	if query == nil {
		return parsed, nil
	}
	query = query.UnnestSubqueryOrParen()
	if !query.IsA(sqlengine.KQuery) {
		return parsed, nil
	}
	// A WITH clause written before INSERT belongs to the INSERT; the query needs its CTEs, ahead
	// of any it defines itself.
	if with := parsed.ArgE("with_"); with != nil {
		if own := query.ArgE("with_"); own != nil {
			own.Set("expressions", append(with.Expressions(), own.Expressions()...))
		} else {
			query.Set("with_", with)
		}
	}
	var columns []string
	if target := parsed.This(); target != nil && target.IsA(sqlengine.KSchema) {
		var targets []*sqlengine.Expr
		for _, column := range target.Expressions() {
			// The list can also hold table constraints, such as PRIMARY KEY (id).
			if column.IsA(sqlengine.KColumnDef, sqlengine.KIdentifier) {
				targets = append(targets, column)
			}
		}
		columns = normalizedNames(targets, d)
		aliasRepeatedProjections(query, columns)
	}
	return query, columns
}

// aliasRepeatedProjections names each projection of query whose name another projection shares
// after the column it writes, so lineage, which traces projections by name, traces each one. A
// name the query refers to outside its projections (GROUP BY x) is left alone, as renaming it would
// leave that reference unresolved. Names compare case-insensitively, which at worst skips a rename.
func aliasRepeatedProjections(query *sqlengine.Expr, columns []string) {
	sel := query
	for sel.IsA(sqlengine.KSetOperation) {
		sel = sel.This().UnnestSubqueryOrParen()
	}
	if !sel.IsA(sqlengine.KSelect) || len(sel.Expressions()) != len(columns) {
		return
	}
	count := map[string]int{}
	isProjection := map[*sqlengine.Expr]bool{}
	for _, projection := range sel.Expressions() {
		if projection.IsStar() {
			return
		}
		count[pyLower(projection.AliasOrName())]++
		isProjection[projection] = true
	}
	for column := range sel.FindAll(sqlengine.KColumn) {
		if column.TableName() != "" || count[pyLower(column.Name())] < 2 {
			continue
		}
		inProjection := false
		for p := column; p != nil && p != sel; p = p.Parent() {
			if isProjection[p] {
				inProjection = true
				break
			}
		}
		if !inProjection {
			count[pyLower(column.Name())] = 0
		}
	}
	projections := make([]*sqlengine.Expr, len(columns))
	quoted := true
	for i, projection := range sel.Expressions() {
		projections[i] = projection
		if count[pyLower(projection.AliasOrName())] > 1 {
			projections[i] = sqlengine.AliasExpr(projection.Unalias(), columns[i], &quoted, true)
		}
	}
	sel.Set("expressions", projections)
}

// mergeQuery returns a query whose projections are the values a MERGE assigns in its UPDATE SET
// and INSERT ... VALUES clauses, read from the target joined with the source and filtered by the
// clauses' conditions, and the target column each value writes. A star action (UPDATE SET *,
// INSERT *, INSERT ALL BY NAME) writes each source column to the target column of the same name.
// A MERGE that assigns no values, has a star action over source columns that are not known, or
// inserts with BigQuery's INSERT ROW, which writes by the target's column order that the schema
// doesn't keep, is returned unchanged rather than with partial or wrong lineage.
func mergeQuery(merge *sqlengine.Expr, d *sqlengine.Dialect, schema *rawSchema) (*sqlengine.Expr, []string) {
	var targets, values, conditions []*sqlengine.Expr
	for _, when := range merge.ArgE("whens").Expressions() {
		when = when.Copy()
		then := when.ArgE("then")
		// A clause for an unmatched row sees one side only: WHEN NOT MATCHED the source row, WHEN
		// NOT MATCHED BY SOURCE the target row. Its bare columns refer to that side.
		var side *sqlengine.Expr
		if !when.ArgB("matched") {
			side = tableIdentifier(merge.ArgE("using"))
			if when.ArgB("source") {
				side = tableIdentifier(merge.This())
			}
		}
		var read []*sqlengine.Expr
		if condition := when.ArgE("condition"); condition != nil {
			read = append(read, condition)
			conditions = append(conditions, condition)
		}
		if where := then.ArgE("where"); where != nil {
			read = append(read, where.This())
			conditions = append(conditions, where.This())
		}
		if then.IsA(sqlengine.KInsert) && then.This().IsA(sqlengine.KVar) && pyLower(then.This().Name()) == "row" {
			return merge, nil
		}
		if isStarAction(then) {
			names, ok := mergeSourceColumns(merge, schema)
			if !ok {
				return merge, nil
			}
			source := tableIdentifier(merge.ArgE("using"))
			for _, name := range names {
				targets = append(targets, name.Copy())
				values = append(values, sqlengine.New(sqlengine.KColumn, "this", name.Copy(), "table", source.Copy()))
			}
		}
		switch {
		case then.IsA(sqlengine.KUpdate):
			for _, set := range then.Expressions() {
				if set.IsA(sqlengine.KEQ) && set.This().IsA(sqlengine.KColumn) {
					targets = append(targets, set.This())
					values = append(values, set.Expression())
					read = append(read, set.Expression())
				}
			}
		case then.IsA(sqlengine.KInsert):
			columns, rows := then.This(), then.Expression()
			if columns.IsA(sqlengine.KTuple, sqlengine.KSchema) && rows.IsA(sqlengine.KTuple) &&
				len(columns.Expressions()) == len(rows.Expressions()) {
				targets = append(targets, columns.Expressions()...)
				values = append(values, rows.Expressions()...)
				read = append(read, rows)
			}
		}
		if side != nil {
			for _, e := range read {
				qualifyBareColumns(e, side)
			}
		}
	}
	if len(values) == 0 {
		return merge, nil
	}
	projections := make([]*sqlengine.Expr, len(values))
	for i, value := range values {
		projections[i] = sqlengine.AliasExpr(value, fmt.Sprintf("_merge_%d", i), nil, true)
	}
	join := sqlengine.New(sqlengine.KJoin, "this", merge.ArgE("using").Copy())
	if on := merge.ArgE("on"); on != nil {
		join.Set("on", on.Copy())
	} else if using := merge.ArgL("using_cond"); len(using) > 0 {
		copies := make([]*sqlengine.Expr, len(using))
		for i, u := range using {
			copies[i] = u.Copy()
		}
		join.Set("using", copies)
	}
	query := sqlengine.New(
		sqlengine.KSelect,
		"expressions", projections,
		"from_", sqlengine.New(sqlengine.KFrom, "this", merge.This().Copy()),
		"joins", []*sqlengine.Expr{join},
	)
	// The clauses' conditions only decide which rows each one writes; they go in the WHERE so
	// their columns count as columns the MERGE reads.
	if len(conditions) > 0 {
		query.Set("where", sqlengine.New(sqlengine.KWhere, "this", sqlengine.OrExpr(conditions...)))
	}
	if with := merge.ArgE("with_"); with != nil {
		query.Set("with_", with.Copy())
	}
	return query, normalizedNames(targets, d)
}

// isStarAction reports whether a MERGE action writes whole rows by name: UPDATE SET *, INSERT * or
// INSERT ALL BY NAME.
func isStarAction(then *sqlengine.Expr) bool {
	switch {
	case then.IsA(sqlengine.KUpdate):
		expressions := then.Expressions()
		return len(expressions) == 1 && expressions[0].IsA(sqlengine.KStar)
	case then.IsA(sqlengine.KInsert):
		return then.This().IsA(sqlengine.KStar)
	}
	return false
}

// mergeSourceColumns returns the identifiers of a MERGE source's columns, spelled as the source
// names them: its alias's column list, a subquery's projections, or a table's columns in schema.
// ok is false when they are not known.
func mergeSourceColumns(merge *sqlengine.Expr, schema *rawSchema) (names []*sqlengine.Expr, ok bool) {
	using := merge.ArgE("using")
	if alias := using.ArgE("alias"); alias != nil {
		if columns := alias.ArgL("columns"); len(columns) > 0 {
			return columns, true
		}
	}
	if using.IsA(sqlengine.KSubquery) {
		query := using.This().Unnest()
		// A BY NAME set operation outputs the columns of every operand, not only the leftmost's.
		for x := query; x.IsA(sqlengine.KSetOperation); x = x.This().Unnest() {
			if x.ArgB("by_name") {
				return nil, false
			}
		}
		for _, projection := range query.Selects() {
			var name *sqlengine.Expr
			switch {
			case projection.IsA(sqlengine.KAlias):
				name = projection.ArgE("alias")
			case projection.IsA(sqlengine.KColumn):
				name = projection.This()
			}
			if !name.IsA(sqlengine.KIdentifier) {
				return nil, false
			}
			names = append(names, name)
		}
		return names, len(names) > 0
	}
	if !using.IsA(sqlengine.KTable) {
		return nil, false
	}
	var parts []string
	for _, part := range using.Parts() {
		parts = append(parts, part.Name())
	}
	table := pyLower(strings.Join(parts, "."))
	for _, key := range schema.keys {
		if pyLower(key) == table && schema.tables[key] != nil {
			for _, column := range schema.tables[key].Keys() {
				names = append(names, sqlengine.ToIdentifier(column, nil))
			}
			return names, len(names) > 0
		}
	}
	return nil, false
}

// tableIdentifier returns the identifier a MERGE's target or source is referred to by: its alias,
// or the table's own name.
func tableIdentifier(table *sqlengine.Expr) *sqlengine.Expr {
	if alias := table.ArgE("alias"); alias != nil && alias.This() != nil {
		return alias.This()
	}
	return table.This()
}

// qualifyBareColumns points the columns in e that name no table at table, leaving those of
// queries nested in e to their own sources.
func qualifyBareColumns(e, table *sqlengine.Expr) {
	for column := range e.FindAll(sqlengine.KColumn) {
		if column.TableName() == "" && column.FindAncestor(sqlengine.KSelect) == nil {
			column.Set("table", table.Copy())
		}
	}
}

// declaredVariables returns the lowercased names of the variables a script's DECLARE statements
// declare (BigQuery's DECLARE x, y INT64), leaving out names a table in schema has a column of:
// BigQuery resolves such a name to the column.
func declaredVariables(block *sqlengine.Expr, schema *rawSchema) map[string]bool {
	columns := map[string]bool{}
	for _, table := range schema.tables {
		if table == nil {
			continue
		}
		for _, name := range table.Keys() {
			columns[pyLower(name)] = true
		}
	}
	names := map[string]bool{}
	for _, statement := range block.Expressions() {
		if statement == nil || !statement.IsA(sqlengine.KDeclare) {
			continue
		}
		for _, item := range statement.Expressions() {
			for _, name := range item.ArgL("this") {
				if !columns[pyLower(name.Name())] {
					names[pyLower(name.Name())] = true
				}
			}
		}
	}
	return names
}

// replaceVariables turns the bare columns of query that name a declared variable into variables,
// so they are not looked up as table columns.
func replaceVariables(query *sqlengine.Expr, variables map[string]bool) {
	if len(variables) == 0 {
		return
	}
	var found []*sqlengine.Expr
	for column := range query.FindAll(sqlengine.KColumn) {
		if column.TableName() == "" && variables[pyLower(column.Name())] {
			found = append(found, column)
		}
	}
	for _, column := range found {
		column.Replace(sqlengine.VarExpr(column.Name()))
	}
}

// lastWrittenStatement returns the last statement of a script that is a query or writes one, or
// block when none does. In a script the asset's output is usually what its last such statement
// writes.
func lastWrittenStatement(block *sqlengine.Expr, d *sqlengine.Dialect, schema *rawSchema) *sqlengine.Expr {
	statements := block.Expressions()
	for i := len(statements) - 1; i >= 0; i-- {
		if statements[i] == nil {
			continue
		}
		// unwrapWrittenQuery edits the statement it unwraps, so probe a copy.
		if query, _ := unwrapWrittenQuery(statements[i].Copy(), d, schema); query.IsA(sqlengine.KQuery) {
			return statements[i]
		}
	}
	return block
}

// normalizedNames returns the names of columns (identifiers or columns) normalized for d.
func normalizedNames(columns []*sqlengine.Expr, d *sqlengine.Dialect) []string {
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = sqlengine.NormalizeIdentifiers(column.Copy(), d).Name()
	}
	return names
}

// mergeSameNameColumns combines the output columns of a MERGE that write the same target column
// from several clauses, keeping the first type and every distinct upstream.
func mergeSameNameColumns(cols []lineageCol) []lineageCol {
	index := map[string]int{}
	out := cols[:0]
	for _, c := range cols {
		i, ok := index[c.Name]
		if !ok {
			index[c.Name] = len(out)
			out = append(out, c)
			continue
		}
		for _, u := range c.Upstream {
			if !containsUpstream(out[i].Upstream, u) {
				out[i].Upstream = append(out[i].Upstream, u)
			}
		}
		sort.SliceStable(out[i].Upstream, func(a, b int) bool { return out[i].Upstream[a].Table < out[i].Upstream[b].Table })
	}
	return out
}

func containsUpstream(ups []UpstreamColumn, u UpstreamColumn) bool {
	for _, x := range ups {
		if x == u {
			return true
		}
	}
	return false
}

func sortUpstreamByColumnLower(u []UpstreamColumn) {
	sort.SliceStable(u, func(i, j int) bool { return pyLower(u[i].Column) < pyLower(u[j].Column) })
}

type selectedCol struct {
	name, typ string
}

// extractColumns returns the name and type of each projection of the first SELECT in parsed.
func extractColumns(parsed *sqlengine.Expr) (cols []selectedCol, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	found := parsed.Find(sqlengine.KSelect)
	if found == nil {
		return nil, nil
	}
	for _, e := range found.Expressions() {
		if e.IsA(sqlengine.KCTE) {
			continue
		}
		cols = append(cols, selectedCol{name: e.AliasOrName(), typ: typeString(e.Type())})
	}
	return cols, nil
}

// typeString renders an annotated type as SQL, or "None" when there is none.
func typeString(t *sqlengine.Expr) string {
	if t == nil {
		return "None"
	}
	return sqlengine.ExprString(t)
}

type tableCol struct{ name, table string }

// extractNonSelectedColumns returns the distinct table columns referenced in WHERE, JOIN and
// GROUP BY clauses, with table aliases resolved, sorted by name and table.
func extractNonSelectedColumns(parsed *sqlengine.Expr) []tableCol {
	tables := extractTables(parsed)
	tableAlias := map[string]string{}
	for _, t := range tables {
		if a := t.Alias(); a != "" {
			tableAlias[a] = mergeParts(t)
		}
	}
	tableNames := map[string]bool{}
	for _, t := range tables {
		tableNames[mergeParts(t)] = true
	}
	seen := map[tableCol]bool{}
	var cols []tableCol
	for _, kind := range []sqlengine.Kind{sqlengine.KWhere, sqlengine.KJoin, sqlengine.KGroup} {
		for scope := range parsed.FindAll(kind) {
			for expr := range sqlengine.FindAllInScope(scope, sqlengine.KColumn) {
				tableName := expr.TableName()
				if a, ok := tableAlias[tableName]; ok {
					tableName = a
				}
				if tableNames[tableName] {
					c := tableCol{expr.Name(), tableName}
					if !seen[c] {
						seen[c] = true
						cols = append(cols, c)
					}
				}
			}
		}
	}
	sort.SliceStable(cols, func(i, j int) bool { return cols[i].name+cols[i].table < cols[j].name+cols[j].table })
	return cols
}

func pyLower(s string) string { return sqlengine.PyLower(s) }
