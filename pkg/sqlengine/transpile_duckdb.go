package sqlengine

import (
	"fmt"
	"strconv"
)

// normalizeForDuckDBTranspile adjusts source-dialect AST constructs whose
// semantics would otherwise silently change when executed in DuckDB.
func normalizeForDuckDBTranspile(stmt *Expr, src *Dialect, strict bool) (*Expr, error) {
	// Mark non-literal brackets in 1-based dialects before AnnotateTypes runs:
	// the parser only subtracted 1 from constant integer subscripts, so column
	// subscripts are still 1-based and must not be shifted again by DuckDB.
	if src.S.INDEX_OFFSET == 1 {
		for e := range stmt.DFS(nil) {
			if e.IsA(KBracket) && !e.ArgB("json_access") && e.Arg("offset") == nil && len(e.Expressions()) == 1 {
				if idx := e.Expressions()[0]; idx != nil && !idx.IsA(KSlice) && !isConstIntExpr(idx) {
					e.Set("offset", 1)
				}
			}
		}
	}

	// Annotate expression types once (resolving unqualified CTE/subquery columns)
	// so integer division, array subscript shifting, DATE_TRUNC, and truncating
	// casts reuse the engine's canonical TypeAnnotator instead of re-implementing it.
	AnnotateTypes(stmt, AnnotateOptions{Dialect: src, ResolveUnqualified: true})

	n := &duckDBBridge{
		src:       src,
		strict:    strict,
		bqDecimal: buildDefaultDecimalType(38, 9),
	}

	if src.Name == "bigquery" {
		for sel := range stmt.DFS(nil) {
			if sel.IsA(KSelect) {
				n.rewriteBigQueryUnnests(sel)
			}
		}
	}

	out := transformBottomUp(stmt, n.transform)
	if n.firstErr != nil {
		return nil, n.firstErr
	}
	// Clear transient TypeAnnotator tags before generation so the target
	// generator behaves identically to standard AST transpilation (for example,
	// avoiding spurious warnings like EXTRACT from TIMESTAMPTZ).
	for node := range out.DFS(nil) {
		node.SetType(nil)
	}
	parenthesizeBitwiseOperands(out, src)
	return out, nil
}

// transformBottomUp transforms children before parents so replacing a node
// never skips transforming its operands (e.g. 9 / 2 / 2 or COUNTIF(a / 2 > 0)).
func transformBottomUp(e *Expr, fn func(*Expr) *Expr) *Expr {
	if e == nil {
		return nil
	}
	for i := range len(e.args) {
		k := e.args[i].key
		switch v := e.args[i].val.(type) {
		case *Expr:
			if nv := transformBottomUp(v, fn); nv != v {
				e.Set(k, nv)
			}
		case []*Expr:
			for j, item := range v {
				if nv := transformBottomUp(item, fn); nv != item {
					e.SetIndex(k, nv, j, true)
				}
			}
		}
	}
	return fn(e)
}

type duckDBBridge struct {
	src         *Dialect
	strict      bool
	bqDecimal   func(*Expr) *Expr
	unnestCount int
	firstErr    error
}

func (n *duckDBBridge) failf(format string, args ...any) {
	if n.firstErr == nil {
		n.firstErr = fmt.Errorf(format, args...)
	}
}

func (n *duckDBBridge) transform(e *Expr) *Expr {
	if e == nil || n.firstErr != nil {
		return e
	}

	switch {
	case n.src.Name == "bigquery" && e.IsA(KDataType) && e.IsTypeOf(DT_DECIMAL) && len(e.Expressions()) == 0:
		// BigQuery NUMERIC is DECIMAL(38, 9); DuckDB bare DECIMAL is (18, 3).
		return n.bqDecimal(e)
	case (n.src.Name == "tsql" || n.src.Name == "fabric") && e.IsA(KDataType) && e.IsTypeOf(DT_FLOAT):
		// SQL Server FLOAT is FLOAT(53) (DOUBLE); FLOAT(1..24) is 4-byte REAL.
		if prec, ok := dataTypePrecision(e); ok && prec <= 24 {
			return NewDataType(DT_FLOAT)
		}
		return NewDataType(DT_DOUBLE)
	case n.src.Name == "clickhouse" && e.IsA(KDataType) && e.IsTypeOf(DT_LOWCARDINALITY, DT_DATETIME, DT_DATETIME64):
		if out := n.clickHouseDataType(e); out != nil {
			return out
		}
	case n.src.Name == "bigquery" && e.IsA(KDateTrunc):
		if out := n.normalizeBigQueryDateTrunc(e); out != nil {
			return out
		}
	case n.src.Name == "bigquery" && e.IsA(KRegexpExtract) && e.This() != nil:
		// BigQuery REGEXP_EXTRACT returns NULL on no match; DuckDB returns ''.
		if occ := e.ArgE("occurrence"); occ == nil || (occ.IsInt() && occ.ThisS() == "1") {
			all := e.Copy()
			all.kind = KRegexpExtractAll
			all.Set("occurrence", nil)
			return New(KAnonymous, "this", "ARRAY_EXTRACT", "expressions", []*Expr{all, LiteralInt(1)})
		}
	case n.src.Name == "bigquery" && e.IsA(KArrayAgg, KGroupConcat) && e.This().IsA(KLimit) && e.This().This() != nil:
		return rewriteBigQueryAggLimit(e)
	case (isSparkFamily(n.src.Name) || n.src.Name == "clickhouse") && e.Is(KQuantile) && e.This() != nil && e.ArgE("quantile") != nil:
		// Spark PERCENTILE and ClickHouse quantile/median interpolate; DuckDB QUANTILE is discrete.
		out := New(KAnonymous, "this", "QUANTILE_CONT", "expressions", []*Expr{e.This(), e.ArgE("quantile")})
		out.SetTypeD(DT_DOUBLE)
		return out
	case (n.src.Name == "bigquery" || n.src.Name == "clickhouse") && e.IsA(KCountIf) && e.This() != nil && !e.This().IsA(KDistinct):
		// BigQuery COUNTIF and ClickHouse countIf return 0 on empty inputs; DuckDB COUNT_IF returns NULL.
		return New(KFilter,
			"this", New(KCount, "this", New(KStar)),
			"expression", New(KWhere, "this", e.This().Copy()))
	case (n.src.Name == "tsql" || n.src.Name == "fabric") && e.IsA(KLength) && e.This() != nil:
		// T-SQL LEN excludes trailing spaces; DuckDB LENGTH includes them.
		return New(KLength, "this", New(KTrim,
			"this", e.This().Copy(),
			"expression", LiteralString(" "),
			"position", "TRAILING"))
	case n.src.Name == "bigquery" && e.IsA(KSubstring) && e.This() != nil && e.ArgE("start") != nil:
		return rewriteBigQuerySubstring(e)
	case e.IsA(KBracket) && !e.ArgB("json_access") && len(e.Expressions()) == 1:
		return n.normalizeBracket(e)
	case e.IsA(KDiv) && e.Left() != nil && e.Right() != nil:
		return n.normalizeDiv(e)
	case e.IsA(KIntDiv, KMod) && e.Right() != nil && !n.src.S.SAFE_DIVISION:
		e.Set("expression", n.divisor(e, e.Right()))
		return e
	case truncatesFractionalToInt(n.src.Name) && e.IsA(KCast, KTryCast, KConvert):
		return rewriteTruncatingIntCast(e)
	case e.IsA(KExtract) && e.This() != nil && e.Expression() != nil:
		if out := n.normalizeExtract(e); out != nil {
			return out
		}
	case e.IsA(KDayOfWeek) && (n.src.Name == "tsql" || n.src.Name == "fabric"):
		// DATEPART(weekday) depends on the session's DATEFIRST setting.
		if n.strict {
			n.failf("unsupported expression: %s DATEPART(week/weekday) depends on DATEFIRST (Sunday by default) and cannot be faithfully represented in DuckDB", n.src.Name)
		}
	case e.IsA(KAnonymous) && weekdayStartsMondayAtZero(n.src.Name) && pyUpper(e.Name()) == "WEEKDAY" && len(e.Expressions()) == 1:
		isoDow := New(KDayOfWeekIso, "this", New(KTsOrDsToDate, "this", e.Expressions()[0]))
		return New(KParen, "this", New(KSub, "this", isoDow, "expression", LiteralInt(1)))
	case e.IsA(KWeek) && e.This() != nil && isMySQLFamily(n.src.Name):
		if mode := e.ArgE("mode"); mode != nil && mode.IsInt() && mode.ThisS() == "3" {
			e.Set("mode", nil)
		} else if n.strict {
			n.failf("unsupported expression: %s WEEK() without mode 3 numbers weeks differently from DuckDB's ISO week; use WEEKOFYEAR() or WEEK(d, 3)", n.src.Name)
		}
	case e.IsA(KAnonymous) && isMySQLFamily(n.src.Name) && pyUpper(e.Name()) == "YEARWEEK" && len(e.Expressions()) >= 1:
		if args := e.Expressions(); len(args) == 2 && args[1].IsInt() && args[1].ThisS() == "3" {
			return New(KAnonymous, "this", "YEARWEEK", "expressions", []*Expr{New(KTsOrDsToDate, "this", args[0])})
		}
		if n.strict {
			n.failf("unsupported expression: %s YEARWEEK() without mode 3 numbers weeks differently from DuckDB's ISO week; use YEARWEEK(d, 3)", n.src.Name)
		}
	case (n.src.Name == "tsql" || n.src.Name == "fabric") && e.IsA(KDateDiff) && isTSQLWeekUnit(unitName(e.ArgE("unit"))):
		if n.strict {
			n.failf("unsupported expression: %s DATEDIFF(week) counts week boundaries starting on Sunday, whereas DuckDB weeks start on Monday", n.src.Name)
		}
	case (n.src.Name == "tsql" || n.src.Name == "fabric") && e.IsA(KDateTrunc, KTimestampTrunc) && isTSQLWeekUnit(unitName(e.ArgE("unit"))):
		if n.strict {
			n.failf("unsupported expression: %s DATETRUNC(week) depends on DATEFIRST (Sunday by default) and cannot be faithfully represented in DuckDB", n.src.Name)
		}
	}

	return e
}

func (n *duckDBBridge) normalizeBracket(e *Expr) *Expr {
	idx := e.Expressions()[0]
	if idx == nil || idx.IsA(KSlice) {
		return e
	}
	// BigQuery array subscripts are bounds-checked: OFFSET/ORDINAL (and a bare
	// subscript on a typed array) fail out of range, SAFE_* return NULL. DuckDB
	// returns NULL instead and counts negative indexes from the end, so capture
	// the source index and base before shifting it.
	bqBase, bqChecked := -1, false
	if n.src.Name == "bigquery" {
		switch v := e.Arg("offset").(type) {
		case int:
			bqBase, bqChecked = v, true
		case nil:
			bqBase, bqChecked = 0, exprDType(e.This()) == DT_ARRAY
		}
	}
	srcIdx := idx.Copy()
	out := n.shiftBracket(e, idx)
	if !bqChecked {
		return out
	}
	return bigQueryBoundsChecked(out, srcIdx, bqBase, e.ArgB("safe"))
}

func (n *duckDBBridge) shiftBracket(e, idx *Expr) *Expr {
	explicitZero := false
	switch v := e.Arg("offset").(type) {
	case int:
		explicitZero = v == 0
	case bool:
		explicitZero = !v
	}
	if explicitZero {
		if !isConstIntExpr(idx) {
			e.SetIndex("expressions", New(KAdd, "this", idx, "expression", LiteralInt(1)), 0, true)
			e.Set("offset", 1)
		}
		return e
	}
	if n.src.S.INDEX_OFFSET == 0 && e.Arg("offset") == nil {
		if exprDType(e.This()) != DT_ARRAY {
			// Avoid shifting map/JSON/untyped subscripts like obj['k'] or u[i].
			e.Set("offset", 1)
			return e
		}
		if DataType_INTEGER_TYPES.Has(exprDType(idx)) && !isConstIntExpr(idx) {
			e.SetIndex("expressions", New(KAdd, "this", idx, "expression", LiteralInt(1)), 0, true)
			e.Set("offset", 1)
		}
	}
	return e
}

// bigQueryBoundsChecked wraps a translated BigQuery subscript so an index below
// base yields NULL (SAFE_*) or an error, and an index past the end errors for
// non-safe access (DuckDB already returns NULL there, matching SAFE_*).
func bigQueryBoundsChecked(bracket, srcIdx *Expr, base int, safe bool) *Expr {
	var tooLow *Expr
	if n, err := strconv.Atoi(srcIdx.ThisS()); !srcIdx.IsInt() || err != nil || n < base {
		tooLow = New(KLT, "this", srcIdx.Copy(), "expression", LiteralInt(base))
	}
	if safe {
		if tooLow == nil {
			return bracket
		}
		return typedLike(New(KCase, "ifs", []*Expr{New(KIf, "this", tooLow, "true", Null())}, "default", bracket), bracket)
	}
	var tooHigh *Expr
	size := New(KArraySize, "this", bracket.This().Copy())
	if base == 0 {
		tooHigh = New(KGTE, "this", srcIdx.Copy(), "expression", size)
	} else {
		tooHigh = New(KGT, "this", srcIdx.Copy(), "expression", size)
	}
	if tooLow != nil {
		tooHigh = OrExpr(tooLow, tooHigh)
	}
	fail := duckdbFunc("ERROR", LiteralString("Array index is out of bounds"))
	return typedLike(New(KCase, "ifs", []*Expr{New(KIf, "this", tooHigh, "true", fail)}, "default", bracket), bracket)
}

// typedLike gives a wrapper the annotated type of the expression it wraps, so
// enclosing rewrites (such as DATE_TRUNC on a DATE) still see the source type.
func typedLike(wrapper, inner *Expr) *Expr {
	wrapper.SetType(inner.Type())
	return wrapper
}

func isConstIntExpr(e *Expr) bool {
	return DataType_INTEGER_TYPES.Has(annotateTypes(e.Copy(), MustDialect("duckdb")).Type().DTypeOf())
}

func (n *duckDBBridge) normalizeDiv(e *Expr) *Expr {
	l, r := e.Left(), e.Right()
	if n.src.S.TYPED_DIVISION && e.ArgB("typed") &&
		DataType_INTEGER_TYPES.Has(exprDType(l)) && DataType_INTEGER_TYPES.Has(exprDType(r)) {
		out := New(KIntDiv, "this", l, "expression", n.divisor(e, r))
		out.SetTypeD(DT_BIGINT)
		return out
	}
	if n.src.Name != "clickhouse" {
		e.Set("expression", n.divisor(e, r))
	}
	return e
}

// ieeeFloatDivision reports whether div is a Trino-family floating-point division, which returns
// Infinity or NaN by zero as DuckDB does. Only integer and decimal operands of known type fail.
func (n *duckDBBridge) ieeeFloatDivision(div *Expr) bool {
	switch n.src.Name {
	case "trino", "presto", "athena", "dremio":
	default:
		return false
	}
	exact := func(e *Expr) bool {
		t := exprDType(e)
		return DataType_INTEGER_TYPES.Has(t) || (DataType_REAL_TYPES.Has(t) && !DataType_FLOAT_TYPES.Has(t))
	}
	return !exact(div.Left()) || !exact(div.Right())
}

// divisor makes DuckDB's division (or modulo) by zero, which returns NULL, match the source: NULL
// for a safe division (MySQL, Spark, SAFE_DIVIDE) and an error for every other dialect.
func (n *duckDBBridge) divisor(div, r *Expr) *Expr {
	if isNonZeroNumberLiteral(r) {
		return r
	}
	if div.ArgB("safe") {
		return New(KNullif, "this", r, "expression", LiteralInt(0))
	}
	if n.ieeeFloatDivision(div) {
		return r
	}
	isZero := New(KEQ, "this", r.Copy(), "expression", LiteralInt(0))
	// A NULL dividend divides to NULL before the zero divisor is noticed.
	if l := div.Left(); l != nil && !isNumberLiteral(l) {
		isZero = AndExpr(isZero, New(KNot, "this", New(KIs, "this", l.Copy(), "expression", Null())))
	}
	fail := duckdbFunc("ERROR", LiteralString("division by zero"))
	return typedLike(New(KCase, "ifs", []*Expr{New(KIf, "this", isZero, "true", fail)}, "default", r), r)
}

func (n *duckDBBridge) normalizeBigQueryDateTrunc(e *Expr) *Expr {
	// The parser reads WEEK as WEEK(SUNDAY); older forms keep a bare WEEK.
	unit := e.ArgE("unit")
	day := ""
	switch {
	case unit == nil:
		return nil
	case unit.IsA(KVar, KLiteral) && pyUpper(unit.Name()) == "WEEK":
		day = "SUNDAY"
	case unit.IsA(KWeekStart) && unit.This() != nil:
		day = pyUpper(unit.This().Name())
	default:
		return nil
	}
	if zone := e.ArgE("zone"); zone != nil {
		localTS := New(KAtTimeZone, "this", e.This().Copy(), "zone", zone.Copy())
		truncLocal := New(KDateTrunc, "this", localTS, "unit", New(KWeekStart, "this", VarExpr(day)))
		return New(KAtTimeZone, "this", truncLocal, "zone", zone.Copy())
	}
	if day != "SUNDAY" {
		return nil
	}
	if exprDType(e.This()) == DT_DATE {
		e.Set("unit", New(KWeekStart, "this", VarExpr("SUNDAY")))
		return e
	}
	return buildSundayTimestampWeekTrunc(e.This().Copy())
}

func (n *duckDBBridge) clickHouseDataType(e *Expr) *Expr {
	if e.IsTypeOf(DT_LOWCARDINALITY) {
		if inner := e.Expressions(); len(inner) == 1 && inner[0].IsA(KDataType) {
			return n.transform(inner[0])
		}
		return nil
	}
	if zone, ok := clickHouseTimeZone(e); ok {
		switch pyUpper(zone) {
		case "UTC", "ETC/UTC", "GMT", "ETC/GMT", "UCT", "ZULU", "UNIVERSAL":
		default:
			if n.strict {
				n.failf("unsupported type: ClickHouse DateTime in time zone %q reads and displays values in that zone, whereas DuckDB uses UTC; use a UTC column type", zone)
				return e
			}
		}
		return NewDataType(DT_TIMESTAMPTZ)
	}
	if e.IsTypeOf(DT_DATETIME64) {
		if prec, ok := dataTypePrecision(e); ok && prec > 6 {
			return NewDataType(DT_TIMESTAMP_NS)
		}
		return NewDataType(DT_TIMESTAMP)
	}
	return nil
}

func (n *duckDBBridge) normalizeExtract(e *Expr) *Expr {
	unitExpr := e.This()
	unit := unitName(unitExpr)
	switch n.src.Name {
	case "bigquery":
		switch {
		case unit == "ISOWEEK":
			e.Set("this", VarExpr("WEEK"))
		case unit == "WEEK" || unitExpr.IsA(KWeekStart):
			if n.strict {
				n.failf("unsupported expression: BigQuery EXTRACT(WEEK) numbers weeks differently from DuckDB's ISO week; use EXTRACT(ISOWEEK) instead")
			}
		}
	case "mysql", "doris", "starrocks":
		if unit == "WEEK" && n.strict {
			n.failf("unsupported expression: %s EXTRACT(WEEK) numbers weeks differently from DuckDB's ISO week; use WEEKOFYEAR() or WEEK(d, 3)", n.src.Name)
		}
	case "trino", "presto", "athena":
		if unit == "DOW" || unit == "DAY_OF_WEEK" {
			return New(KDayOfWeekIso, "this", e.Expression())
		}
	case "tsql", "fabric":
		if isTSQLWeekUnit(unit) || unit == "DAYOFWEEK" || unit == "WEEKDAY" || unit == "DW" || unit == "W" {
			if n.strict {
				n.failf("unsupported expression: %s DATEPART(week/weekday) depends on DATEFIRST (Sunday by default) and cannot be faithfully represented in DuckDB", n.src.Name)
			}
		}
	}
	return nil
}

// rewriteBigQueryUnnests names each UNNEST source of sel and qualifies sel's
// unqualified references to its element and offset columns. An UNNEST WITH
// OFFSET becomes a 0-based subquery instead of DuckDB's 1-based WITH ORDINALITY.
func (n *duckDBBridge) rewriteBigQueryUnnests(sel *Expr) {
	owner := map[string]string{}
	structs := map[string]unnestStruct{}
	projAliases := map[string]bool{}
	for _, proj := range sel.Selects() {
		if proj.IsA(KAlias) {
			projAliases[pyLower(proj.AliasOrName())] = true
		}
	}
	sourceNames := map[string]bool{}
	for _, src := range append([]*Expr{sel.ArgE("from_").This()}, joinRelations(sel)...) {
		if src != nil && !src.IsA(KUnnest) {
			sourceNames[pyLower(src.AliasOrName())] = true
		}
	}
	qualify := func(root *Expr, skipProjAliases bool) {
		if root == nil || len(owner) == 0 {
			return
		}
		for x := range root.DFS(func(x *Expr) bool { return x != root && x.IsA(KSelect, KSubquery, KLambda, KUnnest) }) {
			if !x.IsA(KColumn) || x.This().IsA(KStar) {
				continue
			}
			switch {
			case x.Text("table") == "":
				name := pyLower(x.Name())
				if tbl, ok := owner[name]; ok && !(skipProjAliases && projAliases[name]) {
					x.Set("table", ToIdentifier(tbl, nil))
					if st, ok := structs[name]; ok {
						x.Set("this", ToIdentifier(st.hidden, nil))
					}
				}
			case x.Text("catalog") == "":
				headKey, nextKey := "table", "db"
				if x.Text("db") != "" {
					headKey, nextKey = "db", "catalog"
				}
				head := pyLower(x.Text(headKey))
				if tbl, ok := owner[head]; ok && !sourceNames[head] {
					x.Set(nextKey, ToIdentifier(tbl, nil))
					if st, ok := structs[head]; ok {
						x.Set(headKey, ToIdentifier(st.hidden, nil))
					}
				}
			}
		}
	}
	rewrite := func(src *Expr) *Expr {
		if !src.IsA(KUnnest) {
			return nil
		}
		for _, arg := range src.Expressions() {
			qualify(arg, false)
		}
		alias := src.ArgE("alias")
		if alias == nil || alias.Name() != "" || len(alias.ArgL("columns")) != 1 {
			return nil
		}
		offset, _ := src.Arg("offset").(*Expr)
		if offset == nil && src.ArgB("explode_array") {
			return nil
		}
		name := fmt.Sprintf("__bruin_unnest%d", n.unnestCount)
		n.unnestCount++
		elem := alias.ArgL("columns")[0]
		owner[pyLower(elem.Name())] = name
		if offset == nil {
			alias.Set("this", ToIdentifier(name, nil))
			return nil
		}
		owner[pyLower(offset.Name())] = name
		inner := New(KUnnest, "expressions", src.Expressions(), "offset", true,
			"alias", New(KTableAlias, "this", ToIdentifier("__bruin_u", nil), "columns", []*Expr{elem.Copy(), offset.Copy()}))
		innerCol := func(id *Expr) *Expr {
			return New(KColumn, "this", id.Copy(), "table", ToIdentifier("__bruin_u", nil))
		}
		offsetCol := New(KAlias, "this", New(KSub, "this", innerCol(offset), "expression", LiteralInt(1)), "alias", offset.Copy())
		if !unnestsStructs(src) {
			sub := SelectExpr(New(KAlias, "this", innerCol(elem), "alias", elem.Copy()), offsetCol).SelectFrom(inner, false)
			return sub.QuerySubquery(name, false)
		}
		// BigQuery exposes a struct element's fields as columns, so SELECT * returns them and
		// the offset. The struct itself stays reachable under an internal name.
		hidden := "__bruin_elem_" + elem.Name()
		structs[pyLower(elem.Name())] = unnestStruct{table: name, hidden: hidden, elem: elem.Name(), offset: offset.Name()}
		sub := SelectExpr(
			New(KAnonymous, "this", "UNNEST", "expressions", []*Expr{innerCol(elem)}),
			offsetCol,
			New(KAlias, "this", innerCol(elem), "alias", ToIdentifier(hidden, nil)),
		).SelectFrom(inner, false)
		return sub.QuerySubquery(name, false)
	}
	if from := sel.ArgE("from_"); from != nil {
		if out := rewrite(from.This()); out != nil {
			from.Set("this", out)
		}
	}
	for _, join := range sel.ArgL("joins") {
		if out := rewrite(join.This()); out != nil {
			join.Set("this", out)
			if join.SideText() != "" && join.ArgE("on") == nil && len(join.ArgL("using")) == 0 {
				join.Set("on", New(KBoolean, "this", true))
			}
		}
	}
	if len(owner) == 0 {
		return
	}
	if len(structs) > 0 {
		n.projectUnnestStructs(sel, structs, sourceNames)
	}
	for _, proj := range sel.Selects() {
		qualify(proj, false)
	}
	for _, join := range sel.ArgL("joins") {
		qualify(join.ArgE("on"), false)
	}
	qualify(sel.ArgE("where"), false)
	for _, key := range []string{"group", "having", "qualify", "order"} {
		qualify(sel.ArgE(key), true)
	}
}

// unnestStruct is a BigQuery UNNEST ... WITH OFFSET over structs, rewritten to a subquery that
// exposes the fields and keeps the struct as hidden.
type unnestStruct struct{ table, hidden, elem, offset string }

// unnestsStructs reports whether src unnests a single array whose elements are known structs.
func unnestsStructs(src *Expr) bool {
	args := src.Expressions()
	if len(args) != 1 || args[0] == nil {
		return false
	}
	t := args[0].Type()
	if t == nil || !t.IsTypeOf(DT_ARRAY) || len(t.Expressions()) != 1 {
		return false
	}
	return t.Expressions()[0] != nil && t.Expressions()[0].IsTypeOf(DT_STRUCT)
}

// projectUnnestStructs keeps the projections over rewritten struct unnests as BigQuery returns
// them: * leaves out the hidden struct, elem.* is the struct's fields, and a bare elem keeps
// its name.
func (n *duckDBBridge) projectUnnestStructs(sel *Expr, structs map[string]unnestStruct, sourceNames map[string]bool) {
	hiddenCols := func(withOffset bool) []*Expr {
		var cols []*Expr
		for _, st := range structs {
			cols = append(cols, New(KColumn, "this", ToIdentifier(st.hidden, nil), "table", ToIdentifier(st.table, nil)))
			if withOffset {
				cols = append(cols, New(KColumn, "this", ToIdentifier(st.offset, nil), "table", ToIdentifier(st.table, nil)))
			}
		}
		return cols
	}
	projs := sel.Selects()
	for i, proj := range projs {
		switch {
		case proj.IsA(KStar):
			proj.Set("except_", append(proj.ArgL("except_"), hiddenCols(false)...))
		case proj.IsA(KColumn) && proj.This().IsA(KStar) && proj.Text("db") == "":
			table := pyLower(proj.Text("table"))
			if st, ok := structs[table]; ok && !sourceNames[table] {
				// Keep the star's own EXCEPT and REPLACE, adding the internal columns.
				star := proj.This().Copy()
				star.Set("except_", append(
					star.ArgL("except_"),
					New(KColumn, "this", ToIdentifier(st.hidden, nil), "table", ToIdentifier(st.table, nil)),
					New(KColumn, "this", ToIdentifier(st.offset, nil), "table", ToIdentifier(st.table, nil)),
				))
				projs[i] = New(KColumn, "this", star, "table", ToIdentifier(st.table, nil))
			} else if !ok {
				for _, st := range structs {
					if pyLower(st.table) == table {
						proj.This().Set("except_", append(proj.This().ArgL("except_"), hiddenCols(false)...))
					}
				}
			}
		case proj.IsA(KColumn) && proj.Text("table") == "":
			if st, ok := structs[pyLower(proj.Name())]; ok {
				projs[i] = New(KAlias, "this", proj, "alias", ToIdentifier(st.elem, nil))
			}
		}
	}
	sel.Set("expressions", projs)
}

func rewriteBigQueryAggLimit(e *Expr) *Expr {
	lim := e.This()
	slice := func(list *Expr) *Expr {
		return New(KAnonymous, "this", "LIST_SLICE", "expressions", []*Expr{list, LiteralInt(1), lim.Expression()})
	}
	if e.IsA(KArrayAgg) {
		agg := e.Copy()
		agg.Set("this", lim.This())
		return slice(agg)
	}
	value := unwrapDistinct(lim.This())
	if value.IsA(KOrder) {
		value = unwrapDistinct(value.This())
	}
	agg := New(KFilter,
		"this", New(KArrayAgg, "this", lim.This()),
		"expression", New(KWhere, "this", New(KNot, "this", New(KIs, "this", value.Copy(), "expression", New(KNull)))))
	sep := e.ArgE("separator")
	if sep == nil {
		sep = LiteralString(",")
	}
	return New(KAnonymous, "this", "ARRAY_TO_STRING", "expressions", []*Expr{slice(agg), sep})
}

func rewriteBigQuerySubstring(e *Expr) *Expr {
	start := e.ArgE("start")
	positiveLiteral := start.IsA(KLiteral) && start.IsInt()
	switch {
	case positiveLiteral && start.ThisS() == "0":
		e.Set("start", LiteralInt(1))
	case !positiveLiteral:
		offLeft := New(
			KOr,
			"this", New(KEQ, "this", start.Copy(), "expression", LiteralInt(0)),
			"expression", New(KLT, "this", start.Copy(), "expression", New(KNeg, "this", New(KLength, "this", e.This().Copy()))),
		)
		e.Set("start", New(KCase, "ifs", []*Expr{New(KIf, "this", offLeft, "true", LiteralInt(1))}, "default", start))
	}
	return e
}

func rewriteTruncatingIntCast(e *Expr) *Expr {
	to, valueKey := castTarget(e)
	value := e.ArgE(valueKey)
	if to == nil || value == nil || !DataType_INTEGER_TYPES.Has(to.DTypeOf()) {
		return e
	}
	if !DataType_REAL_TYPES.Has(exprDType(value)) {
		return e
	}
	e.Set(valueKey, New(KAnonymous, "this", "TRUNC", "expressions", []*Expr{value}))
	return e
}

var duckDBBitwiseOps = []Kind{KBitwiseAnd, KBitwiseOr, KBitwiseXor, KBitwiseLeftShift, KBitwiseRightShift, KBitwiseNot}

// parenthesizeBitwiseOperands wraps bitwise operations that are operands of another
// operator because DuckDB binds &, |, <<, >> and prefix ~ looser than arithmetic.
func parenthesizeBitwiseOperands(root *Expr, src *Dialect) {
	if root == nil {
		return
	}
	postgresNot := src != nil && src.Is("postgres")
	var wrap []*Expr
	for node := range root.DFS(nil) {
		parent := node.Parent()
		if parent == nil || parent.IsA(KParen) {
			continue
		}
		if postgresNot && node.IsA(KBitwiseNot) {
			continue
		}
		if (node.IsA(duckDBBitwiseOps...) && parent.IsA(KBinary, KUnary, KPredicate)) ||
			(parent.IsA(KBitwiseNot) && node.IsA(KBinary, KPredicate)) {
			wrap = append(wrap, node)
		}
	}
	for _, node := range wrap {
		paren := New(KParen)
		node.Replace(paren)
		paren.Set("this", node)
	}
}

func buildSundayTimestampWeekTrunc(ts *Expr) *Expr {
	plusOne := New(KInterval, "this", LiteralString("1"), "unit", VarExpr("DAY"))
	minusOne := New(KInterval, "this", LiteralString("-1"), "unit", VarExpr("DAY"))
	trunc := New(KDateTrunc, "unit", LiteralString("WEEK"), "this", New(KDateAdd, "this", ts, "expression", plusOne))
	return New(KDateAdd, "this", trunc, "expression", minusOne)
}

func clickHouseTimeZone(dt *Expr) (string, bool) {
	if dt == nil || !dt.IsA(KDataType) || !dt.IsTypeOf(DT_DATETIME, DT_DATETIME64) {
		return "", false
	}
	for _, p := range dt.Expressions() {
		if p.IsA(KDataTypeParam) {
			p = p.This()
		}
		if p != nil && p.IsString() {
			return p.ThisS(), true
		}
	}
	return "", false
}

func exprDType(e *Expr) DType {
	if e == nil || e.Type() == nil {
		return DT_UNKNOWN
	}
	return e.Type().DTypeOf()
}

func castTarget(e *Expr) (*Expr, string) {
	if e.IsA(KConvert) {
		return e.This(), "expression"
	}
	return e.ArgE("to"), "this"
}

func unwrapDistinct(e *Expr) *Expr {
	if e != nil && e.IsA(KDistinct) && len(e.Expressions()) == 1 {
		return e.Expressions()[0]
	}
	return e
}

func isNumberLiteral(e *Expr) bool {
	for e != nil && e.IsA(KParen, KNeg) {
		e = e.This()
	}
	return e != nil && e.IsNumber()
}

func isNonZeroNumberLiteral(e *Expr) bool {
	for e != nil && e.IsA(KParen) {
		e = e.This()
	}
	if e != nil && e.IsA(KCast, KTryCast) {
		// A cast keeps a non-zero integer non-zero; a fraction could round to 0.
		inner := e.This()
		return inner != nil && inner.IsInt() && isNonZeroNumberLiteral(inner)
	}
	if e != nil && e.IsA(KNeg) {
		e = e.This()
	}
	if e == nil || !e.IsNumber() {
		return false
	}
	f, err := strconv.ParseFloat(e.ThisS(), 64)
	return err == nil && f != 0
}

func dataTypePrecision(dt *Expr) (int, bool) {
	if dt == nil || len(dt.Expressions()) == 0 {
		return 0, false
	}
	p := dt.Expressions()[0]
	if p.IsA(KDataTypeParam) {
		p = p.This()
	}
	if p == nil || !p.IsInt() {
		return 0, false
	}
	v, err := strconv.ParseInt(p.ThisS(), 10, 64)
	if err != nil {
		return 0, false
	}
	return int(v), true
}

func joinRelations(sel *Expr) []*Expr {
	var out []*Expr
	for _, join := range sel.ArgL("joins") {
		out = append(out, join.This())
	}
	return out
}

func unitName(u *Expr) string {
	if u == nil || !u.IsA(KVar, KLiteral, KIdentifier, KColumn) {
		return ""
	}
	return pyUpper(u.Name())
}

func isTSQLWeekUnit(unit string) bool {
	return unit == "WEEK" || unit == "WK" || unit == "WW"
}

func isMySQLFamily(dialectName string) bool {
	switch dialectName {
	case "mysql", "doris", "starrocks":
		return true
	}
	return false
}

func isSparkFamily(dialectName string) bool {
	switch dialectName {
	case "spark", "spark2", "databricks", "hive":
		return true
	}
	return false
}

func weekdayStartsMondayAtZero(dialectName string) bool {
	return isMySQLFamily(dialectName) || (isSparkFamily(dialectName) && dialectName != "hive")
}

func truncatesFractionalToInt(dialectName string) bool {
	switch dialectName {
	case "tsql", "fabric", "clickhouse":
		return true
	}
	return isSparkFamily(dialectName)
}
