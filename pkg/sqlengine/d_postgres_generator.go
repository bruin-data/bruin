package sqlengine

import (
	"encoding/hex"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// Keep strftime directives intact and quote literal words so T followed by HH24
// cannot be read as Postgres's ordinal suffix TH.
var postgresFormatParts = regexp.MustCompile(`%%|%f_three|%-?[a-zA-Z]|[a-zA-Z\\]+|"`)

func postgresBytesHex(s string) string {
	var b []byte
	for _, r := range s {
		if r <= 0xFF {
			b = append(b, byte(r))
		} else {
			b = utf8.AppendRune(b, r)
		}
	}
	return hex.EncodeToString(b)
}

func postgresBytestringSQL(g *Generator, e *Expr) string {
	if !e.ArgB("is_bytes") {
		return g.bytestringSQL(e)
	}
	return g.fn("DECODE", LiteralString(postgresBytesHex(e.ThisS())), LiteralString("hex"))
}

// postgresDateDiffFactor maps DATEDIFF units to the factor applied to an epoch difference in
// seconds.
var postgresDateDiffFactor = map[string]string{
	"MICROSECOND": " * 1000000",
	"MILLISECOND": " * 1000",
	"SECOND":      "",
	"MINUTE":      " / 60",
	"HOUR":        " / 3600",
	"DAY":         " / 86400",
}

func postgresOptStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func postgresDateAddSQL(kind string) GenFunc {
	return func(g *Generator, expression *Expr) string {
		if expression.IsA(KTsOrDsAdd) {
			expression = tsOrDsAddCast(expression)
		}

		this := expression.This()
		unit := expression.Arg("unit")

		e := g.simplifyUnlessLiteral(expression.Expression())
		var interval *Expr
		if e.IsA(KInterval) {
			interval = e
		} else if e.IsNumber() {
			interval = New(KInterval, "this", LiteralString(chunkDPyNumberStr(e)), "unit", unit)
		} else if e.IsString() {
			interval = New(KInterval, "this", LiteralString(e.Name()), "unit", unit)
		} else {
			one := LiteralInt(1)
			interval = dhBinop(KMul, New(KInterval, "this", one, "unit", unit), e)
		}

		op := KAdd
		if kind == "-" {
			op = KSub
		}
		return dateDeltaToBinarySQL(g, expression, dhBinop(op, this, interval))
	}
}

func postgresDayMonthYearSQL(g *Generator, e *Expr) string {
	return g.sql(New(KExtract, "this", VarExpr(e.Kind().SQLName()), "expression", e.This()))
}

// postgresDateDiffSQL renders DATEDIFF with DATE subtraction, an EXTRACT(epoch ...) factor or
// AGE(), depending on the unit.
// postgresDateDiffBoundaryUnits are the units whose boundary-counting differences (Snowflake's
// DATEDIFF, BigQuery's DATE_DIFF) truncate both operands to the unit first.
var postgresDateDiffBoundaryUnits = newStrSet("MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "WEEK", "MONTH", "QUARTER", "YEAR")

func postgresDateDiffSQL(g *Generator, expression *Expr) string {
	// A week unit with a start day, such as BigQuery's WEEK (Sunday), counts weeks too.
	weekStart, _ := weekUnitToDow(expression.ArgE("unit"))
	unit := pyUpper(expression.Text("unit"))
	if weekStart != 0 {
		unit = "WEEK"
	}
	if unit == "" {
		unit = "DAY"
	}
	boundary := expression.ArgB("date_part_boundary")

	// Dialects like MySQL count crossed day boundaries, which maps to DATE subtraction
	if unit == "DAY" && boundary {
		this := CastExpr(expression.This(), DT_DATE, true, nil)
		expr := CastExpr(expression.Expression(), DT_DATE, true, nil)
		return g.sql(ParenExpr(dhBinop(KSub, this, expr), true))
	}

	timestampSQL := func(operand *Expr) string {
		value := CastExpr(operand, DT_TIMESTAMP, true, nil)
		if boundary && postgresDateDiffBoundaryUnits.Has(unit) {
			if weekStart != 0 && weekStart != 1 {
				// Shift the requested week start onto Monday before truncating both operands.
				shift := ((1-weekStart)%7 + 7) % 7
				value = dhBinop(KAdd, value, New(KInterval, "this", LiteralString(strconv.Itoa(shift)), "unit", VarExpr("DAY")))
			}
			value = New(KDateTrunc, "this", value, "unit", LiteralString(unit))
		}
		return g.sql(value)
	}

	factor, hasFactor := postgresDateDiffFactor[unit]

	end := timestampSQL(expression.This())
	start := timestampSQL(expression.Expression())

	if hasFactor {
		return "CAST(EXTRACT(epoch FROM " + end + " - " + start + ")" + factor + " AS BIGINT)"
	}

	age := "AGE(" + end + ", " + start + ")"

	switch unit {
	case "WEEK":
		unit = "EXTRACT(days FROM (" + end + " - " + start + ")) / 7"
	case "MONTH":
		unit = "EXTRACT(year FROM " + age + ") * 12 + EXTRACT(month FROM " + age + ")"
	case "QUARTER":
		unit = "EXTRACT(year FROM " + age + ") * 4 + EXTRACT(month FROM " + age + ") / 3"
	case "YEAR":
		unit = "EXTRACT(year FROM " + age + ")"
	default:
		unit = age
	}

	return "CAST(" + unit + " AS BIGINT)"
}

func postgresSubstringSQL(g *Generator, expression *Expr) string {
	this := g.sqlKey(expression, "this")
	start := g.sqlKey(expression, "start")
	length := g.sqlKey(expression, "length")
	if start != "" && expression.MetaGet("end_relative_start") == true {
		pos := expression.ArgE("start").Unnest()
		// A position before the string reduces the returned length in both engines.
		// Leave it below 1 rather than clamping it to the first character.
		negative := pos.IsInt() && pos.IsA(KNeg) && strings.Trim(pos.This().ThisS(), "0") != ""
		computed := !expression.This().IsA(KColumn, KLiteral) || !pos.IsInt() && !pos.IsA(KColumn)
		if computed && (!pos.IsInt() || negative) {
			// Bind computed arguments once before inspecting the sign or length.
			args := this + ", " + start
			cols, size := "s, i", ""
			if length != "" {
				args += ", " + length
				cols += ", n"
				size = " FOR n"
			}
			return "(SELECT SUBSTRING(s FROM CASE WHEN i < 0 THEN LENGTH(s) + 1 + i ELSE i END" + size + ") FROM (VALUES (" + args + ")) AS inputs(" + cols + "))"
		}
		if negative {
			start = "LENGTH(" + this + ") + 1 - " + g.sql(pos.This())
		} else if !pos.IsInt() {
			start = "CASE WHEN " + start + " < 0 THEN LENGTH(" + this + ") + 1 + (" + start + ") ELSE " + start + " END"
		}
	}

	fromPart := ""
	if start != "" {
		fromPart = " FROM " + start
	}
	forPart := ""
	if length != "" {
		forPart = " FOR " + length
	}

	return "SUBSTRING(" + this + fromPart + forPart + ")"
}

func postgresRemoveFirstEqual(list []*Expr, x *Expr) []*Expr {
	for i, y := range list {
		if y.Equal(x) {
			out := make([]*Expr, 0, len(list)-1)
			out = append(out, list[:i]...)
			return append(out, list[i+1:]...)
		}
	}
	panic(&ValueError{Msg: "list.remove(x): x not in list"})
}

func postgresAutoIncrementToSerial(expression *Expr) *Expr {
	auto := expression.Find(KAutoIncrementColumnConstraint)

	if auto != nil {
		expression.SetArgRaw("constraints", postgresRemoveFirstEqual(expression.ArgL("constraints"), auto.Parent()))
		kind := expression.ArgE("kind")

		switch kind.Arg("this") {
		case DT_INT:
			kind.Replace(New(KDataType, "this", DT_SERIAL))
		case DT_SMALLINT:
			kind.Replace(New(KDataType, "this", DT_SMALLSERIAL))
		case DT_BIGINT:
			kind.Replace(New(KDataType, "this", DT_BIGSERIAL))
		}
	}

	return expression
}

func postgresSerialToGenerated(expression *Expr) *Expr {
	if !expression.IsA(KColumnDef) {
		return expression
	}
	kind := expression.ArgE("kind")
	if kind == nil {
		return expression
	}

	var dataType *Expr
	switch kind.Arg("this") {
	case DT_SERIAL:
		dataType = New(KDataType, "this", DT_INT)
	case DT_SMALLSERIAL:
		dataType = New(KDataType, "this", DT_SMALLINT)
	case DT_BIGSERIAL:
		dataType = New(KDataType, "this", DT_BIGINT)
	}

	if dataType != nil {
		expression.ArgE("kind").Replace(dataType)
		if !expression.HasArgKey("constraints") {
			// A missing constraints arg is an error; the message keeps its historical wording.
			panic(&ValueError{Msg: "'constraints'"})
		}
		constraints := expression.ArgL("constraints")
		generated := New(KColumnConstraint, "kind", New(KGeneratedAsIdentityColumnConstraint, "this", false))
		notnull := New(KColumnConstraint, "kind", New(KNotNullColumnConstraint))

		contains := func(list []*Expr, x *Expr) bool {
			for _, y := range list {
				if y.Equal(x) {
					return true
				}
			}
			return false
		}

		// Prepend in place, without parent bookkeeping.
		if !contains(constraints, notnull) {
			constraints = append([]*Expr{notnull}, constraints...)
		}
		if !contains(constraints, generated) {
			constraints = append([]*Expr{generated}, constraints...)
		}
		expression.SetArgRaw("constraints", constraints)
	}

	return expression
}

func postgresJSONExtractSQL(name, op string) GenFunc {
	return func(g *Generator, expression *Expr) string {
		// a single non-literal path segment is written infix, since JSON_EXTRACT_PATH[_TEXT] is
		// not safe for jsonb
		if !expression.Expression().IsA(KJSONPath, KVariadic) && len(expression.Expressions()) == 0 {
			return arrowJSONExtractOpSQL(g, expression, op)
		}

		// JSON_EXTRACT_PATH requires a key, so the root path becomes an empty variadic array
		if parts := expression.Expression().Expressions(); len(parts) == 1 && parts[0].IsA(KJSONPathRoot) {
			expression.Set("expression", New(KVariadic, "this", LiteralString("{}")))
		}

		if expression.ArgB("only_json_types") {
			return jsonExtractSegments(name, false, op)(g, expression)
		}
		return jsonExtractSegments(name, true, "")(g, expression)
	}
}

func postgresUnixToTimeSQL(g *Generator, expression *Expr) string {
	scale := expression.ArgE("scale")
	timestamp := expression.This()

	if scale == nil || scale.Equal(LiteralInt(0)) {
		return g.fn("TO_TIMESTAMP", timestamp, postgresOptStr(g.formatTime(expression, nil, nil)))
	}

	return g.fn(
		"TO_TIMESTAMP",
		New(KDiv, "this", timestamp, "expression", dhFunc("POW", 10, scale)),
		postgresOptStr(g.formatTime(expression, nil, nil)),
	)
}

func postgresLevenshteinSQL(g *Generator, expression *Expr) string {
	name := "LEVENSHTEIN"
	if expression.ArgB("max_dist") {
		name = "LEVENSHTEIN_LESS_EQUAL"
	}

	return renameFunc(name)(g, expression)
}

func postgresVersionedAnyvalueSQL(g *Generator, expression *Expr) string {
	// https://www.postgresql.org/docs/16/functions-aggregate.html
	// https://www.postgresql.org/about/featurematrix/
	if g.d.Version[0] < 16 {
		return anyValueToMaxSQL(g, expression)
	}

	return renameFunc("ANY_VALUE")(g, expression)
}

func postgresRoundSQL(g *Generator, expression *Expr) string {
	this := g.sqlKey(expression, "this")
	decimals := g.sqlKey(expression, "decimals")
	halfEven, _ := roundMode(expression)
	// The parser decides the same way whether ROUND of one argument rounds halves to even.
	isDouble := isFloatValue(expression.This())

	if expression.Type() == nil {
		expression = annotateTypes(expression, g.d)
	}

	if decimals == "" {
		// ROUND of a double rounds halves to even; of a numeric, away from zero.
		switch {
		case halfEven && !isDouble:
			g.unsupported("Postgres rounds a numeric half away from zero only")
		case !halfEven && isDouble:
			this = g.sql(New(KCast, "this", this, "to", New(KDataType, "this", DT_DECIMAL)))
		}
		return g.fn("ROUND", this)
	}

	if halfEven {
		g.unsupported("Postgres rounds to decimal places half away from zero only")
	}

	// ROUND(double precision, integer) is not permitted in Postgres
	// so it's necessary to cast to decimal before rounding.
	if dhIsType(expression.This(), DT_DOUBLE) {
		decimalType := New(KDataType, "this", DT_DECIMAL)
		decimalType.Set("expressions", expression.Expressions())
		this = g.sql(New(KCast, "this", this, "to", decimalType))
	}

	return g.fn("ROUND", this, decimals)
}

func customizePostgresGenerator(d *Dialect) {
	G := d.G

	for _, k := range []string{"cluster", "distribute", "sort"} {
		delete(G.AFTER_HAVING_MODIFIER_TRANSFORMS, k)
	}
	keys := make([]string, 0, len(G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS))
	for _, k := range G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS {
		if _, ok := G.AFTER_HAVING_MODIFIER_TRANSFORMS[k]; ok {
			keys = append(keys, k)
		}
	}
	G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS = keys

	G.methods[KByteString] = postgresBytestringSQL

	T := G.TRANSFORMS
	delete(T, KCommentColumnConstraint)
	T[KTemporaryProperty] = func(_ *Generator, e *Expr) string {
		if e.Text("this") == "LOCAL" {
			return "LOCAL TEMPORARY"
		}
		return "TEMPORARY"
	}

	T[KAnyValue] = postgresVersionedAnyvalueSQL
	T[KDayOfWeek] = dayOfWeekSQL(true, func(g *Generator, this *Expr) string {
		// EXTRACT takes no text, which Snowflake's DAYOFWEEK accepts.
		if this.IsString() || dhIsType(this, DataType_TEXT_TYPES.Items()...) {
			this = CastExpr(this, DT_DATE, false, nil)
		}
		return g.sql(New(KExtract, "this", VarExpr("DOW"), "expression", this))
	})
	T[KDayOfWeekIso] = func(g *Generator, e *Expr) string {
		this := e.This()
		if this.IsString() || dhIsType(this, DataType_TEXT_TYPES.Items()...) {
			this = CastExpr(this, DT_DATE, false, nil)
		}
		return g.sql(New(KExtract, "this", VarExpr("ISODOW"), "expression", this))
	}
	T[KArrayConcat] = arrayConcatSQL("ARRAY_CAT")
	T[KArrayFilter] = filterArrayUsingUnnest
	T[KArrayAppend] = arrayAppendSQL("ARRAY_APPEND", false)
	T[KArrayPrepend] = arrayAppendSQL("ARRAY_PREPEND", true)
	T[KBitwiseAndAgg] = renameFunc("BIT_AND")
	T[KBitwiseOrAgg] = renameFunc("BIT_OR")
	T[KBitwiseXor] = func(g *Generator, e *Expr) string { return g.binary(e, "#") }
	T[KBitwiseXorAgg] = renameFunc("BIT_XOR")
	T[KColumnDef] = transformPreprocess([]func(*Expr) *Expr{postgresAutoIncrementToSerial, postgresSerialToGenerated}, nil)
	T[KCurrentDate] = noParenCurrentDateSQL
	T[KConvertToCharset] = func(g *Generator, e *Expr) string {
		return g.fn("CONVERT", e.Arg("this"), e.Arg("source"), e.Arg("dest"))
	}
	T[KCurrentTimestamp] = func(g *Generator, e *Expr) string { return "CURRENT_TIMESTAMP" }
	T[KCurrentUser] = func(g *Generator, e *Expr) string { return "CURRENT_USER" }
	T[KCurrentVersion] = renameFunc("VERSION")
	T[KDateAdd] = postgresDateAddSQL("+")
	T[KDateDiff] = postgresDateDiffSQL
	T[KDateStrToDate] = datestrtodateSQL
	T[KDateSub] = postgresDateAddSQL("-")
	T[KDay] = postgresDayMonthYearSQL
	T[KDatetimeAdd] = postgresDateAddSQL("+")
	T[KDatetimeSub] = postgresDateAddSQL("-")
	T[KExplode] = renameFunc("UNNEST")
	T[KExplodingGenerateSeries] = renameFunc("GENERATE_SERIES")
	T[KGenerateSeries] = generateSeriesSQL("GENERATE_SERIES", "")
	T[KGetbit] = getbitSQL
	T[KGroupConcat] = func(g *Generator, e *Expr) string {
		return groupconcatSQL(g, e, "STRING_AGG", ",", false, false)
	}
	T[KIntDiv] = renameFunc("DIV")
	T[KLength] = func(g *Generator, e *Expr) string {
		if e.MetaGet("counts_string_bytes") == true && !e.This().IsA(KArray, KArrayConcat) {
			return g.fn("OCTET_LENGTH", e.This())
		}
		return g.functionFallbackSQL(e)
	}
	T[KJSONArrayAgg] = func(g *Generator, e *Expr) string {
		return g.funcFull("JSON_AGG", "(", g.sqlKey(e, "order")+")", true, g.sqlKey(e, "this"))
	}
	T[KJSONExtract] = postgresJSONExtractSQL("JSON_EXTRACT_PATH", "->")
	T[KJSONExtractScalar] = postgresJSONExtractSQL("JSON_EXTRACT_PATH_TEXT", "->>")
	T[KJSONBExtract] = func(g *Generator, e *Expr) string { return arrowJSONExtractOpSQL(g, e, "#>") }
	T[KJSONBExtractScalar] = func(g *Generator, e *Expr) string { return arrowJSONExtractOpSQL(g, e, "#>>") }
	T[KParseJSON] = func(g *Generator, e *Expr) string {
		return g.sql(CastExpr(e.This(), DT_JSON, true, nil))
	}
	T[KJSONPathKey] = jsonPathKeyOnlyName
	T[KJSONPathRoot] = func(g *Generator, e *Expr) string { return "" }
	T[KJSONPathSubscript] = func(g *Generator, e *Expr) string { return g.jsonPathPart(e.Arg("this")) }
	T[KLastDay] = noLastDaySQL
	T[KLogicalOr] = renameFunc("BOOL_OR")
	T[KLogicalAnd] = renameFunc("BOOL_AND")
	T[KMax] = maxOrGreatest
	T[KMapFromEntries] = noMapFromEntriesSQL
	T[KMin] = minOrLeast
	T[KMonth] = postgresDayMonthYearSQL
	T[KMerge] = mergeWithoutTargetSQL
	T[KPartitionedByProperty] = func(g *Generator, e *Expr) string {
		return "PARTITION BY " + g.sqlKey(e, "this")
	}
	T[KPercentileCont] = transformPreprocess([]func(*Expr) *Expr{transformAddWithinGroupForPercentiles}, nil)
	T[KPercentileDisc] = transformPreprocess([]func(*Expr) *Expr{transformAddWithinGroupForPercentiles}, nil)
	T[KPivot] = noPivotSQL
	T[KRand] = renameFunc("RANDOM")
	T[KArraySize] = func(g *Generator, e *Expr) string {
		// ARRAY_LENGTH(arr, 1) is NULL for an empty array, CARDINALITY is 0.
		if e.Expression() == nil {
			return g.fn("CARDINALITY", e.This())
		}
		return g.arraysizeSQL(e)
	}
	T[KRegexpLike] = func(g *Generator, e *Expr) string { return g.binary(e, "~") }
	T[KRegexpExtract] = func(g *Generator, e *Expr) string {
		if e.MetaGet("empty_on_miss") != true || g.d.Name != "postgres" {
			return g.functionFallbackSQL(e)
		}
		group := e.ArgE("group").Unnest()
		if !group.IsInt() || e.ArgB("parameters") {
			panic(&UnsupportedError{Msg: "Postgres REGEXP_SUBSTR requires a numeric capture group and compatible regex flags"})
		}
		// REGEXP_SUBSTR returns NULL for both a miss and a NULL input. Only
		// the former is an empty string in DuckDB.
		s, pattern := g.sql(e.This()), g.sql(e.Expression())
		match := g.fn("REGEXP_SUBSTR", s, pattern)
		if group.Name() != "0" {
			match = g.fn("REGEXP_SUBSTR", s, pattern, LiteralInt(1), LiteralInt(1), LiteralString(""), group)
		}
		return "CASE WHEN (" + s + ") IS NULL OR (" + pattern + ") IS NULL THEN NULL ELSE COALESCE(" + match + ", '') END"
	}
	T[KRegexpILike] = func(g *Generator, e *Expr) string { return g.binary(e, "~*") }
	T[KRegexpReplace] = func(g *Generator, e *Expr) string {
		return g.fn(
			"REGEXP_REPLACE",
			e.Arg("this"),
			e.Arg("expression"),
			regexpReplacement(e),
			e.ArgE("position"),
			e.ArgE("occurrence"),
			regexpReplaceGlobalModifier(e),
		)
	}
	T[KRound] = postgresRoundSQL
	T[KSelect] = transformPreprocess([]func(*Expr) *Expr{
		transformEliminateSemiAndAntiJoins,
		transformEliminateQualify,
	}, nil)
	T[KSHA2] = sha256SQL
	T[KSHA2Digest] = sha2DigestSQL
	T[KStrPosition] = func(g *Generator, e *Expr) string {
		return strpositionSQL(g, e, "POSITION", false, false, true)
	}
	T[KStrToDate] = func(g *Generator, e *Expr) string {
		return g.fn("TO_DATE", e.Arg("this"), postgresOptStr(g.formatTime(e, nil, nil)))
	}
	T[KStrToTime] = func(g *Generator, e *Expr) string {
		return g.fn("TO_TIMESTAMP", e.Arg("this"), postgresOptStr(g.formatTime(e, nil, nil)))
	}
	T[KStructExtract] = structExtractSQL
	T[KSubstring] = postgresSubstringSQL
	T[KTimeFromParts] = renameFunc("MAKE_TIME")
	T[KTimestampFromParts] = renameFunc("MAKE_TIMESTAMP")
	T[KTimestampTrunc] = timestamptruncSQL("DATE_TRUNC", true)
	T[KTimestampAdd] = postgresDateAddSQL("+")
	T[KTimestampSub] = postgresDateAddSQL("-")
	T[KTimeStrToTime] = func(g *Generator, e *Expr) string { return timestrtotimeSQL(g, e, false) }
	T[KTimeToStr] = func(g *Generator, e *Expr) string {
		if f := e.ArgE("format"); f.IsString() {
			if f.MetaGet("sqlite_format") == "%s" {
				return g.sql(CastExpr(New(KFloor, "this", New(KTimeToUnix, "this", e.This())), DT_TEXT, true, nil))
			}
			if original, ok := f.MetaGet("to_char_template").(string); ok {
				return g.fn("TO_CHAR", e.This(), LiteralString(original))
			}
			if f.MetaGet("strftime") == true {
				template := postgresFormatParts.ReplaceAllStringFunc(f.ThisS(), func(part string) string {
					if part == "%%" {
						return "%"
					}
					if part == `"` {
						return `\"`
					}
					if part[0] != '%' {
						return `"` + strings.ReplaceAll(part, `\`, `\\`) + `"`
					}
					return part
				})
				e.Set("format", LiteralString(template))
			}
		}
		return g.fn("TO_CHAR", e.Arg("this"), postgresOptStr(g.formatTime(e, nil, nil)))
	}
	T[KToChar] = func(g *Generator, e *Expr) string {
		if e.ArgB("format") && e.MetaGet("temporal_format") == nil {
			return g.functionFallbackSQL(e)
		}
		return g.tocharSQL(e)
	}
	T[KTrim] = func(g *Generator, e *Expr) string { return trimSQL(g, e, "") }
	T[KTryCast] = noTrycastSQL
	T[KTsOrDsAdd] = postgresDateAddSQL("+")
	T[KTsOrDsDiff] = postgresDateDiffSQL
	T[KUuid] = func(g *Generator, e *Expr) string { return "GEN_RANDOM_UUID()" }
	T[KTimeToUnix] = func(g *Generator, e *Expr) string {
		return g.fn("DATE_PART", LiteralString("epoch"), e.Arg("this"))
	}
	T[KVariancePop] = renameFunc("VAR_POP")
	T[KXor] = boolXorSQL
	T[KYear] = postgresDayMonthYearSQL
	T[KUnicode] = renameFunc("ASCII")
	T[KUnixToTime] = postgresUnixToTimeSQL
	T[KLevenshtein] = postgresLevenshteinSQL
	T[KJSONObjectAgg] = renameFunc("JSON_OBJECT_AGG")
	T[KJSONBObjectAgg] = renameFunc("JSONB_OBJECT_AGG")
	T[KCountIf] = countIfToSum
	T[KFileFormatProperty] = func(g *Generator, e *Expr) string { return "USING " + g.sqlKey(e, "this") }
	T[KTableSpaceProperty] = func(g *Generator, e *Expr) string { return "TABLESPACE " + g.sqlKey(e, "this") }

	G.h.lateralSQL = postgresLateralSQL
	G.h.columndefSQL = postgresColumndefSQL
	G.h.unnestSQL = postgresUnnestSQL
	G.h.bracketSQL = postgresBracketSQL
	G.h.matchagainstSQL = postgresMatchagainstSQL
	G.h.altersetSQL = postgresAltersetSQL
	G.h.withProperties = postgresWithProperties
	G.h.datatypeSQL = postgresDatatypeSQL
	G.h.castSQL = postgresCastSQL
	G.h.computedcolumnconstraintSQL = postgresComputedcolumnconstraintSQL
	G.h.ignorenullsSQL = postgresIgnorenullsSQL
	G.h.respectnullsSQL = postgresRespectnullsSQL
	G.h.intervalSQL = postgresIntervalSQL
	G.h.placeholderSQL = postgresPlaceholderSQL

	G.methods[KSchemaCommentProperty] = postgresSchemacommentpropertySQL
	G.methods[KCommentColumnConstraint] = postgresCommentcolumnconstraintSQL
	G.methods[KArray] = postgresArraySQL
	G.methods[KIsAscii] = postgresIsasciiSQL
	G.methods[KCurrentSchema] = postgresCurrentschemaSQL
	G.methods[KArrayContains] = postgresArraycontainsSQL
}

func postgresLateralSQL(g *Generator, expression *Expr) string {
	sql := g.baseLateralSQL(expression)

	if expression.Arg("cross_apply") != nil {
		sql = sql + " ON TRUE"
	}

	return sql
}

func postgresSchemacommentpropertySQL(g *Generator, expression *Expr) string {
	g.unsupported("Table comments are not supported in the CREATE statement")
	return ""
}

func postgresCommentcolumnconstraintSQL(g *Generator, expression *Expr) string {
	g.unsupported("Column comments are not supported in the CREATE statement")
	return ""
}

func postgresColumndefSQL(g *Generator, expression *Expr, sep string) string {
	// PostgreSQL places parameter modes BEFORE parameter name
	paramConstraint := expression.Find(KInOutColumnConstraint)

	if paramConstraint != nil {
		modeSQL := g.sql(paramConstraint)
		paramConstraint.Pop() // Remove to prevent double-rendering
		baseSQL := g.baseColumndefSQL(expression, sep)
		return modeSQL + " " + baseSQL
	}

	return g.baseColumndefSQL(expression, sep)
}

var (
	postgresArrayJSONType     *Expr
	postgresArrayJSONTypeOnce sync.Once
	postgresBigInt3           = big.NewInt(3)
)

func postgresUnnestSQL(g *Generator, expression *Expr) string {
	if len(expression.Expressions()) == 1 {
		arg := expression.Expressions()[0]
		if arg.IsA(KGenerateDateArray) {
			kv := []any{}
			for _, k := range arg.ArgKeys() {
				kv = append(kv, k, arg.Arg(k))
			}
			generateSeries := New(KGenerateSeries, kv...)
			if expression.Parent().IsA(KFrom, KJoin) {
				var alias any = "_unnested_generate_series"
				if a := expression.ArgE("alias"); a != nil {
					alias = a
				}
				table := AliasTableExpr(New(KTable, "this", generateSeries), "_t", []any{"value"}, nil, true)
				generateSeries = SelectExpr(MaybeParse("value::date", KNone, "", nil)).
					SelectFrom(table, true).
					QuerySubquery(alias, true)
			}
			return g.sql(generateSeries)
		}

		this := annotateTypes(arg, g.d)
		postgresArrayJSONTypeOnce.Do(func() {
			postgresArrayJSONType = DataTypeBuild("array<json>", nil, true, true)
			postgresArrayJSONType.Hash() // Cache the hash now; Equal would cache it lazily from concurrent generators.
		})
		if dhIsTypeAny(this, postgresArrayJSONType) {
			for this.IsA(KCast) {
				this = this.This()
			}

			argAsJSON := g.sql(CastExpr(this, DT_JSON, true, nil))
			alias := g.sqlKey(expression, "alias")
			if alias != "" {
				alias = " AS " + alias
			}

			if expression.ArgB("offset") {
				g.unsupported("Unsupported JSON_ARRAY_ELEMENTS with offset")
			}

			return "JSON_ARRAY_ELEMENTS(" + argAsJSON + ")" + alias
		}
	}

	return g.baseUnnestSQL(expression)
}

// postgresBracketSQL parenthesizes a subscripted ARRAY: forms like ARRAY[1, 2, 3][3] aren't allowed.
func postgresBracketSQL(g *Generator, expression *Expr) string {
	if expression.This().IsA(KArray) {
		expression.Set("this", ParenExpr(expression.This(), false))
	}

	return g.baseBracketSQL(expression)
}

func postgresMatchagainstSQL(g *Generator, expression *Expr) string {
	this := g.sqlKey(expression, "this")
	var expressions []string
	for _, e := range expression.Expressions() {
		expressions = append(expressions, g.sql(e)+" @@ "+this)
	}
	sql := strings.Join(expressions, " OR ")
	if len(expressions) > 1 {
		return "(" + sql + ")"
	}
	return sql
}

// postgresWithProperties renders the WITH (...) properties, then ON COMMIT and TABLESPACE (in
// that order), which follow the WITH list unwrapped.
func postgresWithProperties(g *Generator, properties *Expr) string {
	var withProperties []*Expr
	var onCommit, tablespace []any
	for _, prop := range properties.Expressions() {
		switch {
		case prop.IsA(KOnCommitProperty):
			onCommit = append(onCommit, prop)
		case prop.IsA(KTableSpaceProperty):
			tablespace = append(tablespace, prop)
		default:
			withProperties = append(withProperties, prop)
		}
	}

	sql := g.baseWithProperties(New(KProperties, "expressions", withProperties))
	postSQL := g.expressions(nil, exprsOpts{sqls: append(onCommit, tablespace...), hasSqls: true, sep: strp2(" "), noIndent: true})
	if postSQL == "" {
		return sql
	}
	sep := ""
	if sql != "" {
		sep = " "
	}
	return sql + g.segSep(postSQL, sep)
}

func postgresAltersetSQL(g *Generator, expression *Expr) string {
	exprs := g.expressions(expression, exprsOpts{flat: true})
	if exprs != "" {
		exprs = "(" + exprs + ")"
	}

	accessMethod := g.sqlKey(expression, "access_method")
	if accessMethod != "" {
		accessMethod = "ACCESS METHOD " + accessMethod
	}
	tablespace := g.sqlKey(expression, "tablespace")
	if tablespace != "" {
		tablespace = "TABLESPACE " + tablespace
	}
	option := g.sqlKey(expression, "option")

	return "SET " + exprs + accessMethod + tablespace + option
}

func postgresDatatypeSQL(g *Generator, expression *Expr) string {
	if DataTypeIsType(expression, []any{DT_ARRAY}, false) {
		if len(expression.Expressions()) > 0 {
			values := g.expressions(expression, exprsOpts{key: "values", flat: true})
			return g.expressions(expression, exprsOpts{flat: true}) + "[" + values + "]"
		}
		return "ARRAY"
	}

	if DataTypeIsType(expression, []any{DT_ENUM}, false) {
		return "ENUM (" + g.expressions(expression, exprsOpts{flat: true}) + ")"
	}

	if DataTypeIsType(expression, []any{DT_DOUBLE, DT_FLOAT}, false) && len(expression.Expressions()) > 0 {
		// Postgres doesn't support precision for REAL and DOUBLE PRECISION types
		return "FLOAT(" + g.expressions(expression, exprsOpts{flat: true}) + ")"
	}

	return g.baseDatatypeSQL(expression)
}

func postgresCastSQL(g *Generator, expression *Expr, safePrefix string) string {
	this := expression.This()

	// Postgres casts DIV() to decimal for transpilation but when roundtripping it's superfluous
	if this.IsA(KIntDiv) && expression.ArgE("to").Equal(New(KDataType, "this", DT_DECIMAL)) {
		return g.sql(this)
	}

	return g.baseCastSQL(expression, safePrefix)
}

func postgresArraySQL(g *Generator, expression *Expr) string {
	exprs := expression.Expressions()
	funcName := g.normalizeFunc("ARRAY")

	if seqGet(exprs, 0).IsA(KQuery) {
		return funcName + "(" + g.sql(exprs[0]) + ")"
	}

	return funcName + inlineArraySQL(g, expression)
}

func postgresComputedcolumnconstraintSQL(g *Generator, expression *Expr) string {
	return "GENERATED ALWAYS AS (" + g.sqlKey(expression, "this") + ") STORED"
}

func postgresIsasciiSQL(g *Generator, expression *Expr) string {
	return "(" + g.sql(expression.Arg("this")) + " ~ '^[[:ascii:]]*$')"
}

func postgresIgnorenullsSQL(g *Generator, expression *Expr) string {
	if sql, ok := arrayAggIgnoreNullsSQL(g, expression); ok {
		return sql
	}
	// https://www.postgresql.org/docs/current/functions-window.html
	g.unsupported("PostgreSQL does not support IGNORE NULLS.")
	return g.sql(expression.Arg("this"))
}

func postgresRespectnullsSQL(g *Generator, expression *Expr) string {
	// https://www.postgresql.org/docs/current/functions-window.html
	g.unsupported("PostgreSQL does not support RESPECT NULLS.")
	return g.sql(expression.Arg("this"))
}

func postgresCurrentschemaSQL(g *Generator, expression *Expr) string {
	dhUnsupportedArgs(g, expression, "this")
	return "CURRENT_SCHEMA"
}

func postgresIntervalSQL(g *Generator, expression *Expr) string {
	unit := pyLower(expression.Text("unit"))

	this := expression.This()
	if g.d.Name == "postgres" && (unit == "day" || unit == "days") && expression.MetaGet("duckdb_unit_constructor") == true {
		// DuckDB truncates the quantity before constructing a whole-day interval.
		if this.IsString() {
			this = CastExpr(this, DT_DECIMAL, true, nil)
		}
		expression.Set("this", New(KTrunc, "this", this.Unnest()))
	}
	if strings.HasPrefix(unit, "quarter") && this.IsA(KLiteral) {
		n := postgresPyInt(this)
		n = new(big.Int).Mul(n, postgresBigInt3)
		this.Replace(LiteralString(n.String()))
		expression.ArgE("unit").Replace(VarChecked("MONTH"))
	}

	return g.baseIntervalSQL(expression)
}

func postgresPlaceholderSQL(g *Generator, expression *Expr) string {
	if expression.ArgB("jdbc") {
		return "?"
	}

	this := ""
	if expression.ArgB("this") {
		this = "(" + expression.Name() + ")"
	}
	return g.s.NAMED_PLACEHOLDER_TOKEN + this + "s"
}

func postgresArraycontainsSQL(g *Generator, expression *Expr) string {
	// Convert DuckDB's LIST_CONTAINS(array, value) to PostgreSQL
	// DuckDB behavior:
	//   - LIST_CONTAINS([1,2,3], 2) -> true
	//   - LIST_CONTAINS([1,2,3], 4) -> false
	//   - LIST_CONTAINS([1,2,NULL], 4) -> false (not NULL)
	//   - LIST_CONTAINS([1,2,3], NULL) -> NULL
	//
	// PostgreSQL equivalent: CASE WHEN value IS NULL THEN NULL
	//                            ELSE COALESCE(value = ANY(array), FALSE) END
	value := expression.Expression()
	array := expression.This()

	coalesceExpr := New(
		KCoalesce,
		"this", dhBinop(KEQ, value, New(KAny, "this", New(KParen, "this", array))),
		"expressions", []*Expr{Boolean(false)},
	)

	caseExpr := New(KCase)
	caseExpr.Append("ifs", New(KIf, "this", New(KIs, "this", value, "expression", Null()), "true", Null()))
	caseExpr.Set("default", coalesceExpr)

	return g.sql(caseExpr)
}
