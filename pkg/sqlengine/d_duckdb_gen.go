package sqlengine

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var duckdbNameField = regexp.MustCompile(`%%|%[AB]`)

func duckdbCustomizeGenerator(d *Dialect) {
	G := d.G

	// Only the base after-HAVING modifiers apply: CLUSTER BY, DISTRIBUTE BY and SORT BY are
	// dropped. USING SAMPLE follows them, after QUALIFY and before ORDER BY and LIMIT.
	for _, k := range []string{"cluster", "distribute", "sort"} {
		delete(G.AFTER_HAVING_MODIFIER_TRANSFORMS, k)
	}
	keys := make([]string, 0, len(G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS)+1)
	for _, k := range G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS {
		if k != "cluster" && k != "distribute" && k != "sort" {
			keys = append(keys, k)
		}
	}
	G.AFTER_HAVING_MODIFIER_TRANSFORMS["sample"] = func(g *Generator, e *Expr) string { return g.sqlKey(e, "sample") }
	G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS = append(keys, "sample")

	dateDelta := duckdbDateDeltaToBinaryIntervalOp(true)

	T := G.TRANSFORMS
	T[KAnyValue] = duckdbAnyvalueSQL
	T[KAnonymous] = func(g *Generator, e *Expr) string {
		if e.MetaGet("set_returning_matches") != true {
			return g.anonymousSQL(e)
		}
		// DuckDB's namesake returns a boolean. Expand matches instead, so a
		// miss (including NULL input) produces no row rather than a false row.
		args := e.Expressions()
		parent := e.Parent()
		if parent.IsA(KAlias) {
			parent = parent.Parent()
		}
		global := len(args) == 3 && args[2].IsString() && args[2].ThisS() == "g"
		if !parent.IsA(KSelect) || (len(args) != 2 && !global) || !args[1].IsString() {
			panic(&UnsupportedError{Msg: "DuckDB requires a projected regexp_matches with a literal pattern and optional 'g' flag"})
		}
		re, err := regexp.Compile(args[1].ThisS())
		if err != nil || re.NumSubexp() > 1 || strings.ContainsAny(args[1].ThisS(), "?|{*") {
			panic(&UnsupportedError{Msg: "DuckDB cannot preserve this regexp_matches capture pattern"})
		}
		matches := g.fn("REGEXP_EXTRACT_ALL", args[0], args[1], LiteralInt(re.NumSubexp()), LiteralString("s"))
		if !global {
			matches = g.fn("LIST_SLICE", matches, LiteralInt(1), LiteralInt(1))
		}
		// Wrap before unnesting: shorter projections are padded with NULL, not [NULL].
		x := ToIdentifier("x", nil)
		array := New(KArray, "expressions", []*Expr{x.Copy()})
		wrap := New(KLambda, "this", array, "expressions", []*Expr{x})
		return g.fn("UNNEST", g.fn("LIST_TRANSFORM", matches, wrap))
	}
	T[KApproxDistinct] = approxCountDistinctSQL
	T[KBoolnot] = duckdbBoolnotSQL
	T[KBooland] = duckdbBoolandSQL
	T[KBoolor] = duckdbBoolorSQL
	T[KArray] = transformPreprocess([]func(*Expr) *Expr{transformInheritStructFieldNames}, inlineArrayUnlessQuery)
	T[KArrayAppend] = arrayAppendSQL("LIST_APPEND", false)
	T[KArrayCompact] = arrayCompactSQL
	T[KArrayConstructCompact] = func(g *Generator, e *Expr) string {
		return g.sql(New(KArrayCompact, "this", New(KArray, "expressions", e.Expressions())))
	}
	T[KArrayConcat] = arrayConcatSQL("LIST_CONCAT")
	T[KArrayContains] = duckdbArrayContainsSQL
	T[KArrayOverlaps] = duckdbArrayOverlapsSQL
	T[KArrayFilter] = renameFunc("LIST_FILTER")
	T[KArrayInsert] = duckdbArrayInsertSQL
	T[KArrayPosition] = func(g *Generator, e *Expr) string {
		if e.ArgB("zero_based") {
			return g.sql(New(
				KSub,
				"this", New(KArrayPosition, "this", e.This(), "expression", e.Expression()),
				"expression", LiteralInt(1),
			))
		}
		return g.fn("ARRAY_POSITION", e.Arg("this"), e.Arg("expression"))
	}
	T[KArrayRemoveAt] = duckdbArrayRemoveAtSQL
	T[KArrayRemove] = removeFromArrayUsingFilter
	T[KArraySort] = duckdbArraySortSQL
	T[KArrayPrepend] = arrayAppendSQL("LIST_PREPEND", true)
	T[KArraySum] = renameFunc("LIST_SUM")
	T[KArrayMax] = renameFunc("LIST_MAX")
	T[KArrayMin] = renameFunc("LIST_MIN")
	T[KBase64DecodeBinary] = func(g *Generator, e *Expr) string { return duckdbBase64DecodeSQL(g, e, false) }
	T[KBase64DecodeString] = func(g *Generator, e *Expr) string { return duckdbBase64DecodeSQL(g, e, true) }
	T[KBitwiseAnd] = func(g *Generator, e *Expr) string { return duckdbBitwiseOp(g, e, "&") }
	T[KBitwiseAndAgg] = duckdbBitwiseAggSQL
	T[KBitwiseCount] = renameFunc("BIT_COUNT")
	T[KBitwiseLeftShift] = duckdbBitshiftSQL
	T[KBitwiseOr] = func(g *Generator, e *Expr) string { return duckdbBitwiseOp(g, e, "|") }
	T[KBitwiseOrAgg] = duckdbBitwiseAggSQL
	T[KBitwiseRightShift] = duckdbBitshiftSQL
	T[KCast] = func(g *Generator, e *Expr) string {
		if genDIsType(e, DT_TEXT, DT_VARCHAR) {
			// PostgreSQL drops fixed-width padding on conversion back to text.
			if src := e.This().Unnest(); genDIsType(src, DT_CHAR) && src.MetaGet("bounded_text") == true {
				text := g.fn("RTRIM", src, LiteralString(" "))
				if e.MetaGet("bounded_text") == true {
					return g.fn("LEFT", text, e.ArgE("to").Expressions()[0].This())
				}
				return text
			}
		}
		if e.MetaGet("bounded_text") != true {
			return g.castSQL(e, "")
		}
		// DuckDB ignores TEXT(n). RPAD also truncates overlong strings.
		width := e.ArgE("to").Expressions()[0].This()
		text := g.fn("CAST", g.sql(e.This())+" AS TEXT")
		if genDIsType(e, DT_CHAR) {
			return g.fn("RPAD", text, width, LiteralString(" "))
		}
		return g.fn("LEFT", text, width)
	}
	T[KBitwiseXorAgg] = duckdbBitwiseAggSQL
	T[KCommentColumnConstraint] = noCommentColumnConstraintSQL
	T[KCorr] = func(g *Generator, e *Expr) string { return duckdbCorrSQL(g, e) }
	T[KCosineDistance] = renameFunc("LIST_COSINE_DISTANCE")
	T[KCurrentTime] = func(g *Generator, e *Expr) string { return "CURRENT_TIME" }
	T[KCurrentSchemas] = func(g *Generator, e *Expr) string {
		arg := e.This()
		if arg == nil {
			arg = Boolean(true)
		}
		return g.fn("current_schemas", arg)
	}
	T[KCurrentTimestamp] = func(g *Generator, e *Expr) string {
		if e.ArgB("sysdate") {
			return g.sql(New(KAtTimeZone, "this", VarExpr("CURRENT_TIMESTAMP"), "zone", LiteralString("UTC")))
		}
		return "CURRENT_TIMESTAMP"
	}
	T[KCurrentVersion] = renameFunc("version")
	T[KLocaltime] = func(g *Generator, e *Expr) string {
		duckdbUnsupportedArgs(g, e, "this")
		return "LOCALTIME"
	}
	T[KDayOfMonth] = renameFunc("DAYOFMONTH")
	T[KRound] = duckdbRoundSQL
	T[KDayOfWeek] = dayOfWeekSQL(true, dayOfWeekFunc("DAYOFWEEK"))
	T[KDayOfWeekIso] = renameFunc("ISODOW")
	T[KDayOfYear] = renameFunc("DAYOFYEAR")
	T[KDayname] = func(g *Generator, e *Expr) string {
		if e.ArgB("abbreviated") {
			return g.fn("STRFTIME", e.Arg("this"), LiteralString("%a"))
		}
		return g.fn("DAYNAME", e.Arg("this"))
	}
	T[KMonthname] = func(g *Generator, e *Expr) string {
		if e.ArgB("abbreviated") {
			return g.fn("STRFTIME", e.Arg("this"), LiteralString("%b"))
		}
		return g.fn("MONTHNAME", e.Arg("this"))
	}
	T[KDataType] = duckdbDatatypeSQL
	T[KDate] = duckdbDateSQL
	T[KDateAdd] = dateDelta
	T[KDateFromParts] = duckdbDateFromPartsSQL
	T[KDateSub] = dateDelta
	T[KDateDiff] = duckdbDateDiffSQL
	T[KDateStrToDate] = datestrtodateSQL
	T[KDatetime] = noDatetimeSQL
	T[KDatetimeDiff] = duckdbDateDiffSQL
	T[KDatetimeSub] = dateDelta
	T[KDatetimeAdd] = dateDelta
	T[KDateToDi] = func(g *Generator, e *Expr) string {
		return "CAST(STRFTIME(" + g.sqlKey(e, "this") + ", " + g.d.S.DATEINT_FORMAT + ") AS INT)"
	}
	T[KDecode] = func(g *Generator, e *Expr) string { return encodeDecodeSQL(g, e, "DECODE", false) }
	T[KHexDecodeString] = func(g *Generator, e *Expr) string {
		return g.sql(New(KDecode, "this", New(KUnhex, "this", e.This())))
	}
	T[KDiToDate] = func(g *Generator, e *Expr) string {
		return "CAST(STRPTIME(CAST(" + g.sqlKey(e, "this") + " AS TEXT), " + g.d.S.DATEINT_FORMAT + ") AS DATE)"
	}
	T[KEncode] = func(g *Generator, e *Expr) string { return encodeDecodeSQL(g, e, "ENCODE", false) }
	T[KEqualNull] = func(g *Generator, e *Expr) string {
		return g.sql(New(KNullSafeEQ, "this", e.This(), "expression", e.Expression()))
	}
	T[KEuclideanDistance] = renameFunc("LIST_DISTANCE")
	T[KGenerateDateArray] = duckdbGenerateDatetimeArraySQL
	T[KGenerateSeries] = generateSeriesSQL("GENERATE_SERIES", "RANGE")
	T[KGenerateTimestampArray] = duckdbGenerateDatetimeArraySQL
	T[KGetbit] = getbitSQL
	T[KGroupConcat] = func(g *Generator, e *Expr) string {
		return groupconcatSQL(g, e, "LISTAGG", ",", false, false)
	}
	T[KExplode] = renameFunc("UNNEST")
	T[KIcebergProperty] = func(g *Generator, e *Expr) string { return "" }
	T[KIntDiv] = func(g *Generator, e *Expr) string { return g.binary(e, "//") }
	T[KIsInf] = renameFunc("ISINF")
	T[KIsNan] = renameFunc("ISNAN")
	T[KIsNullValue] = func(g *Generator, e *Expr) string {
		return g.sql(duckdbEQ(duckdbFunc("JSON_TYPE", e.This()), LiteralString("NULL")))
	}
	T[KIsArray] = func(g *Generator, e *Expr) string {
		return g.sql(duckdbEQ(duckdbFunc("JSON_TYPE", e.This()), LiteralString("ARRAY")))
	}
	T[KCeil] = duckdbCeilFloor
	T[KFloor] = duckdbCeilFloor
	T[KJSONBExists] = renameFunc("JSON_EXISTS")
	T[KJSONExtract] = duckdbArrowJSONExtractSQL
	T[KJSONExtractArray] = duckdbJSONExtractValueArraySQL
	T[KJSONFormat] = duckdbJSONFormatSQL
	T[KJSONValueArray] = duckdbJSONExtractValueArraySQL
	T[KLateral] = duckdbExplodeToUnnestSQL
	T[KLogicalOr] = func(g *Generator, e *Expr) string { return g.fn("BOOL_OR", duckdbCastToBoolean(e.This())) }
	T[KLogicalAnd] = func(g *Generator, e *Expr) string { return g.fn("BOOL_AND", duckdbCastToBoolean(e.This())) }
	T[KSelect] = transformPreprocess([]func(*Expr) *Expr{
		duckdbConnectByToRecursiveCte,
		duckdbSeqToRangeInGenerator,
	}, nil)
	T[KSeq1] = func(g *Generator, e *Expr) string { return duckdbSeqSQL(g, e, 1) }
	T[KSeq2] = func(g *Generator, e *Expr) string { return duckdbSeqSQL(g, e, 2) }
	T[KSeq4] = func(g *Generator, e *Expr) string { return duckdbSeqSQL(g, e, 4) }
	T[KSeq8] = func(g *Generator, e *Expr) string { return duckdbSeqSQL(g, e, 8) }
	T[KBoolxorAgg] = duckdbBoolxorAggSQL
	T[KMakeInterval] = func(g *Generator, e *Expr) string { return noMakeIntervalSQL(g, e, " ") }
	T[KInitcap] = duckdbInitcapSQL
	T[KMax] = renameFunc("MAX")
	T[KMin] = renameFunc("MIN")
	T[KMD5Digest] = func(g *Generator, e *Expr) string { return g.fn("UNHEX", g.fn("MD5", e.This())) }
	T[KSHA] = func(g *Generator, e *Expr) string { return duckdbShaSQL(g, e, "SHA1", false) }
	T[KSHA1Digest] = func(g *Generator, e *Expr) string { return duckdbShaSQL(g, e, "SHA1", true) }
	T[KSHA2] = func(g *Generator, e *Expr) string { return duckdbShaSQL(g, e, "SHA256", false) }
	T[KSHA2Digest] = func(g *Generator, e *Expr) string { return duckdbShaSQL(g, e, "SHA256", true) }
	T[KMonthsBetween] = monthsBetweenSQL
	T[KNextDay] = duckdbDayNavigationSQL
	T[KPercentileCont] = renameFunc("QUANTILE_CONT")
	T[KPercentileDisc] = renameFunc("QUANTILE_DISC")
	// DuckDB doesn't allow qualified columns inside of PIVOT expressions.
	// See: https://github.com/duckdb/duckdb/blob/671faf92411182f81dce42ac43de8bfb05d9909e/src/planner/binder/tableref/bind_pivot.cpp#L61-L62
	T[KPivot] = transformPreprocess([]func(*Expr) *Expr{transformUnqualifyColumns}, nil)
	T[KPreviousDay] = duckdbDayNavigationSQL
	T[KRegexpILike] = func(g *Generator, e *Expr) string {
		return g.fn("REGEXP_MATCHES", e.Arg("this"), e.Arg("expression"), LiteralString("i"))
	}
	T[KRegexpSplit] = renameFunc("STR_SPLIT_REGEX")
	T[KRegrValx] = duckdbRegrValSQL
	T[KRegrValy] = duckdbRegrValSQL
	T[KReturn] = func(g *Generator, e *Expr) string { return g.sqlKey(e, "this") }
	T[KReturnsProperty] = func(g *Generator, e *Expr) string {
		if e.This().IsA(KSchema) {
			return "TABLE"
		}
		return ""
	}
	T[KStrToUnix] = func(g *Generator, e *Expr) string {
		return g.fn("EPOCH", g.fn("STRPTIME", e.This(), duckdbOptStr(g.formatTime(e, nil, nil))))
	}
	T[KStruct] = duckdbStructSQL
	T[KTransform] = renameFunc("LIST_TRANSFORM")
	T[KTimeAdd] = dateDelta
	T[KTimeSub] = dateDelta
	T[KTime] = noTimeSQL
	T[KTimeDiff] = duckdbTimediffSQL
	T[KTimestamp] = noTimestampSQL
	T[KTimestampAdd] = dateDelta
	T[KTimestampDiff] = func(g *Generator, e *Expr) string {
		return g.fn("DATE_DIFF", LiteralString(duckdbTimeUnitName(e)), e.Arg("expression"), e.Arg("this"))
	}
	T[KTimestampSub] = dateDelta
	T[KTimeStrToDate] = func(g *Generator, e *Expr) string {
		return g.sql(CastExpr(e.This(), DT_DATE, true, nil))
	}
	T[KTimeStrToTime] = func(g *Generator, e *Expr) string { return timestrtotimeSQL(g, e, false) }
	T[KTimeStrToUnix] = func(g *Generator, e *Expr) string {
		return g.fn("EPOCH", CastExpr(e.This(), DT_TIMESTAMP, true, nil))
	}
	T[KTimeToStr] = func(g *Generator, e *Expr) string {
		if f := e.ArgE("format"); f != nil {
			if pads, _ := f.MetaGet("pg_padding").([]bool); len(pads) > 0 {
				var parts []string
				format, _ := formatTime(f.ThisS(), g.d.S.INVERSE_TIME_MAPPING, g.d.inverseTimeTrie)
				start := 0
				for _, pos := range duckdbNameField.FindAllStringIndex(format, -1) {
					field := format[pos[0]:pos[1]]
					if field == "%%" || len(pads) == 0 {
						continue
					}
					pad := pads[0]
					pads = pads[1:]
					if !pad {
						continue
					}
					if pos[0] > start {
						parts = append(parts, g.fn("STRFTIME", e.This(), LiteralString(format[start:pos[0]])))
					}
					parts = append(parts, g.fn("RPAD", g.fn("STRFTIME", e.This(), LiteralString(field)), LiteralInt(9), LiteralString(" ")))
					start = pos[1]
				}
				if start > 0 {
					if start < len(format) {
						parts = append(parts, g.fn("STRFTIME", e.This(), LiteralString(format[start:])))
					}
					return "(" + strings.Join(parts, " || ") + ")"
				}
			}
		}
		if zone := e.ArgE("zone"); zone != nil && e.MetaGet("clickhouse_timezone") == true {
			format := strings.ReplaceAll(e.Text("format"), "%%", "")
			if strings.Contains(format, "%z") || strings.Contains(format, "%Z") {
				g.unsupported("DuckDB cannot retain the zone offset after converting to local time")
			}
			value := e.This().Unnest()
			now := value.IsA(KCurrentTimestamp) || value.IsA(KAnonymous) && strings.EqualFold(value.Name(), "now")
			var instant string
			if now || genDIsType(value, DT_TIMESTAMPTZ) {
				instant = g.sql(value)
			} else {
				g.unsupported("ClickHouse source time zone is unknown; assuming UTC for formatDateTime")
				instant = g.fn("TIMEZONE", LiteralString("UTC"), CastExpr(e.This(), DT_TIMESTAMP, true, nil))
			}
			return g.fn("STRFTIME", g.fn("TIMEZONE", zone, instant), duckdbOptStr(g.formatTime(e, nil, nil)))
		}
		if f := e.ArgE("format"); f.IsString() && f.MetaGet("sqlite_format") == "%s" {
			seconds := New(KFloor, "this", New(KTimeToUnix, "this", e.This()))
			return g.sql(CastExpr(CastExpr(seconds, DT_BIGINT, true, nil), DT_TEXT, true, nil))
		}
		return g.fn("STRFTIME", e.Arg("this"), duckdbOptStr(g.formatTime(e, nil, nil)))
	}
	T[KToBoolean] = duckdbToBooleanSQL
	T[KToVariant] = func(g *Generator, e *Expr) string {
		return g.sql(CastExpr(e.This(), duckdbDataTypeFromStr("VARIANT", MustDialect("duckdb")), true, nil))
	}
	T[KTimeToUnix] = renameFunc("EPOCH")
	T[KTsOrDiToDi] = func(g *Generator, e *Expr) string {
		return "CAST(SUBSTR(REPLACE(CAST(" + g.sqlKey(e, "this") + " AS TEXT), '-', ''), 1, 8) AS INT)"
	}
	T[KTsOrDsAdd] = dateDelta
	T[KTsOrDsDiff] = func(g *Generator, e *Expr) string {
		unit := "DAY"
		if u := e.Arg("unit"); truthy(u) {
			unit = duckdbPyStr(u)
		}
		return g.fn(
			"DATE_DIFF",
			LiteralString(unit),
			CastExpr(e.Expression(), DT_TIMESTAMP, true, nil),
			CastExpr(e.This(), DT_TIMESTAMP, true, nil),
		)
	}
	T[KUnixMicros] = func(g *Generator, e *Expr) string {
		return g.fn("EPOCH_US", duckdbImplicitDatetimeCast(e.This(), DT_DATE))
	}
	T[KUnixMillis] = func(g *Generator, e *Expr) string {
		return g.fn("EPOCH_MS", duckdbImplicitDatetimeCast(e.This(), DT_DATE))
	}
	T[KUnixSeconds] = func(g *Generator, e *Expr) string {
		return g.sql(duckdbCastAny(g.fn("EPOCH", duckdbImplicitDatetimeCast(e.This(), DT_DATE)), DT_BIGINT, true, nil))
	}
	T[KUnixToStr] = func(g *Generator, e *Expr) string {
		return g.fn("STRFTIME", g.fn("TO_TIMESTAMP", e.This()), duckdbOptStr(g.formatTime(e, nil, nil)))
	}
	T[KDatetimeTrunc] = func(g *Generator, e *Expr) string {
		this := CastExpr(e.This(), DT_DATETIME, true, nil)
		if weekStart := duckdbWeekTruncStartDow(e.ArgE("unit")); weekStart != 0 {
			return g.sql(duckdbWeekTruncOperand(e, duckdbBuildWeekTruncExpression(this, weekStart, true, false)))
		}
		return g.fn("DATE_TRUNC", unitToStr(e, "DAY"), this)
	}
	T[KUnixToTime] = duckdbUnixToTimeSQL
	T[KUnixToTimeStr] = func(g *Generator, e *Expr) string {
		return "CAST(TO_TIMESTAMP(" + g.sqlKey(e, "this") + ") AS TEXT)"
	}
	T[KVariancePop] = renameFunc("VAR_POP")
	T[KWeekOfYear] = renameFunc("WEEKOFYEAR")
	T[KYearOfWeek] = func(g *Generator, e *Expr) string {
		return g.sql(New(KExtract, "this", New(KVar, "this", "ISOYEAR"), "expression", e.This()))
	}
	T[KYearOfWeekIso] = func(g *Generator, e *Expr) string {
		return g.sql(New(KExtract, "this", New(KVar, "this", "ISOYEAR"), "expression", e.This()))
	}
	T[KXor] = duckdbXorSQL
	T[KJSONObjectAgg] = renameFunc("JSON_GROUP_OBJECT")
	T[KJSONBObjectAgg] = renameFunc("JSON_GROUP_OBJECT")
	T[KDateBin] = renameFunc("TIME_BUCKET")
	T[KLastDay] = duckdbLastDaySQL

	// Per-kind methods that only DuckDB defines (dispatched after TRANSFORMS).
	M := G.methods
	M[KTriggerProperties] = triggerPropertiesSQL(triggerSupport{statementLevel: true, referencing: true})
	M[KTimeSlice] = duckdbTimesliceSQL
	M[KBitmapBucketNumber] = duckdbBitmapbucketnumberSQL
	M[KBitmapBitPosition] = duckdbBitmapbitpositionSQL
	M[KBitmapConstructAgg] = duckdbBitmapconstructaggSQL
	M[KGetIgnoreCase] = func(g *Generator, e *Expr) string {
		g.unsupported("DuckDB does not support the GET_IGNORE_CASE() function")
		return g.functionFallbackSQL(e)
	}
	M[KCompress] = func(g *Generator, e *Expr) string {
		g.unsupported("DuckDB does not support the COMPRESS() function")
		return g.functionFallbackSQL(e)
	}
	M[KEncrypt] = func(g *Generator, e *Expr) string {
		g.unsupported("ENCRYPT is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KDecrypt] = func(g *Generator, e *Expr) string {
		funcName := "DECRYPT"
		if e.ArgB("safe") {
			funcName = "TRY_DECRYPT"
		}
		g.unsupported(funcName + " is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KDecryptRaw] = func(g *Generator, e *Expr) string {
		funcName := "DECRYPT_RAW"
		if e.ArgB("safe") {
			funcName = "TRY_DECRYPT_RAW"
		}
		g.unsupported(funcName + " is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KEncryptRaw] = func(g *Generator, e *Expr) string {
		g.unsupported("ENCRYPT_RAW is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KParseUrl] = func(g *Generator, e *Expr) string {
		g.unsupported("PARSE_URL is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KParseIp] = func(g *Generator, e *Expr) string {
		g.unsupported("PARSE_IP is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KDecompressString] = func(g *Generator, e *Expr) string {
		g.unsupported("DECOMPRESS_STRING is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KDecompressBinary] = func(g *Generator, e *Expr) string {
		g.unsupported("DECOMPRESS_BINARY is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KJarowinklerSimilarity] = duckdbJarowinklersimilaritySQL
	M[KRandstr] = duckdbRandstrSQL
	M[KReduce] = duckdbReduceSQL
	M[KZipf] = duckdbZipfSQL
	M[KToBinary] = duckdbTobinarySQL
	M[KGenerator] = duckdbGeneratorSQL
	M[KGreatest] = duckdbGreatestLeastSQL
	M[KLeast] = duckdbGreatestLeastSQL
	M[KSoundex] = func(g *Generator, e *Expr) string {
		g.unsupported("SOUNDEX is not supported in DuckDB")
		return g.fn("SOUNDEX", e.Arg("this"))
	}
	M[KSortArray] = duckdbSortarraySQL
	M[KApproxTopK] = func(g *Generator, e *Expr) string {
		g.unsupported("APPROX_TOP_K cannot be transpiled to DuckDB due to incompatible return types. ")
		return g.functionFallbackSQL(e)
	}
	M[KStrPosition] = duckdbStrpositionSQL
	M[KSubstring] = duckdbSubstringSQL
	M[KParseTime] = duckdbParsetimeSQL
	M[KCheckJson] = duckdbCheckjsonSQL
	M[KUnicode] = duckdbUnicodeSQL
	M[KStripNullValue] = duckdbStripnullvalueSQL
	M[KTrunc] = duckdbTruncSQL
	M[KNormal] = duckdbNormalSQL
	M[KUniform] = duckdbUniformSQL
	M[KTimeFromParts] = duckdbTimefrompartsSQL
	M[KTimestampFromParts] = duckdbTimestampfrompartsSQL
	M[KTimestampLtzFromParts] = duckdbTimestampltzfrompartsSQL
	M[KTimestampTzFromParts] = duckdbTimestamptzfrompartsSQL
	M[KCountIf] = duckdbCountifSQL
	M[KLike] = func(g *Generator, e *Expr) string {
		if e.MetaGet("sqlite_ascii") == true {
			if escape := e.Parent(); escape.IsA(KEscape) && (!escape.Expression().IsString() || strings.ToLower(escape.Expression().ThisS()) != strings.ToUpper(escape.Expression().ThisS())) {
				g.unsupported("SQLite ASCII folding with an explicit LIKE escape may differ in DuckDB")
			} else {
				e = duckdbFoldASCII(e)
			}
		}
		if e.MetaGet("implicit_backslash_escape") == true {
			like := e.Copy()
			delete(like.Meta(), "implicit_backslash_escape")
			return g.sql(New(KEscape, "this", like, "expression", LiteralString(`\`)))
		}
		return g.likeSQL(e, nil)
	}
	M[KILike] = M[KLike]
	M[KLength] = duckdbLengthSQL
	M[KBitLength] = duckdbBitlengthSQL
	M[KCollation] = func(g *Generator, e *Expr) string {
		g.unsupported("COLLATION function is not supported by DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KRegexpCount] = duckdbRegexpcountSQL
	M[KRegexpReplace] = duckdbRegexpreplaceSQL
	M[KRegexpLike] = duckdbRegexplikeSQL
	M[KRegexpFullMatch] = duckdbRegexpfullmatchSQL
	M[KLevenshtein] = duckdbLevenshteinSQL
	M[KMinhash] = duckdbMinhashSQL
	M[KMinhashCombine] = duckdbMinhashcombineSQL
	M[KApproximateSimilarity] = duckdbApproximatesimilaritySQL
	M[KArrayUniqueAgg] = duckdbArrayuniqueaggSQL
	M[KArrayUnionAgg] = func(g *Generator, e *Expr) string {
		g.unsupported("ARRAY_UNION_AGG is not supported in DuckDB")
		return g.functionFallbackSQL(e)
	}
	M[KArrayDistinct] = duckdbArraydistinctSQL
	M[KArrayIntersect] = duckdbArrayintersectSQL
	M[KArrayExcept] = duckdbArrayexceptSQL
	M[KArraySlice] = duckdbArraysliceSQL
	M[KArraysZip] = duckdbArrayszipSQL
	M[KLower] = func(g *Generator, e *Expr) string {
		resultSQL := g.fn("LOWER", duckdbCastToVarchar(e.This()))
		return duckdbGenWithCastToBlob(g, e, resultSQL)
	}
	M[KUpper] = func(g *Generator, e *Expr) string {
		resultSQL := g.fn("UPPER", duckdbCastToVarchar(e.This()))
		return duckdbGenWithCastToBlob(g, e, resultSQL)
	}
	M[KReverse] = func(g *Generator, e *Expr) string {
		resultSQL := g.fn("REVERSE", duckdbCastToVarchar(e.This()))
		return duckdbGenWithCastToBlob(g, e, resultSQL)
	}
	M[KLeft] = func(g *Generator, e *Expr) string { return duckdbLeftRightSQL(g, e, "LEFT") }
	M[KRight] = func(g *Generator, e *Expr) string { return duckdbLeftRightSQL(g, e, "RIGHT") }
	M[KStuff] = duckdbStuffSQL
	M[KByteLength] = duckdbBytelengthSQL
	M[KBase64Encode] = duckdbBase64encodeSQL
	M[KReplace] = duckdbReplaceSQL
	M[KObjectInsert] = duckdbObjectinsertSQL
	M[KMapCat] = func(g *Generator, e *Expr) string {
		result := duckdbReplacePlaceholders(duckdbMapcatTemplate.get().Copy(), map[string]*Expr{
			"map1": e.This(),
			"map2": e.Expression(),
		})
		return g.sql(result)
	}
	M[KMapContainsKey] = func(g *Generator, e *Expr) string {
		return g.fn("ARRAY_CONTAINS", duckdbFunc("MAP_KEYS", e.ArgE("key")), e.Arg("this"))
	}
	M[KMapDelete] = duckdbMapdeleteSQL
	M[KMapPick] = duckdbMappickSQL
	M[KMapSize] = func(g *Generator, e *Expr) string { return g.fn("CARDINALITY", e.Arg("this")) }
	M[KMapInsert] = duckdbMapinsertSQL
	M[KStartsWith] = func(g *Generator, e *Expr) string {
		return g.fn("STARTS_WITH", duckdbCastToVarchar(e.This()), duckdbCastToVarchar(e.Expression()))
	}
	M[KSplit] = duckdbSplitSQL
	M[KSplitPart] = duckdbSplitpartSQL
	M[KArrayToString] = duckdbArraytostringSQL
	M[KRegexpExtract] = duckdbRegexpExtractSQL
	M[KRegexpExtractAll] = duckdbRegexpExtractSQL
	M[KRegexpInstr] = duckdbRegexpinstrSQL
	M[KNumberToStr] = duckdbNumbertostrSQL
	M[KPosexplode] = duckdbPosexplodeSQL
	M[KAddMonths] = duckdbAddmonthsSQL
	M[KFormat] = duckdbFormatSQL
	M[KDateTrunc] = duckdbDatetruncSQL
	M[KTimestampTrunc] = duckdbTimestamptruncSQL
	M[KStrtok] = duckdbStrtokSQL
	M[KStrtokToArray] = duckdbStrtoktoarraySQL
	M[KApproxQuantile] = duckdbApproxquantileSQL
	M[KApproxQuantiles] = duckdbApproxquantilesSQL
	M[KJSONExtractScalar] = duckdbJsonextractscalarSQL

	H := &G.h
	H.tonumberSQL = duckdbTonumberSQL
	H.lambdaSQL = duckdbLambdaSQL
	H.afterLimitModifiers = duckdbAfterLimitModifiers
	H.showSQL = duckdbShowSQL
	H.installSQL = duckdbInstallSQL
	H.strtotimeSQL = duckdbStrtotimeSQL
	H.strtodateSQL = duckdbStrtodateSQL
	H.parsedatetimeSQL = duckdbParsedatetimeSQL
	H.tsordstotimeSQL = duckdbTsordstotimeSQL
	H.currentdateSQL = duckdbCurrentdateSQL
	H.parsejsonSQL = duckdbParsejsonSQL
	H.extractSQL = duckdbExtractSQL
	H.tablesampleSQL = duckdbTablesampleSQL
	H.joinSQL = duckdbJoinSQL
	H.intervalSQL = duckdbIntervalSQL
	H.bracketSQL = duckdbBracketSQL
	H.withingroupSQL = duckdbWithingroupSQL
	H.chrSQL = duckdbChrSQL
	H.collateSQL = duckdbCollateSQL
	H.eqSQL = duckdbSQLiteComparison
	H.neqSQL = duckdbSQLiteComparison
	H.padSQL = duckdbPadSQL
	H.randSQL = duckdbRandSQL
	H.hexSQL = duckdbHexSQL
	H.bitwisexorSQL = duckdbBitwisexorSQL
	H.spaceSQL = duckdbSpaceSQL
	H.tablefromrowsSQL = duckdbTablefromrowsSQL
	H.unnestSQL = duckdbUnnestSQL
	H.ignorenullsSQL = duckdbIgnorenullsSQL
	H.respectnullsSQL = duckdbRespectnullsSQL
	H.concatwsSQL = duckdbConcatwsSQL
	H.autoincrementcolumnconstraintSQL = func(g *Generator, _ *Expr) string {
		g.unsupported("The AUTOINCREMENT column constraint is not supported by DuckDB")
		return ""
	}
	H.aliasesSQL = duckdbAliasesSQL
	H.selectSQL = func(g *Generator, e *Expr) string {
		// DuckDB folds even quoted names. Quoting harder cannot preserve the
		// binding of an outer reference to the second of two such columns.
		items := e.Expressions()
		for _, item := range items {
			if item.MetaGet("case_sensitive_output") != true {
				continue
			}
			seen := make(map[string]string, len(items))
			for _, projection := range items {
				id := postgresOutputIdentifier(projection)
				if id == nil {
					continue
				}
				name := id.Name()
				folded := strings.ToLower(name)
				if projection.MetaGet("case_sensitive_output") != true {
					name = folded
				}
				if prev, ok := seen[folded]; ok && prev != name {
					panic(&UnsupportedError{Msg: fmt.Sprintf("DuckDB cannot distinguish PostgreSQL columns %q and %q", prev, name)})
				}
				seen[folded] = name
			}
			break
		}
		return g.baseSelectSQL(e)
	}
	H.hexstringSQL = func(g *Generator, e *Expr, _ string) string {
		// UNHEX('FF') correctly produces blob \xFF in DuckDB
		return g.baseHexstringSQL(e, "UNHEX")
	}
	H.trimSQL = duckdbTrimSQL
	H.castSQL = duckdbCastSQL
	H.trycastSQL = duckdbTrycastSQL
	H.bitwisenotSQL = duckdbBitwisenotSQL
	H.notSQL = duckdbNotSQL
	H.windowSQL = duckdbWindowSQL
	H.filterSQL = duckdbFilterSQL
	H.uuidSQL = duckdbUuidSQL
	H.placeholderSQL = duckdbPlaceholderSQL
}

func duckdbUnsupportedArgs(g *Generator, e *Expr, args ...string) {
	for _, arg := range args {
		if e.ArgB(arg) {
			g.unsupported(fmt.Sprintf("Argument '%s' is not supported for expression '%s' when targeting %s.", arg, e.Kind().Name(), g.d.ClassName))
		}
	}
}

// duckdbOptStr maps a formatTime result to a Generator.fn argument: "" (no format) becomes nil,
// so the argument is omitted.
func duckdbOptStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func duckdbPyStr(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case *Expr:
		return exprSQL(x)
	case string:
		return x
	case bool:
		if x {
			return "True"
		}
		return "False"
	}
	return fmt.Sprint(v)
}

func duckdbTimeUnitName(e *Expr) string {
	return duckdbPyStr(e.Arg("unit"))
}

// duckdbRaw wraps an already generated SQL string in a Var so it can be placed in an expression
// list; a Var renders its text verbatim.
func duckdbRaw(sql string) *Expr { return New(KVar, "this", sql) }

func duckdbCastAny(x any, to any, copy bool, d *Dialect) *Expr {
	switch v := x.(type) {
	case string:
		return CastExpr(MaybeParse(v, KNone, "", nil), to, false, d)
	case *Expr:
		return CastExpr(v, to, copy, d)
	}
	panic(parsePanic{&ParseError{Msg: "SQL cannot be None"}})
}

func duckdbNonNil(xs ...*Expr) []*Expr {
	out := make([]*Expr, 0, len(xs))
	for _, x := range xs {
		if x != nil {
			out = append(out, x)
		}
	}
	return out
}

// duckdbArrayBagSQL renders a multiset (bag) array operation shared by ARRAY_EXCEPT and
// ARRAY_INTERSECTION: the elements of arr1 for which condition holds, or NULL when either array
// is NULL.
func duckdbArrayBagSQL(g *Generator, condition *Expr, arr1, arr2 *Expr) string {
	cond := New(KParen, "this", duckdbReplacePlaceholders(condition, map[string]*Expr{"arr1": arr1, "arr2": arr2}))
	return g.sql(duckdbReplacePlaceholders(duckdbArrayBagTemplate.get(), map[string]*Expr{
		"arr1": arr1, "arr2": arr2, "cond": cond,
	}))
}

// duckdbTimesliceSQL transforms Snowflake's TIME_SLICE into DuckDB's time_bucket, with an
// explicit origin (the slice's own, or Snowflake's epoch).
func duckdbTimesliceSQL(g *Generator, e *Expr) string {
	dateExpr := e.This()
	sliceLength := e.Expression()
	// Normalize unit aliases (e.g. W/WK/WOY -> WEEK) so the interval and origin agree
	unit := mapDatePart(e.ArgE("unit"), g.d)
	kind := pyUpper(e.Text("kind"))

	intervalExpr := New(KInterval, "this", sliceLength, "unit", unit)

	origin := e.ArgE("origin")
	if origin == nil {
		// Snowflake aligns to 1970-01-01; WEEK to the Monday of the epoch week (WEEK_START=0)
		if unit != nil && pyUpper(unit.Name()) == "WEEK" {
			origin = LiteralString("1969-12-29")
		} else {
			origin = LiteralString("1970-01-01")
		}
	}

	// A DATE origin keeps a DATE input a DATE; DuckDB widens it for TIMESTAMP inputs
	timeBucketExpr := duckdbFunc("time_bucket", intervalExpr, dateExpr, CastExpr(origin, DT_DATE, true, nil))

	if kind != "END" {
		return g.sql(timeBucketExpr)
	}

	addExpr := New(KAdd, "this", timeBucketExpr, "expression", intervalExpr.Copy())

	// If input is DATE type, cast result back to DATE to preserve type
	// DuckDB converts DATE to TIMESTAMP when adding intervals
	if duckdbIsType(dateExpr, DT_DATE) {
		return g.sql(CastExpr(addExpr, DT_DATE, true, nil))
	}

	return g.sql(addExpr)
}

// duckdbBitmapbucketnumberSQL renders BITMAP_BUCKET_NUMBER as integer arithmetic over
// 32768-bit buckets.
func duckdbBitmapbucketnumberSQL(g *Generator, e *Expr) string {
	value := e.This()

	positiveFormula := duckdbAdd(duckdbIntDiv(duckdbSub(value, 1), 32768), 1)
	nonPositiveFormula := duckdbIntDiv(value, 32768)

	caseExpr := duckdbWhen(duckdbCase(), New(KGT, "this", value, "expression", LiteralInt(0)), positiveFormula, true)
	caseExpr = duckdbElse(caseExpr, nonPositiveFormula, true)
	return g.sql(caseExpr)
}

// duckdbBitmapbitpositionSQL renders BITMAP_BIT_POSITION as the value's offset within its
// 32768-bit bucket.
func duckdbBitmapbitpositionSQL(g *Generator, e *Expr) string {
	this := e.This()

	return g.sql(New(
		KMod,
		"this", New(KParen, "this", New(
			KIf,
			"this", New(KGT, "this", this, "expression", LiteralInt(0)),
			"true", duckdbSub(this, LiteralInt(1)),
			"false", New(KAbs, "this", this),
		)),
		"expression", duckdbMaxBitPosition(),
	))
}

func duckdbBitmapconstructaggSQL(g *Generator, e *Expr) string {
	arg := e.This()
	return "(" + g.sql(duckdbReplacePlaceholders(duckdbBitmapConstructAggTemplate.get(), map[string]*Expr{"arg": arg})) + ")"
}

func duckdbJarowinklersimilaritySQL(g *Generator, e *Expr) string {
	this := e.This()
	expr := e.Expression()

	if e.ArgB("case_insensitive") {
		this = New(KUpper, "this", this)
		expr = New(KUpper, "this", expr)
	}

	result := duckdbFunc("JARO_WINKLER_SIMILARITY", this, expr)

	if e.ArgB("integer_scale") {
		result = CastExpr(duckdbMul(result, 100), "INTEGER", true, nil)
	}

	return g.sql(result)
}

// duckdbRandstrSQL transpiles Snowflake's RANDSTR to a DuckDB equivalent using deterministic
// hash-based randomness.
func duckdbRandstrSQL(g *Generator, e *Expr) string {
	length := e.This()
	generator := e.ArgE("generator")

	var seedValue *Expr
	if generator != nil {
		if generator.IsA(KRand) {
			seedValue = generator.This()
			if seedValue == nil {
				seedValue = generator
			}
		} else {
			seedValue = generator
		}
	} else {
		// No generator specified, use default seed (arbitrary but deterministic)
		seedValue = LiteralInt(duckdbRandstrSeed)
	}

	return "(" + g.sql(duckdbReplacePlaceholders(duckdbRandstrTemplate.get(), map[string]*Expr{
		"seed": seedValue, "length": length,
	})) + ")"
}

func duckdbReduceSQL(g *Generator, e *Expr) string {
	duckdbUnsupportedArgs(g, e, "finish")
	arrayArg := e.This()
	initialValue := e.ArgE("initial")
	mergeLambda := e.ArgE("merge")

	return g.fn("list_reduce", arrayArg, mergeLambda, initialValue)
}

// duckdbZipfSQL transpiles Snowflake's ZIPF to DuckDB using CDF-based inverse sampling.
func duckdbZipfSQL(g *Generator, e *Expr) string {
	s := e.This()
	n := e.ArgE("elementcount")
	gen := e.ArgE("gen")

	var randomExpr *Expr
	if !gen.IsA(KRand) {
		// (ABS(HASH(seed)) % 1000000) / 1000000.0
		randomExpr = New(
			KDiv,
			"this", New(KParen, "this", New(
				KMod,
				"this", New(KAbs, "this", New(KAnonymous, "this", "HASH", "expressions", []*Expr{gen.Copy()})),
				"expression", LiteralInt(1000000),
			)),
			"expression", LiteralNumber("1000000.0"),
		)
	} else {
		randomExpr = New(KRand)
	}

	return "(" + g.sql(duckdbReplacePlaceholders(duckdbZipfTemplate.get(), map[string]*Expr{
		"s": s, "n": n, "random_expr": randomExpr,
	})) + ")"
}

func duckdbTobinarySQL(g *Generator, e *Expr) string {
	value := e.This()
	formatArg := e.ArgE("format")
	isSafe := e.ArgB("safe")
	isBinary := duckdbIsBinary(e)

	if formatArg == nil && !isBinary {
		funcName := "TO_BINARY"
		if isSafe {
			funcName = "TRY_TO_BINARY"
		}
		return g.fn(funcName, value)
	}

	// Snowflake defaults to HEX encoding when no format is specified
	fmtName := "HEX"
	if formatArg != nil {
		fmtName = pyUpper(formatArg.Name())
	}

	var result string
	switch fmtName {
	case "UTF-8", "UTF8":
		// DuckDB ENCODE always uses UTF-8, no charset parameter needed
		result = g.fn("ENCODE", value)
	case "BASE64":
		result = g.fn("FROM_BASE64", value)
	case "HEX":
		result = g.fn("UNHEX", value)
	default:
		if isSafe {
			return g.sql(Null())
		}
		g.unsupported(fmt.Sprintf("format %s is not supported", fmtName))
		result = g.fn("TO_BINARY", value)
	}
	if isSafe {
		return "TRY(" + result + ")"
	}
	return result
}

func duckdbTonumberSQL(g *Generator, e *Expr) string {
	format := e.ArgE("format")
	precision := e.ArgE("precision")
	scale := e.ArgE("scale")

	if format == nil && precision != nil && scale != nil {
		to := "DECIMAL(" + precision.Name() + ", " + scale.Name() + ")"
		if e.ArgB("safe") {
			return g.sql(New(KTryCast, "this", e.This(), "to", DataTypeBuild(to, MustDialect("duckdb"), false, false)))
		}
		return g.sql(CastExpr(e.This(), to, true, MustDialect("duckdb")))
	}

	return g.baseTonumberSQL(e)
}

// duckdbGreatestLeastSQL renders GREATEST/LEAST with the source dialect's NULL behavior: native
// (NULL-ignoring) when ignore_nulls is set, otherwise NULL if any argument is NULL.
func duckdbGreatestLeastSQL(g *Generator, e *Expr) string {
	allArgs := append([]*Expr{e.This()}, e.Expressions()...)
	fallbackSQL := g.functionFallbackSQL(e)

	if e.ArgB("ignore_nulls") {
		return g.sql(fallbackSQL)
	}

	conds := make([]*Expr, 0, len(allArgs))
	for _, arg := range allArgs {
		conds = append(conds, duckdbIs(arg, Null()))
	}
	caseExpr := duckdbWhen(duckdbCase(), OrExprOpts(conds, false, true), Null(), false)
	caseExpr.Set("default", fallbackSQL)
	return g.sql(caseExpr)
}

func duckdbGeneratorSQL(g *Generator, e *Expr) string {
	rowcount := e.ArgE("rowcount")
	timeLimit := e.ArgE("time_limit")

	if timeLimit != nil {
		g.unsupported("GENERATOR TIMELIMIT parameter is not supported in DuckDB")
	}

	if rowcount == nil {
		g.unsupported("GENERATOR without ROWCOUNT is not supported in DuckDB")
		return g.fn("range", LiteralInt(0))
	}

	return g.fn("range", rowcount)
}

// duckdbLambdaSQL renders a lambda, using the `LAMBDA x : body` syntax from DuckDB 1.3 on and the
// arrow syntax before it.
func duckdbLambdaSQL(g *Generator, e *Expr, arrowSep string, wrap bool) string {
	prefix := ""
	if !duckdbVersionLT(g.d, 1, 3) {
		prefix = "LAMBDA "
		arrowSep = ":"
		wrap = false
	}

	lambdaSQL := g.baseLambdaSQL(e, arrowSep, wrap)
	return prefix + lambdaSQL
}

// duckdbAfterLimitModifiers returns the locking clauses; USING SAMPLE is rendered before ORDER BY.
func duckdbAfterLimitModifiers(g *Generator, e *Expr) []string {
	locks := g.expressions(e, exprsOpts{key: "locks", sep: strp2(" ")})
	if locks != "" {
		locks = " " + locks
	}
	return []string{locks}
}

func duckdbShowSQL(g *Generator, e *Expr) string {
	from := g.sqlKey(e, "from_")
	if from != "" {
		from = " FROM " + from
	}
	return "SHOW " + e.Name() + from
}

func duckdbSortarraySQL(g *Generator, e *Expr) string {
	arr := e.This()
	asc := e.ArgE("asc")
	if asc == nil {
		asc = Boolean(true)
	}
	nullsFirst := e.ArgE("nulls_first")
	if !asc.IsA(KBoolean) || (nullsFirst != nil && !nullsFirst.IsA(KBoolean)) {
		g.unsupported("LIST_SORT only takes literal orders")
		return g.fn("LIST_SORT", arr)
	}

	ascending := asc.ArgB("this")
	if nullsFirst == nil || !nullsFirst.ArgB("this") {
		if ascending {
			return g.fn("LIST_SORT", arr)
		}
		return g.fn("ARRAY_REVERSE_SORT", arr)
	}
	order := "ASC"
	if !ascending {
		order = "DESC"
	}
	return g.fn("LIST_SORT", arr, LiteralString(order), LiteralString("NULLS FIRST"))
}

// duckdbPlaceholderSQL renders a variable whose name is an identifier as $name, keeping its
// quotes.
func duckdbPlaceholderSQL(g *Generator, e *Expr) string {
	if e.This().IsA(KIdentifier) {
		return "$" + g.sqlKey(e, "this")
	}
	return g.basePlaceholderSQL(e)
}

func duckdbInstallSQL(g *Generator, e *Expr) string {
	force := ""
	if e.ArgB("force") {
		force = "FORCE "
	}
	this := g.sqlKey(e, "this")
	fromClause := ""
	if f := e.Arg("from_"); truthy(f) {
		// duckdbPyStr renders an expression with the default dialect
		fromClause = " FROM " + duckdbPyStr(f)
	}
	return force + "INSTALL " + this + fromClause
}

// duckdbStrpositionSQL renders STRPOS. Binary arguments are searched as hex strings and the
// position converted back to bytes; clamp_position maps non-positive positions to 1.
func duckdbStrpositionSQL(g *Generator, e *Expr) string {
	this := e.This()
	substr := e.ArgE("substr")
	position := e.ArgE("position")

	// For BINARY/BLOB: DuckDB's STRPOS doesn't support BLOB types
	// Convert to HEX strings, use STRPOS, then convert hex position to byte position
	if duckdbIsBinary(this) {
		hexStrpos := New(
			KStrPosition,
			"this", New(KHex, "this", this),
			"substr", New(KHex, "this", substr),
		)

		return g.sql(CastExpr(duckdbDiv(duckdbAdd(hexStrpos, 1), 2), DT_INT, true, nil))
	}

	if e.ArgB("clamp_position") && position != nil {
		e = e.Copy()
		e.Set("position", New(
			KIf,
			"this", New(KLTE, "this", position, "expression", LiteralInt(0)),
			"true", LiteralInt(1),
			"false", position.Copy(),
		))
	}

	return strpositionSQL(g, e, "STRPOS", false, false, true)
}

func duckdbSubstringSQL(g *Generator, e *Expr) string {
	if e.ArgB("zero_start") {
		start := e.ArgE("start")
		length := e.ArgE("length")

		if start != nil {
			start = New(KIf, "this", duckdbEQ(start, 0), "true", LiteralInt(1), "false", start)
		}
		if length != nil {
			length = New(KIf, "this", duckdbLT(length, 0), "true", LiteralInt(0), "false", length)
		}

		return g.fn("SUBSTRING", e.Arg("this"), start, length)
	}

	return g.functionFallbackSQL(e)
}

// duckdbStrptimeDefaultYear returns the value and format for STRPTIME, prefixing both with the
// default year when one is set. The format is nil (no format), a string or an expression.
func duckdbStrptimeDefaultYear(g *Generator, e *Expr) (*Expr, any) {
	value := e.This()
	formattedTime := duckdbOptStr(g.formatTime(e, nil, nil))

	if defaultYear := e.ArgE("default_year"); defaultYear != nil {
		value = New(KDPipe, "this", LiteralString(defaultYear.Name()+" "), "expression", value)
		formattedTime = New(KDPipe, "this", LiteralString("%Y "), "expression", formattedTime)
	}

	return value, formattedTime
}

func duckdbStrtotimeSQL(g *Generator, e *Expr) string {
	targetType := e.ArgE("target_type")
	needsTz := false
	if targetType != nil {
		t := targetType.Arg("this")
		needsTz = t == DT_TIMESTAMPLTZ || t == DT_TIMESTAMPTZ
	}

	value, formattedTime := duckdbStrptimeDefaultYear(g, e)

	if e.ArgB("safe") {
		castType := DT_TIMESTAMP
		if needsTz {
			castType = DT_TIMESTAMPTZ
		}
		return g.sql(duckdbCastAny(g.fn("TRY_STRPTIME", value, formattedTime), castType, true, nil))
	}

	baseSQL := g.fn("STRPTIME", value, formattedTime)
	if needsTz {
		return g.sql(duckdbCastAny(baseSQL, duckdbNewTypeExpr(DT_TIMESTAMPTZ), true, nil))
	}
	return baseSQL
}

func duckdbStrtodateSQL(g *Generator, e *Expr) string {
	value, formattedTime := duckdbStrptimeDefaultYear(g, e)
	functionName := "STRPTIME"
	if e.ArgB("safe") {
		functionName = "TRY_STRPTIME"
	}
	return g.sql(duckdbCastAny(g.fn(functionName, value, formattedTime), duckdbNewTypeExpr(DT_DATE), true, nil))
}

func duckdbParsedatetimeSQL(g *Generator, e *Expr) string {
	value, formattedTime := duckdbStrptimeDefaultYear(g, e)
	return g.fn("STRPTIME", value, formattedTime)
}

func duckdbParsetimeSQL(g *Generator, e *Expr) string {
	formattedTime := duckdbOptStr(g.formatTime(e, nil, nil))
	return g.sql(duckdbCastAny(g.fn("STRPTIME", e.This(), formattedTime), duckdbNewTypeExpr(DT_TIME), true, nil))
}

func duckdbTsordstotimeSQL(g *Generator, e *Expr) string {
	this := e.This()
	timeFormat := g.formatTime(e, nil, nil)
	safe := e.ArgB("safe")
	timeType := duckdbDataTypeFromStr("TIME", MustDialect("duckdb"))
	castExpr := KCast
	if safe {
		castExpr = KTryCast
	}

	if timeFormat != "" {
		funcName := "STRPTIME"
		if safe {
			funcName = "TRY_STRPTIME"
		}
		strptime := New(KAnonymous, "this", funcName, "expressions", []*Expr{this, duckdbRaw(timeFormat)})
		return g.sql(New(castExpr, "this", strptime, "to", timeType))
	}

	if this.IsA(KTsOrDsToTime) || duckdbIsType(this, DT_TIME) {
		return g.sql(this)
	}

	return g.sql(New(castExpr, "this", this, "to", timeType))
}

func duckdbCurrentdateSQL(g *Generator, e *Expr) string {
	if e.This() == nil {
		return "CURRENT_DATE"
	}

	expr := New(
		KCast,
		"this", New(KAtTimeZone, "this", New(KCurrentTimestamp), "zone", e.This()),
		"to", duckdbNewTypeExpr(DT_DATE),
	)
	return g.sql(expr)
}

func duckdbCheckjsonSQL(g *Generator, e *Expr) string {
	arg := e.This()
	c := duckdbWhen(duckdbCase(),
		OrExpr(duckdbIs(arg, Null()), duckdbEQ(arg, ""), duckdbFunc("json_valid", arg)),
		Null(), true)
	c = duckdbElse(c, LiteralString("Invalid JSON"), true)
	return g.sql(c)
}

func duckdbParsejsonSQL(g *Generator, e *Expr) string {
	arg := e.This()
	if e.ArgB("safe") {
		c := duckdbWhen(duckdbCase(), duckdbFunc("json_valid", arg), CastExpr(arg.Copy(), "JSON", true, nil), true)
		c = duckdbElse(c, Null(), true)
		return g.sql(c)
	}
	return g.fn("JSON", arg)
}

func duckdbUnicodeSQL(g *Generator, e *Expr) string {
	if e.ArgB("empty_is_zero") {
		c := duckdbWhen(duckdbCase(), duckdbEQ(e.This(), LiteralString("")), LiteralInt(0), true)
		c = duckdbElse(c, New(KAnonymous, "this", "UNICODE", "expressions", []*Expr{e.This()}), true)
		return g.sql(c)
	}

	return g.fn("UNICODE", e.Arg("this"))
}

func duckdbStripnullvalueSQL(g *Generator, e *Expr) string {
	c := duckdbWhen(duckdbCase(), duckdbEQ(duckdbFunc("json_type", e.This()), "NULL"), Null(), true)
	c = duckdbElse(c, e.This(), true)
	return g.sql(c)
}

func duckdbTruncSQL(g *Generator, e *Expr) string {
	decimals := e.ArgE("decimals")
	if e.ArgB("fractions_supported") && decimals != nil && !duckdbIsType(decimals, DT_INT) {
		decimals = CastExpr(decimals, DT_INT, true, MustDialect("duckdb"))
	}

	return g.fn("TRUNC", e.Arg("this"), decimals)
}

// duckdbNormalSQL transpiles Snowflake's NORMAL(mean, stddev, gen) to DuckDB using the
// Box-Muller transform.
func duckdbNormalSQL(g *Generator, e *Expr) string {
	mean := e.This()
	stddev := e.ArgE("stddev")
	gen := e.ArgE("gen")

	// Build two uniform random values [0, 1) for Box-Muller transform
	var u1, u2 *Expr
	if gen.IsA(KRand) && gen.This() == nil {
		u1 = New(KRand)
		u2 = New(KRand)
	} else {
		// Seeded: derive two values using HASH with different inputs
		seed := gen
		if gen.IsA(KRand) {
			seed = gen.This()
		}
		u1 = duckdbReplacePlaceholders(duckdbSeededRandomTemplate.get(), map[string]*Expr{"seed": seed})
		u2 = duckdbReplacePlaceholders(duckdbSeededRandomTemplate.get(), map[string]*Expr{
			"seed": New(KAdd, "this", seed.Copy(), "expression", LiteralInt(1)),
		})
	}

	return g.sql(duckdbReplacePlaceholders(duckdbNormalTemplate.get(), map[string]*Expr{
		"mean": mean, "stddev": stddev, "u1": u1, "u2": u2,
	}))
}

func duckdbUniformSQL(g *Generator, e *Expr) string {
	minVal := e.This()
	maxVal := e.Expression()
	gen := e.ArgE("gen")

	// Determine if result should be integer (both bounds are integers).
	// We do this to emulate Snowflake's behavior, INT -> INT, FLOAT -> FLOAT
	isIntResult := minVal.IsInt() && maxVal.IsInt()

	var randomExpr *Expr
	if !gen.IsA(KRand) {
		// Seed value: (ABS(HASH(seed)) % 1000000) / 1000000.0
		randomExpr = New(
			KDiv,
			"this", New(KParen, "this", New(
				KMod,
				"this", New(KAbs, "this", New(KAnonymous, "this", "HASH", "expressions", []*Expr{gen})),
				"expression", LiteralInt(1000000),
			)),
			"expression", LiteralNumber("1000000.0"),
		)
	} else {
		randomExpr = New(KRand)
	}

	// Build: min + random * (max - min [+ 1 for int])
	rangeExpr := New(KSub, "this", maxVal, "expression", minVal)
	if isIntResult {
		rangeExpr = New(KAdd, "this", rangeExpr, "expression", LiteralInt(1))
	}

	result := New(
		KAdd,
		"this", minVal,
		"expression", New(KMul, "this", randomExpr, "expression", New(KParen, "this", rangeExpr)),
	)

	if isIntResult {
		result = New(KCast, "this", New(KFloor, "this", result), "to", duckdbNewTypeExpr(DT_BIGINT))
	}

	return g.sql(result)
}

// duckdbTimefrompartsSQL renders TIME_FROM_PARTS as MAKE_TIME, folding nanoseconds into the
// seconds. When overflow is allowed and the parts may be out of range, it adds an INTERVAL to
// midnight instead.
func duckdbTimefrompartsSQL(g *Generator, e *Expr) string {
	nano := e.ArgE("nano")
	overflow := e.ArgB("overflow")

	// Snowflake's TIME_FROM_PARTS supports overflow
	if overflow {
		hour := e.ArgE("hour")
		minute := e.ArgE("min")
		sec := e.ArgE("sec")

		// Check if values are within normal ranges - use MAKE_TIME for efficiency
		if nano == nil && hour.IsInt() && minute.IsInt() && sec.IsInt() {
			hVal, _ := duckdbToPyInt(hour)
			mVal, _ := duckdbToPyInt(minute)
			sVal, _ := duckdbToPyInt(sec)
			if 0 <= hVal && hVal <= 23 && 0 <= mVal && mVal <= 59 && 0 <= sVal && sVal <= 59 {
				return renameFunc("MAKE_TIME")(g, e)
			}
		}

		if nano != nil {
			sec = duckdbAdd(sec, duckdbDiv(nano.Pop(), LiteralNumber("1000000000.0")))
		}

		totalSeconds := duckdbAdd(duckdbAdd(duckdbMul(hour, LiteralInt(3600)), duckdbMul(minute, LiteralInt(60))), sec)

		return g.sql(New(
			KAdd,
			"this", New(KCast, "this", LiteralString("00:00:00"), "to", duckdbNewTypeExpr(DT_TIME)),
			"expression", New(KInterval, "this", totalSeconds, "unit", VarExpr("SECOND")),
		))
	}

	if nano != nil {
		e.Set("sec", duckdbAdd(e.ArgE("sec"), duckdbDiv(nano.Pop(), LiteralNumber("1000000000.0"))))
	}

	return renameFunc("MAKE_TIME")(g, e)
}

func duckdbExtractSQL(g *Generator, e *Expr) string {
	this := e.This()
	datetimeExpr := e.Expression()

	// TIMESTAMPTZ extractions may produce different results between Snowflake and DuckDB
	// because Snowflake applies server timezone while DuckDB uses local timezone
	if duckdbIsType(datetimeExpr, DT_TIMESTAMPTZ, DT_TIMESTAMPLTZ) {
		g.unsupported("EXTRACT from TIMESTAMPTZ / TIMESTAMPLTZ may produce different results due to timezone handling differences")
	}

	partName := pyUpper(this.Name())

	if m, ok := g.s.EXTRACT_STRFTIME_MAPPINGS[partName]; ok {
		fmtStr, castType := m[0][0], m[1][0]

		// Problem: strftime doesn't accept TIME and there's no NANOSECOND function
		// So, for NANOSECOND with TIME, fallback to MICROSECOND * 1000
		isNanoTime := partName == "NANOSECOND" && duckdbIsType(datetimeExpr, DT_TIME, DT_TIMETZ)

		if isNanoTime {
			g.unsupported("Parameter NANOSECOND is not supported with TIME type in DuckDB")
			return g.sql(CastExpr(
				New(
					KMul,
					"this", New(KExtract, "this", VarExpr("MICROSECOND"), "expression", datetimeExpr),
					"expression", LiteralInt(1000),
				),
				duckdbDataTypeFromStr(castType, MustDialect("duckdb")),
				true, nil,
			))
		}

		// For NANOSECOND, cast to TIMESTAMP_NS to preserve nanosecond precision
		strftimeInput := datetimeExpr
		if partName == "NANOSECOND" {
			strftimeInput = CastExpr(datetimeExpr, DT_TIMESTAMP_NS, true, nil)
		}

		return g.sql(CastExpr(
			New(KAnonymous, "this", "STRFTIME", "expressions", []*Expr{strftimeInput, LiteralString(fmtStr)}),
			duckdbDataTypeFromStr(castType, MustDialect("duckdb")),
			true, nil,
		))
	}

	if funcName, ok := g.s.EXTRACT_EPOCH_MAPPINGS[partName]; ok {
		result := New(KAnonymous, "this", funcName, "expressions", []*Expr{datetimeExpr})
		// EPOCH returns float, cast to BIGINT for integer result
		if partName == "EPOCH_SECOND" {
			result = CastExpr(result, duckdbDataTypeFromStr("BIGINT", MustDialect("duckdb")), true, nil)
		}
		return g.sql(result)
	}

	return g.baseExtractSQL(e)
}

func duckdbTimestampfrompartsSQL(g *Generator, e *Expr) string {
	// Check if this is the date/time expression form: TIMESTAMP_FROM_PARTS(date_expr, time_expr)
	dateExpr := e.This()
	timeExpr := e.Expression()

	if dateExpr != nil && timeExpr != nil {
		// In DuckDB, DATE + TIME produces TIMESTAMP
		return g.sql(New(KAdd, "this", dateExpr, "expression", timeExpr))
	}

	// Component-based form: TIMESTAMP_FROM_PARTS(year, month, day, hour, minute, second, ...)
	sec := e.ArgE("sec")
	if sec == nil {
		// This shouldn't happen with valid input, but handle gracefully
		return renameFunc("MAKE_TIMESTAMP")(g, e)
	}

	milli := e.ArgE("milli")
	if milli != nil {
		sec = duckdbAdd(sec, duckdbDiv(milli.Pop(), LiteralNumber("1000.0")))
	}

	nano := e.ArgE("nano")
	if nano != nil {
		sec = duckdbAdd(sec, duckdbDiv(nano.Pop(), LiteralNumber("1000000000.0")))
	}

	if milli != nil || nano != nil {
		e.Set("sec", sec)
	}

	// A time zone applies to the built local timestamp
	if zone := e.ArgE("zone"); zone != nil {
		return g.sql(New(KAtTimeZone, "this", e, "zone", zone.Pop()))
	}

	return renameFunc("MAKE_TIMESTAMP")(g, e)
}

func duckdbTimestampltzfrompartsSQL(g *Generator, e *Expr) string {
	duckdbUnsupportedArgs(g, e, "nano")
	// Pop nano so renameFunc only passes args that MAKE_TIMESTAMP accepts
	if nano := e.ArgE("nano"); nano != nil {
		nano.Pop()
	}

	timestamp := renameFunc("MAKE_TIMESTAMP")(g, e)
	return "CAST(" + timestamp + " AS TIMESTAMPTZ)"
}

func duckdbTimestamptzfrompartsSQL(g *Generator, e *Expr) string {
	duckdbUnsupportedArgs(g, e, "nano")
	zone := e.ArgE("zone")
	// Pop zone and nano so renameFunc only passes args that MAKE_TIMESTAMP accepts
	if zone != nil {
		zone = zone.Pop()
	}

	if nano := e.ArgE("nano"); nano != nil {
		nano.Pop()
	}

	timestamp := renameFunc("MAKE_TIMESTAMP")(g, e)

	if zone != nil {
		return timestamp + " AT TIME ZONE " + g.sql(zone)
	}

	return timestamp
}

func duckdbTablesampleSQL(g *Generator, e *Expr, tablesampleKeyword string) string {
	if !e.Parent().IsA(KSelect) {
		// This sample clause only applies to a single source, not the entire resulting relation
		tablesampleKeyword = "TABLESAMPLE"
	}

	if e.ArgB("size") {
		method := e.ArgE("method")
		if method != nil && pyUpper(method.Name()) != "RESERVOIR" {
			g.unsupported(fmt.Sprintf("Sampling method %s is not supported with a discrete sample count, "+
				"defaulting to reservoir sampling", exprSQL(method)))
			e.Set("method", VarExpr("RESERVOIR"))
		}
	}

	return g.baseTablesampleSQL(e, tablesampleKeyword)
}

// duckdbIntervalSQL renders an interval, keeping a fractional amount written with its unit in one
// string (INTERVAL '1.5 DAY') in that form, since DuckDB truncates INTERVAL '1.5' DAY to a day.
func duckdbIntervalSQL(g *Generator, e *Expr) string {
	this := e.This()
	unit := e.ArgE("unit")
	if e.ArgB("fraction_in_string") && this != nil && unit.IsA(KVar) {
		return "INTERVAL '" + this.Name() + " " + g.sql(unit) + "'"
	}
	return g.baseIntervalSQL(e)
}

// duckdbJoinSQL renders a join. MARK, SINGLE and RIGHT SEMI/ANTI joins use the explicit JOIN BY
// (TYPE ...) form; a condition-less plain, INNER or OUTER join loses its side and kind, or gets ON
// TRUE when it joins UNNEST.
func duckdbJoinSQL(g *Generator, e *Expr) string {
	kind := e.KindText()
	side := e.SideText()
	if kind == "MARK" || kind == "SINGLE" || (side == "RIGHT" && e.IsSemiOrAntiJoin()) {
		// These join types have no keyword form, only an explicit JOIN BY (TYPE <side>_<kind>)
		parts := make([]string, 0, 2)
		for _, part := range []string{side, kind} {
			if part != "" {
				parts = append(parts, part)
			}
		}
		return g.joinSQLWithOp(e, "JOIN BY (TYPE "+strings.Join(parts, "_")+")")
	}

	if !e.ArgB("using") &&
		!e.ArgB("on") &&
		!e.ArgB("nearest") &&
		e.MethodText() == "" {
		// T-SQL CROSS APPLY / OUTER APPLY parse as KLateral with cross_apply.
		// DuckDB requires CROSS JOIN LATERAL or LEFT JOIN LATERAL ... ON TRUE.
		if lateral := e.This(); lateral.IsA(KLateral) {
			if crossApply, ok := lateral.Arg("cross_apply").(bool); ok {
				lateral.Set("cross_apply", nil)
				if crossApply {
					e.Set("kind", "CROSS")
					e.Set("side", nil)
				} else {
					e.Set("side", "LEFT")
					e.Set("kind", nil)
					return g.baseJoinSQL(e.JoinOn([]*Expr{Boolean(true)}, true, true))
				}
				return g.baseJoinSQL(e)
			}
		}
		if kind == "" || kind == "INNER" || kind == "OUTER" {
			// Some dialects support `LEFT/INNER JOIN UNNEST(...)` without an explicit ON clause
			// DuckDB doesn't, but we can just add a dummy ON clause that is always true
			if e.This().IsA(KUnnest) {
				return g.baseJoinSQL(e.JoinOn([]*Expr{Boolean(true)}, true, true))
			}

			e.Set("side", nil)
			e.Set("kind", nil)
		}
	}

	return g.baseJoinSQL(e)
}

// duckdbCountifSQL renders COUNT_IF; before DuckDB 1.2 it is rewritten as a SUM.
func duckdbCountifSQL(g *Generator, e *Expr) string {
	if !duckdbVersionLT(g.d, 1, 2) {
		this := e.This()
		if e.ArgB("zero_on_all_null") && !this.IsA(KDistinct) {
			// DuckDB >= 1.2's COUNT_IF returns NULL when the condition is NULL on all rows,
			// so we wrap the condition in IS TRUE to preserve count-like semantics
			e = New(KCountIf, "this", duckdbIs(ParenExpr(this, true), Boolean(true)))
		}
		return g.functionFallbackSQL(e)
	}

	return countIfToSum(g, e)
}

// duckdbBracketSQL renders a subscript. Before DuckDB 1.2, array literals are parenthesized and
// a map subscript is unwrapped with [1] unless returns_list_for_maps is set.
func duckdbBracketSQL(g *Generator, e *Expr) string {
	if !duckdbVersionLT(g.d, 1, 2) {
		return g.baseBracketSQL(e)
	}

	// https://duckdb.org/2025/02/05/announcing-duckdb-120.html#breaking-changes
	this := e.This()
	if this.IsA(KArray) {
		this.Replace(ParenExpr(this, true))
	}

	bracket := g.baseBracketSQL(e)

	if !e.ArgB("returns_list_for_maps") {
		if this.Type() == nil {
			this = annotateTypes(this, g.d)
		}

		if duckdbIsType(this, DT_MAP) {
			bracket = "(" + bracket + ")[1]"
		}
	}

	return bracket
}

func duckdbWithingroupSQL(g *Generator, e *Expr) string {
	fn := e.This()

	// For ARRAY_AGG, DuckDB requires ORDER BY inside the function, not in WITHIN GROUP
	// Transform: ARRAY_AGG(x) WITHIN GROUP (ORDER BY y) -> ARRAY_AGG(x ORDER BY y)
	if fn.IsA(KArrayAgg) {
		order := e.Expression()
		if !order.IsA(KOrder) {
			return g.sql(fn)
		}

		// Save the original column for FILTER clause (before wrapping with Order)
		originalThis := fn.This()

		fn.Set("this", New(
			KOrder,
			"this", fn.This().Copy(),
			"expressions", order.Expressions(),
		))

		// Use originalThis (not the Order-wrapped version) for the FILTER condition
		arrayAggSQL := g.functionFallbackSQL(fn)
		return g.addArrayaggNullFilter(arrayAggSQL, fn, originalThis)
	}

	expressionSQL := g.sqlKey(e, "expression")

	if fn.IsA(KPercentileCont, KPercentileDisc) {
		// Make the order key the first arg and slide the fraction to the right
		// https://duckdb.org/docs/sql/aggregates#ordered-set-aggregate-functions
		orderCol := e.Find(KOrdered)
		if orderCol != nil {
			fn.Set("expression", fn.This())
			fn.Set("this", orderCol.This())
		}
	}

	this := strings.TrimRight(g.sqlKey(e, "this"), ")")

	return this + expressionSQL + ")"
}

// duckdbLengthSQL renders LENGTH. A possibly binary argument that is not known to be text is
// dispatched on TYPEOF: byte length for BLOBs, LENGTH otherwise.
func duckdbLengthSQL(g *Generator, e *Expr) string {
	arg := e.This()
	bytes := e.MetaGet("counts_string_bytes") == true
	if bytes && arg.IsString() {
		return g.fn("STRLEN", arg)
	}

	// Dialects like BQ and Snowflake also accept binary values as args, so
	// DDB will attempt to infer the type or resort to case/when resolution
	if !e.ArgB("binary") || arg.IsString() {
		return g.fn("LENGTH", arg)
	}

	if arg.Type() == nil {
		arg = annotateTypes(arg, g.d)
	}

	if bytes {
		switch {
		case arg.IsA(KArray, KArrayConcat) || genDIsType(arg, DT_ARRAY):
			return g.fn("LENGTH", arg)
		case arg.IsA(KMD5Digest) || genDIsType(arg, DT_BINARY, DT_VARBINARY):
			return g.fn("OCTET_LENGTH", arg)
		case duckdbIsType(arg, DataType_TEXT_TYPES.Items()...):
			return g.fn("STRLEN", arg)
		}
	}

	if duckdbIsType(arg, DataType_TEXT_TYPES.Items()...) {
		return g.fn("LENGTH", arg)
	}

	// We need these casts to make duckdb's static type checker happy
	blob := CastExpr(arg, DT_VARBINARY, true, nil)
	varchar := CastExpr(arg, DT_VARCHAR, true, nil)

	c := CaseExpr(New(KAnonymous, "this", "TYPEOF", "expressions", []*Expr{arg}), true)
	c = duckdbWhen(c, LiteralString("BLOB"), New(KByteLength, "this", blob), true)
	length := "LENGTH"
	if bytes {
		length = "STRLEN"
	}
	c = duckdbElse(c, New(KAnonymous, "this", length, "expressions", []*Expr{varchar}), true)
	return g.sql(c)
}

func duckdbBitlengthSQL(g *Generator, e *Expr) string {
	arg := e.This()
	if !duckdbIsBinary(arg) {
		return g.fn("BIT_LENGTH", arg)
	}

	blob := CastExpr(arg, DT_VARBINARY, true, nil)
	return g.sql(duckdbMul(New(KByteLength, "this", blob), LiteralInt(8)))
}

func duckdbChrSQL(g *Generator, e *Expr, _ string) string {
	arg := e.Expressions()[0]
	if duckdbIsType(arg, DataType_REAL_TYPES.Items()...) {
		arg = CastExpr(arg, DT_INT, true, nil)
	}
	return g.fn("CHR", arg)
}

func duckdbSQLiteComparison(g *Generator, e *Expr) string {
	op := "="
	if e.IsA(KNEQ) {
		op = "<>"
	}
	l, r := e.This(), e.Expression()
	nocase := func(x *Expr) bool { return x.IsA(KCollate) && x.MetaGet("sqlite_ascii") == true }
	if !nocase(l) && !nocase(r) {
		return g.binary(e, op)
	}
	if nocase(l) {
		l = l.This()
	}
	if nocase(r) {
		r = r.This()
	}
	plain := dhBinop(e.Kind(), l.Copy(), r.Copy())
	if l.IsNumber() || r.IsNumber() {
		return g.binary(plain, op)
	}
	folded := g.binary(duckdbFoldASCII(plain), op)
	if l.IsString() && r.IsString() {
		return folded
	}
	return "CASE WHEN " + g.fn("TYPEOF", l) + " = 'VARCHAR' AND " + g.fn("TYPEOF", r) + " = 'VARCHAR' THEN " + folded + " ELSE " + g.binary(plain, op) + " END"
}

// SQLite folds only A-Z. DuckDB's NOCASE and ILIKE also fold non-ASCII letters.
func duckdbFoldASCII(e *Expr) *Expr {
	fold := func(x *Expr) *Expr {
		if x.IsA(KCollate) && x.MetaGet("sqlite_ascii") == true {
			x = x.This()
		}
		return duckdbFunc("TRANSLATE", CastExpr(x.Copy(), DT_TEXT, true, nil), LiteralString("ABCDEFGHIJKLMNOPQRSTUVWXYZ"), LiteralString("abcdefghijklmnopqrstuvwxyz"))
	}
	return New(e.Kind(), "this", fold(e.This()), "expression", fold(e.Expression()), "negate", e.Arg("negate"))
}

// duckdbCollateSQL translates Snowflake collation specifiers: defaults are dropped, the rest are
// joined with dots, and ones with no DuckDB equivalent are reported as unsupported.
func duckdbCollateSQL(g *Generator, e *Expr) string {
	if e.MetaGet("sqlite_ascii") == true {
		g.unsupported("DuckDB NOCASE folds non-ASCII letters unlike SQLite")
	}
	if !e.Expression().IsString() {
		return g.baseCollateSQL(e)
	}

	raw := e.Expression().Name()
	if raw == "" {
		return g.sql(e.Arg("this"))
	}

	var parts []string
	for _, part := range strings.Split(raw, "-") {
		lower := pyLower(part)
		if !duckdbSnowflakeCollationDefaults.Has(lower) {
			if duckdbSnowflakeCollationUnsupported.Has(lower) {
				g.unsupported("Snowflake collation specifier '" + part + "' has no DuckDB equivalent")
			}
			parts = append(parts, lower)
		}
	}

	if len(parts) == 0 {
		return g.sql(e.Arg("this"))
	}
	return g.baseCollateSQL(New(KCollate, "this", e.This(), "expression", VarChecked(strings.Join(parts, "."))))
}

func duckdbValidateRegexpFlags(g *Generator, flags *Expr, supportedFlags string) string {
	if flags == nil {
		return ""
	}

	if !flags.IsString() {
		g.unsupported("Non-literal regexp flags are not fully supported in DuckDB")
		return ""
	}

	flagStr := flags.ThisS()
	unsupportedSet := map[string]bool{}
	for _, f := range flagStr {
		if !strings.ContainsRune(supportedFlags, f) {
			unsupportedSet[string(f)] = true
		}
	}

	if len(unsupportedSet) > 0 {
		var items []string
		for k := range unsupportedSet {
			items = append(items, k)
		}
		sort.Strings(items)
		reprs := make([]string, len(items))
		for i, it := range items {
			reprs[i] = pyRepr(it)
		}
		g.unsupported("Regexp flags [" + strings.Join(reprs, ", ") + "] are not supported in this context")
	}

	var b strings.Builder
	for _, f := range flagStr {
		if strings.ContainsRune(supportedFlags, f) {
			b.WriteRune(f)
		}
	}
	return b.String()
}

var duckdbFormatPlaceholderRE = regexp.MustCompile(`%%|%s`)

// duckdbFormatSQL renders FORMAT: a brace-style one as FORMAT, a printf format using only %s (and
// %%) as an equivalent brace format, so that non-string arguments are accepted as in PostgreSQL,
// and any other as PRINTF.
func duckdbFormatSQL(g *Generator, e *Expr) string {
	args := []any{e.This()}
	for _, x := range e.Expressions() {
		args = append(args, x)
	}
	if e.ArgB("is_fmt") {
		return g.fn("FORMAT", args...)
	}

	format := e.Name()
	if e.This().IsString() && format == "%S" && len(e.Expressions()) == 1 {
		return g.fn("UPPER", g.fn("FORMAT", LiteralString("{}"), e.Expressions()[0]))
	}

	if e.This().IsString() && strings.Contains(format, "%s") && !strings.Contains(duckdbFormatPlaceholderRE.ReplaceAllString(format, ""), "%") {
		format = strings.ReplaceAll(strings.ReplaceAll(format, "{", "{{"), "}", "}}")
		format = duckdbFormatPlaceholderRE.ReplaceAllStringFunc(format, func(m string) string {
			if m == "%%" {
				return "%"
			}
			return "{}"
		})
		args[0] = LiteralString(format)
		return g.fn("FORMAT", args...)
	}

	return g.fn("PRINTF", args...)
}
