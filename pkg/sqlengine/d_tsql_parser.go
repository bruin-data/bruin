package sqlengine

import (
	"maps"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var tsqlFULL_FORMAT_TIME_MAPPING = map[string]string{
	"weekday": "%A",
	"dw":      "%A",
	"w":       "%A",
	"month":   "%B",
	"mm":      "%B",
	"m":       "%B",
}

var tsqlDATE_DELTA_INTERVAL = map[string]string{
	"year":    "year",
	"yyyy":    "year",
	"yy":      "year",
	"quarter": "quarter",
	"qq":      "quarter",
	"q":       "quarter",
	"month":   "month",
	"mm":      "month",
	"m":       "month",
	"week":    "week",
	"ww":      "week",
	"wk":      "week",
	"day":     "day",
	"dd":      "day",
	"d":       "day",
}

var tsqlDATE_FMT_RE = regexp.MustCompile("([dD]{1,2})|([mM]{1,2})|([yY]{1,4})|([hH]{1,2})|([sS]{1,2})")

// tsqlTRANSPILE_SAFE_NUMBER_FMT lists the FORMAT number patterns that transpile safely
// (N = Numeric, C = Currency).
var tsqlTRANSPILE_SAFE_NUMBER_FMT = newStrSet("N", "C")

// tsqlOPTIONS lists the query hints of an OPTION (...) clause.
var tsqlOPTIONS = OptionsType{
	"DISABLE_OPTIMIZED_PLAN_FORCING":        {},
	"FAST":                                  {},
	"IGNORE_NONCLUSTERED_COLUMNSTORE_INDEX": {},
	"LABEL":                                 {},
	"MAXDOP":                                {},
	"MAXRECURSION":                          {},
	"MAX_GRANT_PERCENT":                     {},
	"MIN_GRANT_PERCENT":                     {},
	"NO_PERFORMANCE_SPOOL":                  {},
	"QUERYTRACEON":                          {},
	"RECOMPILE":                             {},
	"CONCAT":                                {{"UNION"}},
	"DISABLE":                               {{"EXTERNALPUSHDOWN"}, {"SCALEOUTEXECUTION"}},
	"EXPAND":                                {{"VIEWS"}},
	"FORCE":                                 {{"EXTERNALPUSHDOWN"}, {"ORDER"}, {"SCALEOUTEXECUTION"}},
	"HASH":                                  {{"GROUP"}, {"JOIN"}, {"UNION"}},
	"KEEP":                                  {{"PLAN"}},
	"KEEPFIXED":                             {{"PLAN"}},
	"LOOP":                                  {{"JOIN"}},
	"MERGE":                                 {{"JOIN"}, {"UNION"}},
	"OPTIMIZE":                              {{"FOR", "UNKNOWN"}, {"FOR"}},
	"ORDER":                                 {{"GROUP"}},
	"PARAMETERIZATION":                      {{"FORCED"}, {"SIMPLE"}},
	"ROBUST":                                {{"PLAN"}},
	"USE":                                   {{"PLAN"}, {"HINT"}},
	"TABLE":                                 {{"HINT"}},
}

var tsqlFOR_XML_OPTIONS = OptionsType{
	"AUTO":     {},
	"EXPLICIT": {},
	"TYPE":     {},
	"ELEMENTS": {{"XSINIL"}, {"ABSENT"}},
	"BINARY":   {{"BASE64"}},
}

// tsqlFOR_JSON_OPTIONS lists the keyword options of a FOR JSON clause:
// FOR JSON { AUTO | PATH } [, ROOT [ ( 'name' ) ] ] [, INCLUDE_NULL_VALUES ] [, WITHOUT_ARRAY_WRAPPER ].
var tsqlFOR_JSON_OPTIONS = OptionsType{
	"AUTO":                  {},
	"PATH":                  {},
	"INCLUDE_NULL_VALUES":   {},
	"WITHOUT_ARRAY_WRAPPER": {},
}

var tsqlOPTIONS_THAT_REQUIRE_EQUAL = newStrSet("MAX_GRANT_PERCENT", "MIN_GRANT_PERCENT", "LABEL")

// tsqlBARE_TABLE_HINTS lists the table hints that may be written in parentheses without WITH,
// as in FROM t (NOLOCK).
var tsqlBARE_TABLE_HINTS = newStrSet(
	"NOLOCK",
	"READUNCOMMITTED",
	"UPDLOCK",
	"REPEATABLEREAD",
	"SERIALIZABLE",
	"READCOMMITTED",
	"TABLOCK",
	"TABLOCKX",
	"PAGLOCK",
	"ROWLOCK",
	"NOWAIT",
	"READPAST",
	"XLOCK",
	"SNAPSHOT",
	"NOEXPAND",
)

func tsqlDialect() *Dialect { return MustDialect("tsql") }

func tsqlLiteralStringOpt(s string, ok bool) *Expr {
	if !ok {
		return LiteralString("None")
	}
	return LiteralString(s)
}

func tsqlMergeMappings(a, b map[string]string) map[string]string {
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func tsqlBuildFormattedTime(kind Kind, fullFormatMapping bool) FuncBuilder {
	return func(args []*Expr, _ *Dialect) *Expr {
		var fmtV *Expr = seqGet(args, 0)
		if fmtV != nil {
			mapping := tsqlDialect().S.TIME_MAPPING
			if fullFormatMapping {
				mapping = tsqlMergeMappings(mapping, tsqlFULL_FORMAT_TIME_MAPPING)
			}
			fmtV = tsqlLiteralStringOpt(formatTime(pyLower(fmtV.Name()), mapping, nil))
		}

		this := seqGet(args, 1)
		if this != nil {
			this = CastExpr(this, DT_DATETIME2, true, nil)
		}

		return New(kind, "this", this, "format", fmtV)
	}
}

// tsqlBuildFormat builds FORMAT(value, format[, culture]) as a NumberToStr for number patterns and
// as a TimeToStr with a converted format otherwise.
func tsqlBuildFormat(args []*Expr, _ *Dialect) *Expr {
	this := seqGet(args, 0)
	fmtV := seqGet(args, 1)
	culture := seqGet(args, 2)

	numberFmt := fmtV != nil && (tsqlTRANSPILE_SAFE_NUMBER_FMT.Has(fmtV.Name()) || !tsqlDATE_FMT_RE.MatchString(fmtV.Name()))

	if numberFmt {
		return New(KNumberToStr, "this", this, "format", fmtV, "culture", culture)
	}

	if fmtV != nil {
		name := fmtV.Name()
		if len([]rune(name)) == 1 {
			fmtV = tsqlLiteralStringOpt(formatTime(name, tsqlDialect().S.FORMAT_TIME_MAPPING, nil))
		} else {
			fmtV = tsqlLiteralStringOpt(formatTime(name, tsqlDialect().S.TIME_MAPPING, nil))
		}
	}

	return New(KTimeToStr, "this", this, "format", fmtV, "culture", culture)
}

func tsqlBuildEomonth(args []*Expr, _ *Dialect) *Expr {
	date := New(KTsOrDsToDate, "this", seqGet(args, 0))
	monthLag := seqGet(args, 1)

	var this *Expr
	if monthLag == nil {
		this = date
	} else {
		unit := tsqlDATE_DELTA_INTERVAL["month"]
		var unitV *Expr
		if unit != "" {
			unitV = VarChecked(unit)
		}
		this = New(KDateAdd, "this", date, "expression", monthLag, "unit", unitV)
	}

	return New(KLastDay, "this", this)
}

func tsqlBuildHashbytes(args []*Expr, _ *Dialect) *Expr {
	if len(args) < 2 {
		panic(&ValueError{Msg: "not enough values to unpack (expected 2, got " + strconv.Itoa(len(args)) + ")"})
	}
	if len(args) > 2 {
		panic(&ValueError{Msg: "too many values to unpack (expected 2)"})
	}
	kindE, data := args[0], args[1]
	kind := ""
	if kindE.IsString() {
		kind = pyUpper(kindE.Name())
	}

	// MD5 and SHA drop the algorithm argument: validate the built expression against the rest.
	if kind == "MD5" {
		return WithValidateArgs(New(KMD5, "this", data), args[1:])
	}
	if kind == "SHA" || kind == "SHA1" {
		return WithValidateArgs(New(KSHA, "this", data), args[1:])
	}
	if kind == "SHA2_256" {
		return New(KSHA2, "this", data, "length", LiteralInt(256))
	}
	if kind == "SHA2_512" {
		return New(KSHA2, "this", data, "length", LiteralInt(512))
	}

	anyArgs := make([]any, len(args))
	for i, a := range args {
		anyArgs[i] = a
	}
	return dhFunc("HASHBYTES", anyArgs...)
}

// tsqlDEFAULT_START_DATE is the date a numeric DATETIME value counts days from.
var tsqlDEFAULT_START_DATE = time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)

func tsqlIntToPy(e *Expr) int {
	if e.IsA(KNeg) {
		return -tsqlIntToPy(e.This())
	}
	return dhPyIntValue(e.ThisS())
}

func tsqlBuildDateDelta(kind Kind, unitMapping map[string]string, bigInt bool) FuncBuilder {
	return func(args []*Expr, _ *Dialect) *Expr {
		unit := seqGet(args, 0)
		if unit != nil && len(unitMapping) > 0 {
			name := unit.Name()
			if mapped, ok := unitMapping[pyLower(name)]; ok {
				name = mapped
			}
			unit = VarChecked(name)
		}

		startDate := seqGet(args, 1)
		if startDate != nil && startDate.IsNumber() {
			// Numeric types are valid DATETIME values
			if startDate.IsInt() {
				adds := tsqlDEFAULT_START_DATE.AddDate(0, 0, tsqlIntToPy(startDate))
				startDate = LiteralString(adds.Format("2006-01-02"))
			} else {
				// We currently don't handle float values, i.e. they're not converted to equivalent DATETIMEs.
				// This is not a problem when generating T-SQL code, it is when transpiling to other dialects.
				return New(kind, "this", seqGet(args, 2), "expression", startDate, "unit", unit, "big_int", bigInt)
			}
		}

		return New(
			kind,
			"this", New(KTimeStrToTime, "this", seqGet(args, 2)),
			"expression", New(KTimeStrToTime, "this", startDate),
			"unit", unit,
			"big_int", bigInt,
		)
	}
}

// tsqlBuildDatetimefromparts builds DATETIMEFROMPARTS as a TimestampFromParts.
// https://learn.microsoft.com/en-us/sql/t-sql/functions/datetimefromparts-transact-sql?view=sql-server-ver16#syntax
func tsqlBuildDatetimefromparts(args []*Expr, _ *Dialect) *Expr {
	return New(
		KTimestampFromParts,
		"year", seqGet(args, 0),
		"month", seqGet(args, 1),
		"day", seqGet(args, 2),
		"hour", seqGet(args, 3),
		"min", seqGet(args, 4),
		"sec", seqGet(args, 5),
		"milli", seqGet(args, 6),
	)
}

// tsqlBuildTimefromparts builds TIMEFROMPARTS as a TimeFromParts.
// https://learn.microsoft.com/en-us/sql/t-sql/functions/timefromparts-transact-sql?view=sql-server-ver16#syntax
func tsqlBuildTimefromparts(args []*Expr, _ *Dialect) *Expr {
	return New(
		KTimeFromParts,
		"hour", seqGet(args, 0),
		"min", seqGet(args, 1),
		"sec", seqGet(args, 2),
		"fractions", seqGet(args, 3),
		"precision", seqGet(args, 4),
	)
}

func tsqlBuildWithArgAsText(kind Kind) FuncBuilder {
	return func(args []*Expr, _ *Dialect) *Expr {
		this := seqGet(args, 0)

		if this != nil && !this.IsString() {
			this = CastExpr(this, DT_TEXT, true, nil)
		}

		expression := seqGet(args, 1)
		kv := []any{"this", this}

		if expression != nil {
			kv = append(kv, "expression", expression)
		}

		return New(kind, kv...)
	}
}

// tsqlBuildParsename builds PARSENAME as a SplitPart when possible and keeps it as an anonymous
// call otherwise.
// https://learn.microsoft.com/en-us/sql/t-sql/functions/parsename-transact-sql?view=sql-server-ver16
func tsqlBuildParsename(args []*Expr, _ *Dialect) *Expr {
	// PARSENAME(...) will be stored into a SplitPart if:
	// - All args are literals
	// - The part index (2nd arg) is <= 4 (max valid value, otherwise TSQL returns NULL)
	allLiterals := true
	for _, arg := range args {
		if !arg.IsA(KLiteral) {
			allLiterals = false
			break
		}
	}
	if len(args) == 2 && allLiterals {
		this := args[0]
		partIndex := args[1]
		splitCount := len(strings.Split(this.Name(), "."))
		if splitCount <= 4 {
			return New(
				KSplitPart,
				"this", this,
				"delimiter", LiteralString("."),
				"part_index", LiteralNumber(tsqlPyNumSub(splitCount+1, partIndex)),
			)
		}
	}

	return New(KAnonymous, "this", "PARSENAME", "expressions", args)
}

// tsqlPyNumSub returns n minus the value of a numeric literal, as text; a string literal panics
// with a type error.
func tsqlPyNumSub(n int, lit *Expr) string {
	if lit.IsNumber() && lit.IsInt() {
		return strconv.Itoa(n - tsqlIntToPy(lit))
	}
	if lit.IsString() {
		panic(&ValueError{Msg: "unsupported operand type(s) for -: 'int' and 'str'"})
	}
	v := chunkDToPyNumber(lit)
	nv, _ := chunkDParseDecimal(strconv.Itoa(n))
	return tsqlDecimalSub(nv, v).String()
}

// tsqlDecimalSub computes a - b exactly on decimal values (no rounding needed for literals).
func tsqlDecimalSub(a, b chunkDPyNum) chunkDPyNum {
	b.neg = !b.neg
	exp := a.exp
	if b.exp < exp {
		exp = b.exp
	}
	toBig := func(v chunkDPyNum) *big.Int {
		x, _ := new(big.Int).SetString(v.coeff, 10)
		x.Mul(x, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(v.exp-exp)), nil))
		if v.neg {
			x.Neg(x)
		}
		return x
	}
	sum := new(big.Int).Add(toBig(a), toBig(b))
	out := chunkDPyNum{exp: exp}
	if sum.Sign() < 0 {
		out.neg = true
		sum.Neg(sum)
	}
	out.coeff = sum.String()
	return out
}

func tsqlBuildJSONQuery(args []*Expr, d *Dialect) *Expr {
	defaultPath := len(args) == 1
	if defaultPath {
		// The default value for path is '$'. As a result, if you don't provide a
		// value for path, JSON_QUERY returns the input expression.
		args = append(args, LiteralString("$"))
	}

	jsonExtract := buildExtractJSONWithPath(KJSONExtract)(args, d)
	jsonExtract.Set("json_query", true)
	if defaultPath {
		// The default path counts as a passed argument: record it for arity validation.
		WithValidateArgs(jsonExtract, args)
	}
	return jsonExtract
}

func tsqlBuildDatetrunc(args []*Expr, _ *Dialect) *Expr {
	unit := seqGet(args, 0)
	this := seqGet(args, 1)

	if this != nil && this.IsString() {
		this = CastExpr(this, DT_DATETIME2, true, nil)
	}

	return New(KTimestampTrunc, "this", this, "unit", unit)
}

// tsqlParseCompoundAssignments makes P parse +=, -= and the like, which are tokenized as TK_COLON_EQ,
// as an EQ whose compound_operator metadata holds the operator.
func tsqlParseCompoundAssignments(P *ParserSettings) {
	P.EQUALITY = maps.Clone(P.EQUALITY)
	P.EQUALITY[TK_COLON_EQ] = KEQ
}

func customizeTSQLParser(d *Dialect) {
	P := d.P
	for _, name := range []string{"WEEKDAY", "DW", "DAYOFWEEK"} {
		P.EXTRACT_FUNCTIONS[name] = func(args []*Expr, _ *Dialect) *Expr {
			e := FromArgList(KDayOfWeek, args)
			e.Meta()["datefirst"] = true
			return e
		}
	}

	P.QUERY_MODIFIER_PARSERS[TK_OPTION] = func(p *Parser) (string, any) { return "options", tsqlParseOptions(p) }
	P.QUERY_MODIFIER_PARSERS[TK_FOR] = func(p *Parser) (string, any) {
		if f := tsqlParseFor(p); f != nil {
			return "for_", f
		}
		return "for_", nil
	}

	P.FUNCTIONS["ATN2"] = fromArgList(KAtan2)
	P.FUNCTIONS["CHARINDEX"] = func(args []*Expr, _ *Dialect) *Expr {
		return New(
			KStrPosition,
			"this", seqGet(args, 1),
			"substr", seqGet(args, 0),
			"position", seqGet(args, 2),
		)
	}
	P.FUNCTIONS["COUNT"] = func(args []*Expr, _ *Dialect) *Expr {
		return New(KCount, "this", seqGet(args, 0), "expressions", argsFrom(args, 1), "big_int", false)
	}
	P.FUNCTIONS["COUNT_BIG"] = func(args []*Expr, _ *Dialect) *Expr {
		return New(KCount, "this", seqGet(args, 0), "expressions", argsFrom(args, 1), "big_int", true)
	}
	P.FUNCTIONS["DATEADD"] = buildDateDelta(KDateAdd, tsqlDATE_DELTA_INTERVAL, "DAY", false)
	P.FUNCTIONS["DATEDIFF"] = tsqlBuildDateDelta(KDateDiff, tsqlDATE_DELTA_INTERVAL, false)
	P.FUNCTIONS["DATEDIFF_BIG"] = tsqlBuildDateDelta(KDateDiff, tsqlDATE_DELTA_INTERVAL, true)
	P.FUNCTIONS["DATENAME"] = tsqlBuildFormattedTime(KTimeToStr, true)
	P.FUNCTIONS["DATETIMEFROMPARTS"] = tsqlBuildDatetimefromparts
	P.FUNCTIONS["EOMONTH"] = tsqlBuildEomonth
	P.FUNCTIONS["FORMAT"] = tsqlBuildFormat
	P.FUNCTIONS["GETDATE"] = fromArgList(KCurrentTimestamp)
	P.FUNCTIONS["HASHBYTES"] = tsqlBuildHashbytes
	P.FUNCTIONS["ISNULL"] = func(args []*Expr, _ *Dialect) *Expr { return buildCoalesce(args, nil, true) }
	P.FUNCTIONS["JSON_QUERY"] = tsqlBuildJSONQuery
	P.FUNCTIONS["JSON_VALUE"] = buildExtractJSONWithPath(KJSONExtractScalar)
	// LEN does not count trailing spaces.
	P.FUNCTIONS["LEN"] = tsqlBuildWithArgAsText(KRtrimmedLength)
	P.FUNCTIONS["LEFT"] = tsqlBuildWithArgAsText(KLeft)
	P.FUNCTIONS["NEWID"] = fromArgList(KUuid)
	P.FUNCTIONS["RIGHT"] = tsqlBuildWithArgAsText(KRight)
	P.FUNCTIONS["PARSENAME"] = tsqlBuildParsename
	P.FUNCTIONS["REPLICATE"] = fromArgList(KRepeat)
	P.FUNCTIONS["ROUND"] = func(args []*Expr, _ *Dialect) *Expr {
		e := FromArgList(KRound, args)
		if len(args) == 3 {
			e.Meta()["tsql_round_flag"] = true
		}
		return e
	}
	P.FUNCTIONS["SCHEMA_NAME"] = fromArgList(KCurrentSchema)
	P.FUNCTIONS["SQUARE"] = func(args []*Expr, _ *Dialect) *Expr {
		return New(KPow, "this", seqGet(args, 0), "expression", LiteralInt(2))
	}
	P.FUNCTIONS["SYSDATETIME"] = fromArgList(KCurrentTimestamp)
	P.FUNCTIONS["SUSER_NAME"] = fromArgList(KCurrentUser)
	P.FUNCTIONS["SUSER_SNAME"] = fromArgList(KCurrentUser)
	P.FUNCTIONS["SYSDATETIMEOFFSET"] = fromArgList(KCurrentTimestampLTZ)
	P.FUNCTIONS["SYSTEM_USER"] = fromArgList(KCurrentUser)
	P.FUNCTIONS["TIMEFROMPARTS"] = tsqlBuildTimefromparts
	P.FUNCTIONS["DATETRUNC"] = tsqlBuildDatetrunc

	P.STATEMENT_PARSERS[TK_DECLARE] = func(p *Parser) *Expr { return p.parseDeclare() }
	P.STATEMENT_PARSERS[TK_EXECUTE] = tsqlParseExecute

	tsqlParseCompoundAssignments(P)

	P.RANGE_PARSERS[TK_DCOLON] = func(p *Parser, this *Expr) *Expr {
		expression := p.parseFunction(nil, false, true, false)
		if expression == nil {
			expression = p.parseVar(true, nil, false)
		}
		return p.expression(New(KScopeResolution, "this", this, "expression", expression))
	}

	P.NO_PAREN_FUNCTION_PARSERS["NEXT"] = func(p *Parser) *Expr { return p.parseNextValueFor() }

	P.FUNCTION_PARSERS["JSON_ARRAYAGG"] = func(p *Parser) *Expr {
		this := p.parseBitwise()
		order := p.parseOrder(nil, false)
		nullHandling := p.parseOnHandling("NULL", "NULL", "ABSENT")
		return p.expression(New(
			KJSONArrayAgg,
			"this", this,
			"order", order,
			"null_handling", nullHandling,
		))
	}
	P.FUNCTION_PARSERS["DATEPART"] = tsqlParseDatepart
	P.FUNCTION_PARSERS["OPENROWSET"] = tsqlParseOpenrowset

	// The DCOLON (::) operator serves as a scope resolution (ScopeResolution) operator in T-SQL
	P.COLUMN_OPERATORS[TK_DCOLON] = func(p *Parser, this, to *Expr) *Expr {
		if to.IsA(KDataType) && to.Arg("this") != DT_USERDEFINED {
			return p.expression(New(KCast, "this", this, "to", to))
		}
		return p.expression(New(KScopeResolution, "this", this, "expression", to))
	}

	P.h.parseAlterTableSet = tsqlParseAlterTableSet
	P.h.parseWrappedSelect = tsqlParseWrappedSelect
	P.h.parseDcolon = tsqlParseDcolon
	P.h.parseProjections = tsqlParseProjections
	P.h.parseCommitOrRollback = tsqlParseCommitOrRollback
	P.h.parseTransaction = tsqlParseTransaction
	P.h.parseReturns = tsqlParseReturns
	P.h.parseConvert = tsqlParseConvert
	P.h.parseColumnDef = tsqlParseColumnDef
	P.h.parseUserDefinedFunction = tsqlParseUserDefinedFunction
	P.h.parseInto = tsqlParseInto
	P.h.parseIdVar = tsqlParseIdVar
	P.h.parseTableParts = tsqlParseTableParts
	P.h.parseTablePart = tsqlParseTablePart
	P.h.parseTable = tsqlParseTable
	P.h.parseCreate = tsqlParseCreate
	P.h.parseIf = tsqlParseIf
	P.h.parseBlock = tsqlParseBlock
	// END TRY / END CATCH outside a block parser stays a command, as before.
	P.STATEMENT_PARSERS[TK_END] = func(p *Parser) *Expr { return p.parseAsCommand(p.prev) }
	P.STATEMENT_PARSERS[TK_COMMAND] = tsqlParseCommand
	P.STATEMENT_PARSERS[TK_FETCH] = tsqlParseCommand
	P.TRANSACTION_CHARACTERISTICS = OptionsType{"ISOLATION": {
		{"LEVEL", "READ", "UNCOMMITTED"}, {"LEVEL", "READ", "COMMITTED"}, {"LEVEL", "REPEATABLE", "READ"}, {"LEVEL", "SNAPSHOT"}, {"LEVEL", "SERIALIZABLE"},
	}}
	delete(P.PROPERTY_PARSERS, "SET")        // CREATE PROCEDURE p AS SET NOCOUNT ON starts the body
	delete(P.CONSTRAINT_PARSERS, "TRUNCATE") // ALTER TABLE t ADD c INT TRUNCATE TABLE u is two statements
	P.h.parseInsertTable = tsqlParseInsertTable
	tsqlReserveEnd(d)
	P.h.parseUnique = tsqlParseUnique
	P.h.parseUpdate = tsqlParseUpdate
	P.h.parsePartition = tsqlParsePartition
	P.h.parseAlterTableAlter = tsqlParseAlterTableAlter
	P.h.parsePrimaryKeyPart = tsqlParsePrimaryKeyPart
}

// tsqlParseExecute parses EXEC[UTE] [@status =] proc args, producing an ExecuteSql for
// sp_executesql.
func tsqlParseExecute(p *Parser) *Expr {
	var returnStatus *Expr
	index := p.index
	if p.match(TK_PARAMETER) {
		param := p.parseParameter()
		if p.match(TK_EQ) {
			returnStatus = param
		} else {
			p.retreat(index)
		}
	}

	// EXEC ('...' + @sql) runs a string of dynamic SQL, not a procedure, so it is not a table.
	var this *Expr
	if p.matchNoAdvance(TK_L_PAREN) {
		this = p.parseBitwise()
	} else {
		this = p.parseTable(true, false, nil, false, false, false, false)
	}
	expressions := p.parseCSV(func() *Expr {
		if p.atStatementEnd() {
			return nil
		}
		index, start := p.index, p.curr
		if p.parseAssignment() != nil && (p.match(TK_RETURNING) || p.match(TK_OUT)) { // the procedure sets it
			return VarExpr(p.findSQL(start, p.prev))
		}
		p.retreat(index)
		return p.parseExpression()
	}, TK_COMMA)
	execute := p.expression(New(
		KExecute,
		"this", this,
		"expressions", expressions,
		"return_status", returnStatus,
	))

	if pyLower(execute.Name()) == "sp_executesql" {
		kv := make([]any, 0, 2*len(execute.args))
		for _, a := range execute.args {
			kv = append(kv, a.key, a.val)
		}
		execute = p.expression(New(KExecuteSql, kv...))
	}

	return execute
}

func tsqlParseDatepart(p *Parser) *Expr {
	this := p.parseVar(false, tsPtr(newTokenSet(TK_IDENTIFIER)), false)
	// false (not nil) when there is no comma.
	var expression any = false
	if p.match(TK_COMMA) {
		expression = p.parseBitwise()
	}
	name := mapDatePart(this, p.d)

	return p.buildExtract(name, expression)
}

func tsqlParseAlterTableSet(p *Parser) *Expr {
	return p.parseWrapped(p.baseParseAlterTableSet, false)
}

// tsqlParseWrappedSelect also accepts a MERGE statement where a wrapped select may appear.
func tsqlParseWrappedSelect(p *Parser, table bool) *Expr {
	if p.match(TK_MERGE) {
		comments := p.prevComments
		merge := p.parseMerge()
		merge.AddComments(comments, true)
		return merge
	}

	return p.baseParseWrappedSelect(table)
}

func tsqlParseDcolon(p *Parser) *Expr {
	// We want to use parseTypes if the first token after :: is a known type,
	// otherwise we could parse something like x::varchar(max) into a function
	if p.matchSetNoAdvance(p.s.TYPE_TOKENS) {
		return p.parseTypes(false, false, true, false)
	}

	if f := p.parseFunction(nil, false, true, false); f != nil {
		return f
	}
	return p.parseTypes(false, false, true, false)
}

// tsqlParseOptions parses an OPTION (hint, ...) clause. It returns nil when there is no OPTION
// keyword and a []*Expr otherwise.
func tsqlParseOptions(p *Parser) any {
	if !p.match(TK_OPTION) {
		return nil
	}

	parseOption := func() *Expr {
		option := p.parseVarFromOptions(tsqlOPTIONS, true)
		if option == nil {
			return nil
		}

		if option.Name() == "OPTIMIZE FOR" {
			variables := p.parseWrappedCSV(func() *Expr { return tsqlParseOptimizeForVariable(p) }, TK_COMMA, false)
			return p.expression(New(KQueryOption, "this", option, "expression", New(KTuple, "expressions", variables)))
		}

		p.match(TK_EQ)
		return p.expression(New(KQueryOption, "this", option, "expression", p.parsePrimaryOrVar()))
	}

	return p.parseWrappedCSV(parseOption, TK_COMMA, false)
}

// tsqlParseOptimizeForVariable parses @variable UNKNOWN or @variable = constant.
func tsqlParseOptimizeForVariable(p *Parser) *Expr {
	variable := p.parseUnary()
	if p.match(TK_EQ) {
		return p.expression(New(KEQ, "this", variable, "expression", p.parseUnary()))
	}
	if !p.matchTextSeq("UNKNOWN") {
		p.raiseError("Expected UNKNOWN or a value for the variable", nil)
	}
	return p.expression(New(KQueryOption, "this", variable, "expression", VarExpr("UNKNOWN")))
}

func tsqlParseKeyValueOption(p *Parser) *Expr {
	this := p.parsePrimaryOrVar()
	var expression *Expr
	if p.matchNoAdvance(TK_L_PAREN) {
		expression = p.parseWrapped(p.parseString, false)
	}

	return New(KXMLKeyValueOption, "this", this, "expression", expression)
}

func tsqlParseForClauseOption(p *Parser, options OptionsType) *Expr {
	this := p.parseVarFromOptions(options, false)
	if this == nil {
		this = tsqlParseKeyValueOption(p)
	}
	return p.expression(New(KQueryOption, "this", this))
}

func tsqlParseFor(p *Parser) *Expr {
	if p.matchPair(TK_FOR, TK_XML) {
		return p.expression(New(
			KForClause,
			"kind", "XML",
			"expressions", p.parseCSV(func() *Expr { return tsqlParseForClauseOption(p, tsqlFOR_XML_OPTIONS) }, TK_COMMA),
		))
	}

	if p.matchPair(TK_FOR, TK_JSON) {
		return p.expression(New(
			KForClause,
			"kind", "JSON",
			"expressions", p.parseCSV(func() *Expr { return tsqlParseForClauseOption(p, tsqlFOR_JSON_OPTIONS) }, TK_COMMA),
		))
	}

	// FOR BROWSE — bare keyword, no options. BROWSE has no dedicated token type.
	if p.matchTextSeq("FOR", "BROWSE") {
		return p.expression(New(KForClause, "kind", "BROWSE"))
	}

	return nil
}

// tsqlParseProjections turns alias = expression projections into aliases:
// https://learn.microsoft.com/en-us/sql/t-sql/queries/select-clause-transact-sql?view=sql-server-ver16#syntax
func tsqlParseProjections(p *Parser) ([]*Expr, []*Expr) {
	projections, _ := p.baseParseProjections()
	out := make([]*Expr, len(projections))
	for i, projection := range projections {
		if projection.IsA(KEQ) && projection.This().IsA(KColumn) {
			out[i] = AliasExpr(projection.Expression(), projection.This().This(), nil, false)
		} else {
			out[i] = projection
		}
	}
	return out, nil
}

func tsqlParseCommitOrRollback(p *Parser) *Expr {
	rollback := p.prev.Type == TK_ROLLBACK

	p.matchTexts("TRAN", "TRANSACTION")
	// The END that closes a block is not a transaction name: BEGIN ... COMMIT END.
	var this *Expr
	if !p.matchNoAdvance(TK_END) && !p.atStatementEnd() {
		this = p.parseIdVar(true, nil)
	}

	if rollback {
		return p.expression(New(KRollback, "this", this))
	}

	var durability any
	if p.matchPair(TK_WITH, TK_L_PAREN) {
		p.matchTextSeq("DELAYED_DURABILITY")
		p.match(TK_EQ)

		if p.matchTextSeq("OFF") {
			durability = false
		} else {
			p.match(TK_ON)
			durability = true
		}

		p.matchRParen(nil)
	}

	return p.expression(New(KCommit, "this", this, "durability", durability))
}

func tsqlStartsStatement(p *Parser) bool {
	// Other dialects' statement keywords (e.g. CACHE) can be transaction names.
	switch p.curr.Type {
	case TK_COPY:
		return p.d.Is("synapse") && p.next.Type == TK_INTO
	case TK_RENAME:
		return p.d.Is("synapse") && pyUpperEq(p.next.Text, "OBJECT")
	case TK_WITH:
		// WITH also starts the options of a statement: WITH (...), WITH NOWAIT.
		after := p.index + 2
		return p.next.Type != TK_L_PAREN && !tsqlMODULE_OPTIONS.Has(pyUpper(p.next.Text)) && after < len(p.tokens) &&
			(p.tokens[after].Type == TK_ALIAS || p.tokens[after].Type == TK_L_PAREN)
	case TK_COMMAND:
		return tsqlCOMMANDS.Has(pyUpper(p.curr.Text))
	case TK_FETCH:
		// FETCH NEXT FROM c and FETCH c INTO @v read a cursor. FETCH NEXT 5 ROWS ONLY limits the rows of a query.
		word, after := pyUpper(p.next.Text), p.index+2
		if word == "ABSOLUTE" || word == "RELATIVE" {
			return true
		}
		return p.next.Type == TK_FROM || after >= len(p.tokens) || p.tokens[after].Type == TK_FROM || p.tokens[after].Type == TK_INTO
	case TK_SELECT, TK_INSERT, TK_UPDATE, TK_DELETE, TK_MERGE,
		TK_BEGIN, TK_COMMIT, TK_ROLLBACK, TK_DECLARE, TK_SET, TK_EXECUTE,
		TK_CREATE, TK_ALTER, TK_DROP, TK_TRUNCATE, TK_GRANT, TK_REVOKE, TK_USE, TK_KILL:
		return true
	}
	return false
}

// tsqlEndsBatch reports whether the next token is the GO that ends a batch, and any procedure body in it.
func tsqlEndsBatch(p *Parser) bool {
	return p.d.Is("tsql") && p.curr.Type == TK_COMMAND && pyUpperEq(p.curr.Text, "GO")
}

// tsqlMODULE_OPTIONS lists what CREATE PROCEDURE, FUNCTION and VIEW can have between WITH and AS.
var tsqlMODULE_OPTIONS = newStrSet("RECOMPILE", "ENCRYPTION", "SCHEMABINDING", "VIEW_METADATA", "NATIVE_COMPILATION")

// tsqlCOMMANDS lists the reserved words that start a statement and have no token type of their own.
var tsqlCOMMANDS = newStrSet(
	"IF", "WHILE", "RETURN", "BREAK", "CONTINUE", "GOTO", "PRINT", "THROW", "RAISERROR", "WAITFOR", "OPEN", "CLOSE", "DEALLOCATE",
	"CHECKPOINT", "SAVE", "GO", "UPDATE STATISTICS",
)

// tsqlParseTransaction parses BEGIN TRAN[SACTION] and a BEGIN ... END block; any other BEGIN
// (TRY, CATCH, DISTRIBUTED TRANSACTION, a lone BEGIN) is kept as a Command.
func tsqlParseTransaction(p *Parser) *Expr {
	if p.matchTexts("TRAN", "TRANSACTION") {
		// END or ELSE closes the enclosing block or IF; it is not the transaction's name.
		var name *Expr
		if p.curr.Type != TK_END && p.curr.Type != TK_ELSE && !tsqlStartsStatement(p) {
			name = p.parseIdVar(true, nil)
		}
		transaction := p.expression(New(KTransaction, "this", name))
		if p.matchTextSeq("WITH", "MARK") {
			transaction.Set("mark", p.parseString())
		}

		return transaction
	}

	if p.matchTextSeq("TRY") {
		return tsqlParseTryCatch(p)
	}

	if p.curr.ok() {
		p.retreat(p.index - 1)
		startsTransaction := tsqlBlockStartsTransaction(p)
		p.advance(1)
		if !startsTransaction {
			return tsqlParseBlockBody(p, true)
		}
	}

	return p.parseAsCommand(p.prev)
}

// tsqlParseTryCatch parses the rest of BEGIN TRY ... END TRY BEGIN CATCH ... END CATCH after
// BEGIN TRY, as one block whose catch block holds the handler's statements.
// https://learn.microsoft.com/en-us/sql/t-sql/language-elements/try-catch-transact-sql
func tsqlParseTryCatch(p *Parser) *Expr {
	statements := tsqlParseStatementsUntil(p, "TRY")
	// A semicolon may separate END TRY from BEGIN CATCH; a comment after it stays on the block.
	var comments []string
	for {
		if !p.curr.ok() && p.chunkIndex < len(p.chunks) {
			p.advanceChunk()
		} else if p.match(TK_SEMICOLON) {
			comments = append(comments, p.prev.Comments...)
		} else {
			break
		}
	}
	if !p.match(TK_BEGIN) || !p.matchTextSeq("CATCH") {
		p.raiseError("Expected BEGIN CATCH after END TRY", nil)
	}
	// The CATCH block may be empty.
	var catch *Expr
	if handler := tsqlParseStatementsUntil(p, "CATCH"); len(handler) > 0 {
		catch = p.expression(New(KBlock, "expressions", handler))
	}
	block := p.expression(New(KBlock, "expressions", statements, "try", true, "catch", catch))
	block.AddComments(comments, true)
	return block
}

// tsqlParseReturns parses RETURNS, including the @table variable of table-valued functions.
func tsqlParseReturns(p *Parser) *Expr {
	table := p.parseIdVar(false, &p.s.RETURNS_TABLE_TOKENS)
	returns := p.baseParseReturns()
	returns.Set("table", table)
	return returns
}

// tsqlParseConvert parses CONVERT(type, value[, style]); safe marks TRY_CONVERT.
func tsqlParseConvert(p *Parser, strict bool, safe bool) *Expr {
	this := p.parseTypes(false, false, true, false)
	p.match(TK_COMMA)
	args := append([]*Expr{this}, p.parseCSV(p.parseAssignment, TK_COMMA)...)
	convert := FromArgList(KConvert, args)
	if safe {
		convert.Set("safe", true)
	} else {
		convert.Set("safe", nil)
		if strict {
			convert.Set("strict", true)
		}
	}
	return convert
}

func tsqlParseColumnDef(p *Parser, this *Expr, computedColumn bool) *Expr {
	this = p.baseParseColumnDef(this, computedColumn)
	if this == nil {
		return nil
	}
	if p.match(TK_EQ) {
		this.Set("default", p.parseDisjunction())
	}
	if p.matchTextSet(p.s.COLUMN_DEFINITION_MODES) {
		this.Set("output", p.prev.Text)
	}
	return this
}

// tsqlParseUserDefinedFunction parses a function or procedure signature; procedure parameters may
// appear without parentheses.
func tsqlParseUserDefinedFunction(p *Parser, kind TokenType) *Expr {
	this := p.baseParseUserDefinedFunction(kind)

	if kind == TK_FUNCTION || this.IsA(KUserDefinedFunction) {
		return this
	}

	if kind == TK_PROCEDURE && this != nil {
		expressions := this.Expressions()
		if !(len(expressions) > 0 || p.matchAnyNoAdvance(TK_ALIAS, TK_WITH)) {
			expressions = p.parseCSV(p.parseFunctionParameter, TK_COMMA)
		}

		var spThis *Expr
		if this.IsA(KTable) {
			spThis = this
		} else {
			spThis = this.This()
		}
		return p.expression(New(
			KStoredProcedure,
			"this", spThis,
			"expressions", expressions,
			"wrapped", this.Arg("wrapped"),
		))
	}

	return p.expression(New(KUserDefinedFunction, "this", this))
}

func tsqlParseInto(p *Parser) *Expr {
	into := p.baseParseInto()

	var table *Expr
	if into.IsA(KInto) {
		table = into.Find(KTable)
	}
	if table.IsA(KTable) {
		tableIdentifier := table.This()
		if tableIdentifier.ArgB("temporary") {
			into.Set("temporary", true)
		}
	}

	return into
}

func tsqlParseIdVar(p *Parser, anyToken bool, tokens *TokenSet) *Expr {
	isTemporary := p.match(TK_HASH)
	isGlobal := isTemporary && p.match(TK_HASH)

	this := p.baseParseIdVar(anyToken, tokens)
	if this != nil {
		if isGlobal {
			this.Set("global_", true)
		} else if isTemporary {
			this.Set("temporary", true)
		}
	}

	return this
}

func tsqlParseTableParts(p *Parser, schema bool, isDbReference bool, wildcard bool, fast bool) *Expr {
	table := p.baseParseTableParts(schema, isDbReference, wildcard, fast)
	if table.IsA(KTable) && table.This().IsA(KIdentifier) {
		tableName := table.Name()
		if strings.HasPrefix(tableName, "#") {
			if strings.HasPrefix(tableName, "##") {
				table.This().Set("this", tableName[2:])
				table.This().Set("global_", true)
			} else {
				table.This().Set("this", tableName[1:])
				table.This().Set("temporary", true)
			}
		}
	}

	return table
}

// tsqlParseTablePart parses one part of a table name, reading name (HINT) as the name followed by
// a bare table hint rather than as a function call.
func tsqlParseTablePart(p *Parser, schema bool) *Expr {
	if !schema && p.next.Type == TK_L_PAREN {
		index := p.index
		p.advance(2)
		isHint := p.matchTextSet(tsqlBARE_TABLE_HINTS) && p.match(TK_R_PAREN)
		p.retreat(index)

		if isHint {
			if this := p.parseIdVar(false, nil); this != nil {
				return this
			}
		}
	}

	return p.baseParseTablePart(schema)
}

// tsqlParseTable parses a table reference, turning a single unquoted alias column that names a
// bare table hint, as in FROM t (NOLOCK) or FROM t AS s (NOLOCK), into a WITH (hint) table hint.
func tsqlParseTable(p *Parser, schema bool, joins bool, aliasTokens *TokenSet, parseBracket bool, isDbReference bool, parsePartition bool, consumePipe bool) *Expr {
	table := p.baseParseTable(schema, joins, aliasTokens, parseBracket, isDbReference, parsePartition, consumePipe)
	if !table.IsA(KTable) || table.ArgB("hints") {
		return table
	}

	alias := table.ArgE("alias")
	if alias == nil {
		return table
	}
	columns := alias.ArgL("columns")
	if len(columns) != 1 {
		return table
	}
	hint := columns[0]
	if !hint.IsA(KIdentifier) || hint.ArgB("quoted") || !tsqlBARE_TABLE_HINTS.Has(pyUpper(hint.Name())) {
		return table
	}
	for _, part := range table.Parts() {
		if !part.IsA(KIdentifier) {
			return table
		}
	}

	v := VarExpr(hint.Name())
	v.AddComments(hint.PopComments(), false)
	alias.Set("columns", nil)
	if alias.This() == nil {
		table.AddComments(alias.PopComments(), false)
		table.Set("alias", p.parseTableAlias(aliasTokens))
	}
	table.Set("hints", []*Expr{New(KWithTableHint, "expressions", []*Expr{v})})

	return table
}

func tsqlParseCreate(p *Parser) *Expr {
	create := p.baseParseCreate()

	// CREATE PROCEDURE p AS BEGIN TRY ...: the body is the TRY block, which writes its own BEGIN.
	if create.IsA(KCreate) && create.ArgB("begin") && create.Expression().ArgB("try") {
		create.Set("begin", nil)
	}

	if create.IsA(KCreate) {
		var table *Expr
		if create.This().IsA(KSchema) {
			table = create.This().This()
		} else {
			table = create.This()
		}
		if table.IsA(KTable) && table.This() != nil && table.This().ArgB("temporary") {
			if !create.ArgB("properties") {
				create.Set("properties", New(KProperties, "expressions", []*Expr{}))
			}

			create.ArgE("properties").Append("expressions", New(KTemporaryProperty))
		}
	}

	return create
}

// tsqlParseIf parses IF <condition> <statement> [ELSE <statement>], where each statement may be a
// BEGIN ... END block. The ELSE may follow a semicolon.
func tsqlParseIf(p *Parser) *Expr {
	this := p.parseCondition()
	if this == nil || this.IsA(KTuple) {
		p.raiseError("Expected a condition after IF", nil)
	} else if this.IsA(KParen) {
		this = this.This()
	}
	trueE := p.parseBlock()
	if len(trueE.Expressions()) == 0 || trueE.Expressions()[0] == nil {
		p.raiseError("Expected a statement after the IF condition", nil)
	}

	// false (not nil) when ELSE is absent.
	var falseE any = false
	if !p.curr.ok() && p.chunkIndex < len(p.chunks) && len(p.chunks[p.chunkIndex]) > 0 &&
		p.chunks[p.chunkIndex][0].Type == TK_ELSE {
		p.advanceChunk()
	}
	if p.match(TK_ELSE) {
		falseE = p.parseBlock()
	}

	return p.expression(New(KIfBlock, "this", this, "true", trueE, "false", falseE))
}

// tsqlBlockStartsTransaction reports whether the BEGIN at the current token starts a statement
// of its own (BEGIN TRANSACTION, BEGIN TRY, ...) rather than a BEGIN ... END block.
func tsqlBlockStartsTransaction(p *Parser) bool {
	switch pyUpper(p.next.Text) {
	case "TRAN", "TRANSACTION", "DISTRIBUTED", "TRY", "CATCH", "DIALOG", "CONVERSATION":
		return true
	}
	return false
}

// tsqlParseBlock parses the body of an IF, WHILE or CREATE PROCEDURE: a BEGIN ... END block, or
// a single statement. In a block, statements need no semicolons between them and END closes it.
func tsqlParseBlock(p *Parser) *Expr {
	// CREATE PROCEDURE ... AS BEGIN has already consumed the BEGIN and records it itself.
	consumed := p.prev.Type == TK_BEGIN && p.prev != sentinelNone
	// CREATE PROCEDURE p AS BEGIN TRANSACTION ...: the BEGIN opens a transaction, not a block, and
	// the body runs to the end of the batch.
	if consumed {
		switch pyUpper(p.curr.Text) {
		case "TRAN", "TRANSACTION", "DISTRIBUTED":
			return p.baseParseBlock()
		}
	}
	// CREATE PROCEDURE p AS without a BEGIN ... END block around it runs to the end of the batch too.
	if p.prev.Type == TK_ALIAS && !p.matchNoAdvance(TK_BEGIN) {
		return p.baseParseBlock()
	}
	if !consumed && !(p.matchNoAdvance(TK_BEGIN) && !tsqlBlockStartsTransaction(p)) {
		return p.expression(New(KBlock, "expressions", []*Expr{p.parseStatement()}))
	}
	if !consumed {
		p.advance(1)
	}
	if p.matchTextSeq("TRY") {
		// The block writes its own BEGIN TRY; tsqlParseCreate drops the CREATE's BEGIN.
		return tsqlParseTryCatch(p)
	}
	return tsqlParseBlockBody(p, !consumed)
}

// tsqlParseBlockBody parses the statements of a block after its BEGIN, up to its END. With begin
// the block writes its own BEGIN; a CREATE PROCEDURE body leaves it to the CREATE.
func tsqlParseBlockBody(p *Parser, begin bool) *Expr {
	statements := tsqlParseStatementsUntilEnd(p)
	return p.expression(New(KBlock, "expressions", statements, "begin", begin))
}

// tsqlParseCommand keeps a statement the parser does not model (PRINT, THROW, ...) as a command
// that runs to the end of the statement. Since a statement inside a block needs no semicolon, it
// also ends before an END or ELSE outside a CASE: IF @x = 1 BEGIN PRINT 'a' END ELSE PRINT 'b'.
func tsqlParseCommand(p *Parser) *Expr {
	start := p.prev
	switch word := pyUpper(start.Text); word {
	case "IF":
		return p.parseIf()
	case "WHILE":
		return p.parseWhileblock()
	case "RETURN":
		if p.atStatementEnd() {
			return p.expression(New(KReturn, "this", VarExpr("")))
		}
		return p.expression(New(KReturn, "this", p.parseDisjunction()))
	}
	// The commands of T-SQL end where the next statement starts.
	return tsqlParseCommandRest(p, start, start.Type == TK_FETCH || tsqlCOMMANDS.Has(pyUpper(start.Text)))
}

// tsqlParseCommandRest keeps the statement that started at start as a command. With ends, it stops
// where the next statement starts.
func tsqlParseCommandRest(p *Parser, start *Token, ends bool) *Expr {
	depth, parens := 0, 0
	for p.curr.ok() {
		if ends && depth == 0 && parens == 0 && tsqlStartsStatement(p) {
			return tsqlCommand(p, start)
		}
		switch p.curr.Type {
		case TK_CASE:
			depth++
		case TK_END:
			if depth == 0 {
				return tsqlCommand(p, start)
			}
			depth--
		case TK_ELSE:
			if depth == 0 {
				return tsqlCommand(p, start)
			}
		case TK_L_PAREN:
			parens++
		case TK_R_PAREN:
			parens--
		}
		p.advance(1)
	}
	return tsqlCommand(p, start)
}

func tsqlCommand(p *Parser, start *Token) *Expr {
	text := []rune(p.findSQL(start, p.prev))
	size := min(len([]rune(start.Text)), len(text))
	command := New(KCommand, "this", string(text[:size]), "expression", string(text[size:]))
	// The command's text stops at its last token, so keep the comments after its first token,
	// such as PRINT 'x' -- note.
	if start != p.prev {
		for i := p.index - 1; i >= 0 && p.tokens[i] != start; i-- {
			command.AddComments(p.tokens[i].Comments, true)
		}
	}
	return command
}

// tsqlParseStatementsUntilEnd parses statements, across semicolon-separated chunks, up to and
// including END, which is kept as a closing EndStatement.
func tsqlParseStatementsUntilEnd(p *Parser) []*Expr {
	return append(tsqlParseStatementsUntil(p, ""), New(KEndStatement))
}

// tsqlParseStatementsUntil parses statements, across semicolon-separated chunks, up to and
// including END followed by word (END TRY, END CATCH), or a bare END when word is empty.
func tsqlParseStatementsUntil(p *Parser, word string) []*Expr {
	p.blockDepth++
	defer func() { p.blockDepth-- }()
	statements := []*Expr{}
	for {
		if !p.curr.ok() {
			if p.chunkIndex >= len(p.chunks) {
				if word == "" {
					p.raiseError("Expected END to close BEGIN", p.prev)
				} else {
					p.raiseError("Expected END "+word, p.prev)
				}
				return statements
			}
			p.advanceChunk()
			continue
		}
		if p.match(TK_END) {
			if word != "" && !p.matchTextSeq(word) {
				p.raiseError("Expected END "+word, p.prev)
			}
			return statements
		}
		chunk, index := p.chunkIndex, p.index
		statement := p.parseStatement()
		if statement == nil || (p.chunkIndex == chunk && p.index == index) {
			p.raiseError("Invalid expression / Unexpected token", nil)
			return statements
		}
		statements = append(statements, statement)
	}
}

// tsqlParseInsertTable also reads the hints between the table and its columns: INSERT INTO t WITH (TABLOCK) (a).
func tsqlParseInsertTable(p *Parser) *Expr {
	table := p.baseParseInsertTable()
	if table.IsA(KTable) && p.matchNoAdvance(TK_WITH) && p.next.Type == TK_L_PAREN {
		table.Set("hints", p.parseTableHints())
		return p.parseSchema(table)
	}
	return table
}

// tsqlCURSOR_OPTIONS lists what DECLARE c CURSOR can have before FOR.
var tsqlCURSOR_OPTIONS = newStrSet(
	"LOCAL", "GLOBAL", "FORWARD_ONLY", "SCROLL", "STATIC", "KEYSET", "DYNAMIC", "FAST_FORWARD", "READ_ONLY", "SCROLL_LOCKS", "OPTIMISTIC", "TYPE_WARNING",
)

// tsqlParseCursor parses the CURSOR [options] FOR query of a DECLARE, or of a SET, which has no names. It returns
// nil at anything else, such as the CURSOR that is only the type of a variable.
func tsqlParseCursor(p *Parser, names []*Expr) *Expr {
	index := p.index
	if !p.matchTextSeq("CURSOR") {
		return nil
	}
	kind := []string{"CURSOR"}
	for p.curr.ok() && tsqlCURSOR_OPTIONS.Has(pyUpper(p.curr.Text)) {
		kind = append(kind, pyUpper(p.curr.Text))
		p.advance(1)
	}
	if !p.match(TK_FOR) {
		p.retreat(index)
		return nil
	}
	kind = append(kind, "FOR")
	query := p.parseStatement()
	if query.IsA(KQuery) {
		switch {
		case p.matchTextSeq("FOR", "READ", "ONLY"):
			query.Set("for_", New(KForClause, "kind", "READ ONLY"))
		case p.matchTextSeq("FOR", "UPDATE", "OF"):
			query.Set("for_", New(KForClause, "kind", "UPDATE OF", "expressions", p.parseCSV(p.parseColumn, TK_COMMA)))
		case p.matchTextSeq("FOR", "UPDATE"):
			query.Set("for_", New(KForClause, "kind", "UPDATE"))
		}
	}
	return New(KDeclareItem, "this", names, "kind", VarExpr(strings.Join(kind, " ")), "default", query)
}

func tsqlDeclareItemSQL(g *Generator, e *Expr) string {
	if kind := e.ArgE("kind"); kind.IsA(KVar) && strings.HasPrefix(kind.Name(), "CURSOR") && e.ArgB("default") {
		return strings.TrimLeft(g.expressions(e, exprsOpts{key: "this"})+" "+kind.Name()+" "+g.sqlKey(e, "default"), " ")
	}
	return g.declareitemSQL(e)
}

func tsqlParseUnique(p *Parser) *Expr {
	var this *Expr
	if p.matchTexts("CLUSTERED", "NONCLUSTERED") {
		this = p.s.CONSTRAINT_PARSERS[upperText(p.prev)](p)
	} else {
		this = p.parseSchema(p.parseIdVar(false, nil))
	}

	return p.expression(New(KUniqueColumnConstraint, "this", this))
}

func tsqlParseUpdate(p *Parser) *Expr {
	expression := p.baseParseUpdate()
	expression.Set("options", tsqlParseOptions(p))
	return expression
}

func tsqlParsePartition(p *Parser) *Expr {
	if !p.matchTextSeq("WITH", "(", "PARTITIONS") {
		return nil
	}

	parseRange := func() *Expr {
		low := p.parseBitwise()
		var high *Expr
		if p.matchTextSeq("TO") {
			high = p.parseBitwise()
		}

		if high != nil {
			return p.expression(New(KPartitionRange, "this", low, "expression", high))
		}
		return low
	}

	partition := p.expression(New(KPartition, "expressions", p.parseWrappedCSV(parseRange, TK_COMMA, false)))

	p.matchRParen(nil)

	return partition
}

func tsqlParseAlterTableAlter(p *Parser) *Expr {
	expression := p.baseParseAlterTableAlter()

	if expression != nil {
		collation := expression.ArgE("collate")
		if collation.IsA(KColumn) && collation.This().IsA(KIdentifier) {
			identifier := collation.This()
			collation.Set("this", New(KVar, "this", identifier.Name()))
		}
	}

	return expression
}

func tsqlParsePrimaryKeyPart(p *Parser) *Expr {
	return p.parseOrdered(nil)
}

// tsqlReserveEnd makes END a reserved word, as it is in T-SQL: it closes a BEGIN ... END block
// and is never an alias or a name (SELECT * FROM u END is not u aliased END). The tokenizer no
// longer reads the rest of a statement that starts with END as raw text, so an ELSE after the
// END of a block (...; END ELSE ...) is seen.
func tsqlReserveEnd(d *Dialect) {
	P := d.P
	P.ALIAS_TOKENS = P.ALIAS_TOKENS.Without(TK_END)
	P.COLON_PLACEHOLDER_TOKENS = P.COLON_PLACEHOLDER_TOKENS.Without(TK_END)
	P.COMMENT_TABLE_ALIAS_TOKENS = P.COMMENT_TABLE_ALIAS_TOKENS.Without(TK_END)
	P.FETCH_TOKENS = P.FETCH_TOKENS.Without(TK_END)
	P.ID_VAR_TOKENS = P.ID_VAR_TOKENS.Without(TK_END)
	P.RETURNS_TABLE_TOKENS = P.RETURNS_TABLE_TOKENS.Without(TK_END)
	P.TABLE_ALIAS_TOKENS = P.TABLE_ALIAS_TOKENS.Without(TK_END)
	P.UNNEST_OFFSET_ALIAS_TOKENS = P.UNNEST_OFFSET_ALIAS_TOKENS.Without(TK_END)
	P.UPDATE_ALIAS_TOKENS = P.UPDATE_ALIAS_TOKENS.Without(TK_END)
	P.WINDOW_ALIAS_TOKENS = P.WINDOW_ALIAS_TOKENS.Without(TK_END)

	// The other words that start a statement are reserved too: in SELECT 1 SET @x = 2, SET is no alias.
	starts := []TokenType{
		TK_SET, TK_UPDATE, TK_DELETE, TK_MERGE, TK_TRUNCATE, TK_BEGIN, TK_COMMIT, TK_DECLARE, TK_EXECUTE, TK_USE, TK_KILL, TK_COMMAND,
	}
	for _, aliases := range []*TokenSet{&P.ALIAS_TOKENS, &P.COMMENT_TABLE_ALIAS_TOKENS, &P.TABLE_ALIAS_TOKENS, &P.UPDATE_ALIAS_TOKENS, &P.WINDOW_ALIAS_TOKENS} {
		*aliases = aliases.Without(starts...)
	}

	// Nor does it read the rest of a statement after PRINT, THROW, ... as raw text, which would
	// swallow the END after it (BEGIN PRINT 'x' END); tsqlParseCommand finds where it ends.
	d.T.COMMANDS = d.T.COMMANDS.Without(TK_END, TK_COMMAND, TK_FETCH)
	for word := range tsqlCOMMANDS {
		d.T.KEYWORDS[word] = TK_COMMAND
	}
	d.tok = newTokenizerConfig(d.T, d.S)
}

// tsqlParseOpenrowset parses OPENROWSET(...). The BULK form reads files, such as
// OPENROWSET(BULK 'path/*.parquet', FORMAT = 'PARQUET') [WITH (column definitions)]; its options
// name files, formats and data sources, never tables, so they are kept as written, together with
// the WITH clause that follows. Other forms are ordinary function arguments.
// https://learn.microsoft.com/en-us/sql/t-sql/functions/openrowset-bulk-transact-sql
func tsqlParseOpenrowset(p *Parser) *Expr {
	if !pyUpperEq(p.curr.Text, "BULK") {
		args := p.parseCSV(p.parseAssignment, TK_COMMA)
		return p.expression(New(KAnonymous, "this", "OPENROWSET", "expressions", args))
	}
	start := p.curr
	depth := 0
	for p.curr.ok() {
		switch p.curr.Type {
		case TK_L_PAREN:
			depth++
		case TK_R_PAREN:
			if depth > 0 {
				depth--
				break
			}
			// Keep going through a WITH (...) clause; its closing parenthesis ends the call.
			if p.next.Type == TK_WITH {
				p.advance(2)
				if !p.matchNoAdvance(TK_L_PAREN) {
					p.raiseError("Expecting (", nil)
				}
				p.advance(1)
				continue
			}
			args := []*Expr{chunkAVar(p.findSQL(start, p.prev))}
			return p.expression(New(KAnonymous, "this", "OPENROWSET", "expressions", args))
		}
		p.advance(1)
	}
	p.raiseError("Expecting )", nil)
	return nil
}
