package sqlengine

import (
	"regexp"
)

func init() { registerCustomizer("trino", customizeTrino) }

func customizeTrino(d *Dialect) {
	P := d.P

	P.FUNCTIONS["VERSION"] = fromArgList(KCurrentVersion)

	P.FUNCTION_PARSERS["TRIM"] = func(p *Parser) *Expr { return p.parseTrim() }
	P.FUNCTION_PARSERS["JSON_QUERY"] = trinoParseJSONQuery
	P.FUNCTION_PARSERS["JSON_VALUE"] = func(p *Parser) *Expr { return p.parseJsonValue(true) }
	P.FUNCTION_PARSERS["LISTAGG"] = func(p *Parser) *Expr { return p.parseStringAgg() }

	P.h.parseCte = trinoParseCte

	for _, dt := range []DType{DT_TIMESTAMP, DT_TIMESTAMPTZ, DT_TIME, DT_TIMETZ} {
		P.TYPE_LITERAL_PARSERS[dt] = trinoParseTemporalLiteral
	}

	G := d.G

	T := G.TRANSFORMS
	T[KArraySum] = func(g *Generator, e *Expr) string {
		return "REDUCE(" + g.sqlKey(e, "this") + ", 0, (acc, x) -> acc + x, acc -> acc)"
	}
	T[KArrayUniqueAgg] = func(g *Generator, e *Expr) string {
		return "ARRAY_AGG(DISTINCT " + g.sqlKey(e, "this") + ")"
	}
	T[KCurrentVersion] = renameFunc("VERSION")
	T[KFromISO8601TimestampNanos] = renameFunc("FROM_ISO8601_TIMESTAMP_NANOS")
	T[KGroupConcat] = func(g *Generator, e *Expr) string {
		return groupconcatSQL(g, e, "LISTAGG", ",", true, true)
	}
	T[KLocationProperty] = func(g *Generator, e *Expr) string { return g.propertySQL(e) }
	T[KMerge] = mergeWithoutTargetSQL
	T[KSelect] = transformPreprocess([]func(*Expr) *Expr{
		transformEliminateQualify,
		transformEliminateDistinctOn,
		transformExplodeProjectionToUnnest(1),
		transformEliminateSemiAndAntiJoins,
		prestoAmendExplodedColumnTable,
	}, nil)
	T[KStabilityProperty] = func(g *Generator, e *Expr) string {
		if e.Name() == "IMMUTABLE" {
			return "DETERMINISTIC"
		}
		return "NOT DETERMINISTIC"
	}
	T[KTimeStrToTime] = func(g *Generator, e *Expr) string { return timestrtotimeSQL(g, e, true) }
	T[KTrim] = func(g *Generator, e *Expr) string { return trimSQL(g, e, "") }

	G.methods[KJSONExtract] = trinoJSONExtractSQL
	G.methods[KFunctionSpecification] = trinoFunctionspecificationSQL
	G.methods[KIfBlock] = routineIfblockSQL
	G.methods[KCaseStatement] = routineCasestatementSQL
	G.methods[KWhileBlock] = routineWhileblockSQL
	G.methods[KLoopBlock] = routineLoopblockSQL
	G.methods[KRepeatBlock] = routineRepeatblockSQL
	G.methods[KLeave] = func(g *Generator, e *Expr) string { return "LEAVE " + g.sqlKey(e, "this") }
	G.methods[KIterate] = func(g *Generator, e *Expr) string { return "ITERATE " + g.sqlKey(e, "this") }
}

// trinoParseCte parses a WITH clause entry: FUNCTION <name>(...) starts an inline SQL function
// specification, as opposed to a CTE that happens to be named function (WITH function AS (...)).
// https://trino.io/docs/current/udf/sql.html
func trinoParseCte(p *Parser) *Expr {
	if p.matchNoAdvance(TK_FUNCTION) && p.s.ID_VAR_TOKENS.Has(p.next.Type) {
		p.advance(1)
		return trinoParseFunctionSpecification(p)
	}

	return p.baseParseCte()
}

func trinoParseFunctionSpecification(p *Parser) *Expr {
	this := p.parseUserDefinedFunction(TK_FUNCTION)

	// The WITH (...) properties are collected apart from the characteristics so that they are
	// generated as their own clause at the end
	var characteristics, properties []*Expr
	for {
		if p.match(TK_WITH) {
			parseProperty := func() *Expr { return p.parseKeyValueProperty(nil) }
			properties = append(properties, p.parseWrappedCSV(parseProperty, TK_COMMA, false)...)
			continue
		}

		if p.matchTextSeq("NOT", "DETERMINISTIC") {
			characteristics = append(characteristics, p.expression(New(KStabilityProperty, "this", LiteralString("VOLATILE"))))
			continue
		}

		characteristic := p.parseProperty()
		if !truthy(characteristic) {
			break
		}
		characteristics = append(characteristics, chunkAEnsureList(characteristic)...)
	}

	var characteristicsExpr, propertiesExpr *Expr
	if len(characteristics) > 0 {
		characteristicsExpr = p.expression(New(KProperties, "expressions", characteristics))
	}
	if len(properties) > 0 {
		propertiesExpr = p.expression(New(KProperties, "expressions", properties))
	}

	return p.expression(New(
		KFunctionSpecification,
		"this", this,
		"characteristics", characteristicsExpr,
		"properties", propertiesExpr,
		"expression", p.parseRoutineStatement(),
	))
}

func trinoFunctionspecificationSQL(g *Generator, e *Expr) string {
	characteristicsSQL := ""
	if characteristics := e.ArgE("characteristics"); characteristics != nil {
		characteristicsSQL = g.properties(characteristics, " ", " ", "", false)
	}
	withSQL := ""
	if properties := e.ArgE("properties"); properties != nil {
		withSQL = " " + g.withProperties(properties)
	}
	body := g.sqlKey(e, "expression")
	return "FUNCTION " + g.sqlKey(e, "this") + characteristicsSQL + withSQL + " " + body
}

var trinoFractionalSecondsRE = regexp.MustCompile(`:\d+\.(\d+)`)

// trinoParseTemporalLiteral parses a time or timestamp literal such as TIMESTAMP '... 00:00:00.12'
// into a cast whose type has the literal's precision (here 2), unless the type sets one.
func trinoParseTemporalLiteral(p *Parser, this, dataType *Expr) *Expr {
	if len(dataType.Expressions()) == 0 {
		precision := 0
		if m := trinoFractionalSecondsRE.FindStringSubmatch(this.Name()); m != nil {
			precision = len([]rune(m[1]))
		}
		dataType.Set("expressions", []*Expr{New(KDataTypeParam, "this", LiteralInt(precision))})
	}
	return p.expression(New(KCast, "this", this, "to", dataType))
}

func trinoParseJSONQueryQuote(p *Parser) *Expr {
	if !(p.matchTextSeq("KEEP", "QUOTES") || p.matchTextSeq("OMIT", "QUOTES")) {
		return nil
	}

	option := pyUpper(p.tokens[p.index-2].Text)
	return p.expression(New(
		KJSONExtractQuote,
		"option", option,
		"scalar", p.matchTextSeq("ON", "SCALAR", "STRING"),
	))
}

// trinoParseJSONQuery parses the arguments of JSON_QUERY(json, path [wrapper option]
// [quote option] [ON condition]) into a JSONExtract with json_query set. The path is false, not
// nil, when there is no comma.
func trinoParseJSONQuery(p *Parser) *Expr {
	this := p.parseBitwise()
	var expression any = false
	if p.match(TK_COMMA) {
		expression = p.parseBitwise()
	}
	option := p.parseVarFromOptions(p.s.JSON_QUERY_OPTIONS, false)
	quote := trinoParseJSONQueryQuote(p)
	onCondition := p.parseOnCondition()
	return p.expression(New(
		KJSONExtract,
		"this", this,
		"expression", expression,
		"option", option,
		"json_query", true,
		"quote", quote,
		"on_condition", onCondition,
	))
}

func trinoJSONExtractSQL(g *Generator, e *Expr) string {
	if !e.ArgB("json_query") {
		return prestoJSONExtractSQL(g, e)
	}

	jsonPath := g.sqlKey(e, "expression")
	option := g.sqlKey(e, "option")
	if option != "" {
		option = " " + option
	}

	quote := g.sqlKey(e, "quote")
	if quote != "" {
		quote = " " + quote
	}

	onCondition := g.sqlKey(e, "on_condition")
	if onCondition != "" {
		onCondition = " " + onCondition
	}

	return g.fn(
		"JSON_QUERY",
		e.Arg("this"),
		jsonPath+option+quote+onCondition,
	)
}
