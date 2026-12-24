package sqlengine

// Vertica: Postgres's SQL plus Vertica's table layout clauses (ORDER BY, SEGMENTED BY /
// UNSEGMENTED, KSAFE, PARTITION BY ... GROUP BY) and its DATEDIFF / DATEADD functions.
// https://docs.vertica.com/latest/en/sql-reference/statements/create-statements/create-table/

func init() { registerCustomizer("vertica", customizeVertica) }

// verticaLayoutClauses are the table layout clauses that follow a CREATE TABLE's column list, or
// the query of a CREATE TABLE ... AS. Each is kept as written, keyword and value.
var verticaLayoutClauses = map[string]bool{
	"ORDER BY": true, "SEGMENTED": true, "UNSEGMENTED": true, "KSAFE": true, "PARTITION BY": true,
}

// verticaLayoutStart are the layout clause keywords that are words rather than keyword tokens.
var verticaLayoutStart = map[string]bool{"SEGMENTED": true, "UNSEGMENTED": true, "KSAFE": true}

func customizeVertica(d *Dialect) {
	P := d.P
	for keyword := range verticaLayoutClauses {
		P.PROPERTY_PARSERS[keyword] = func(p *Parser, _ propKwargs) any {
			return verticaLayoutClause(p, keyword)
		}
	}

	// DATEDIFF(part, start, end) and DATEADD / TIMESTAMPADD(part, n, ts), as in Redshift. Postgres
	// reads DATEDIFF's first argument as a date.
	// https://docs.vertica.com/latest/en/sql-reference/functions/data-type-specific-functions/datetime-functions/datediff/
	P.FUNCTIONS["DATEDIFF"] = redshiftBuildDateDelta(KTsOrDsDiff)
	P.FUNCTIONS["TIMESTAMPDIFF"] = redshiftBuildDateDelta(KTsOrDsDiff)
	P.FUNCTIONS["DATEADD"] = redshiftBuildDateDelta(KTsOrDsAdd)
	P.FUNCTIONS["TIMESTAMPADD"] = redshiftBuildDateDelta(KTsOrDsAdd)

	// A CREATE TABLE ... AS query that ends with a table name is followed directly by the layout
	// clauses, which are not the table's alias: SELECT * FROM src SEGMENTED BY HASH(a) ALL NODES.
	// TIMESERIES, a reserved word, starts a gap filling clause. Quoted names are still aliases.
	P.h.parseTableAlias = func(p *Parser, aliasTokens *TokenSet) *Expr {
		if p.curr.Type == TK_VAR && (verticaLayoutStart[upperText(p.curr)] || upperText(p.curr) == "TIMESERIES") {
			return nil
		}
		return p.baseParseTableAlias(aliasTokens)
	}

	G := d.G
	G.TRANSFORMS[KDateAdd] = redshiftDateDeltaSQL("DATEADD")
	G.TRANSFORMS[KDateDiff] = redshiftDateDeltaSQL("DATEDIFF")
	G.TRANSFORMS[KTsOrDsAdd] = redshiftDateDeltaSQL("DATEADD")
	G.TRANSFORMS[KTsOrDsDiff] = redshiftDateDeltaSQL("DATEDIFF")

	G.PROPERTIES_LOCATION[KProperty] = Loc_POST_SCHEMA
	G.h.locateProperties = verticaLocateProperties
	property := G.methods[KProperty]
	G.methods[KProperty] = func(g *Generator, e *Expr) string {
		if verticaIsLayoutClause(e) {
			if value := e.ArgE("value"); value.IsA(KVar) {
				return e.Name() + " " + value.Name()
			}
			return e.Name()
		}
		return property(g, e)
	}

	customizeVerticaQueries(d)
}

// verticaLayoutClause parses the rest of a layout clause up to the next layout clause, the end of
// the statement or a closing parenthesis, and keeps it as written: SEGMENTED BY HASH(a) ALL NODES,
// PARTITION BY YEAR(d) GROUP BY d.
func verticaLayoutClause(p *Parser, keyword string) *Expr {
	start := p.curr
	depth := 0
loop:
	for p.curr.ok() {
		switch {
		case p.curr.Type == TK_L_PAREN:
			depth++
		case p.curr.Type == TK_R_PAREN:
			if depth == 0 {
				break loop
			}
			depth--
		// A quoted name or a string spelled like a clause keyword is part of the value.
		case depth == 0 && (p.curr.Type == TK_SEMICOLON ||
			(verticaLayoutClauses[upperText(p.curr)] && p.curr.Type != TK_IDENTIFIER && p.curr.Type != TK_STRING)):
			break loop
		}
		p.advance(1)
	}
	if start == p.curr && keyword != "KSAFE" && keyword != "UNSEGMENTED" {
		p.raiseError("Expected a value after "+keyword, nil)
	}
	// A clause without a value, such as a bare KSAFE, keeps true.
	value := Boolean(true)
	if start != p.curr {
		value = chunkAVar(p.findSQL(start, p.prev))
	}
	return p.expression(New(KProperty, "this", chunkAVar(keyword), "value", value))
}

func verticaIsLayoutClause(e *Expr) bool {
	value := e.ArgE("value")
	return e.Is(KProperty) && verticaLayoutClauses[e.Name()] && value.IsA(KVar, KBoolean)
}

// verticaLocateProperties writes the layout clauses of a CREATE TABLE ... AS after its query,
// where Vertica expects them; with a column list they follow the columns.
func verticaLocateProperties(g *Generator, properties *Expr) propLocations {
	locs := g.baseLocateProperties(properties)
	create := properties.Parent()
	if create == nil || !create.IsA(KCreate) || create.ArgE("expression") == nil {
		return locs
	}
	var rest []*Expr
	for _, prop := range locs[Loc_POST_SCHEMA] {
		if verticaIsLayoutClause(prop) {
			locs[Loc_POST_EXPRESSION] = append(locs[Loc_POST_EXPRESSION], prop)
		} else {
			rest = append(rest, prop)
		}
	}
	locs[Loc_POST_SCHEMA] = rest
	return locs
}
