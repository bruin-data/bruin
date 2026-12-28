package sqlengine

import "strings"

// Vertica's query extensions: projections, historical queries (AT EPOCH), gap filling
// (TIMESERIES), LIMIT per partition (LIMIT n OVER) and event series joins (INTERPOLATE PREVIOUS
// VALUE). Each keeps its tables in the tree and is written back as Vertica SQL.

// verticaTimeseriesKey is the query argument holding a TIMESERIES clause.
const verticaTimeseriesKey = "timeseries"

// verticaInterpolate is the operator of an event series join condition.
// https://docs.vertica.com/latest/en/data-analysis/queries/joins/event-series-joins/
const verticaInterpolate = "INTERPOLATE PREVIOUS VALUE"

func customizeVerticaQueries(d *Dialect) {
	P := d.P

	// CREATE PROJECTION has a CREATE TABLE ... AS shape: a name, an optional column list, a query
	// and the layout clauses.
	// https://docs.vertica.com/latest/en/sql-reference/statements/create-statements/create-projection/standard-projection/
	P.h.parseCreate = func(p *Parser) *Expr {
		if p.curr.Type == TK_VAR && upperText(p.curr) == "PROJECTION" {
			// Parsed as a table, whose kind comes from the token text.
			p.curr.Type = TK_TABLE
		}
		return p.baseParseCreate()
	}

	// AT EPOCH LATEST | EPOCH n | TIME 'timestamp' before a query reads a past snapshot.
	// https://docs.vertica.com/latest/en/data-analysis/queries/historical-queries/
	P.STATEMENT_PARSERS[TK_VAR] = func(p *Parser) *Expr {
		if upperText(p.prev) == "AT" {
			if epoch := verticaParseEpoch(p); epoch != nil {
				query := p.parseStatement()
				if !query.IsA(KQuery) {
					p.raiseError("Expected a query after AT "+epoch.Name(), nil)
				}
				query.Set("epoch", epoch)
				return query
			}
		}
		p.retreat(p.index - 1)
		return p.parseUnkeyedStatement()
	}

	// TIMESERIES slice_time AS '3 seconds' OVER (PARTITION BY ... ORDER BY ...)
	// https://docs.vertica.com/latest/en/sql-reference/statements/select/timeseries-clause/
	P.QUERY_MODIFIER_PARSERS[TK_VAR] = func(p *Parser) (string, any) {
		if upperText(p.curr) != "TIMESERIES" {
			return "", nil
		}
		p.advance(1)
		slice := p.parseIdVar(false, nil)
		hasAlias := p.match(TK_ALIAS)
		length := p.parseString()
		if slice == nil || !hasAlias || length == nil || !p.matchNoAdvance(TK_OVER) {
			p.raiseError("Expected TIMESERIES slice AS 'length' OVER (...)", nil)
		}
		window := p.parseWindow(New(KAlias, "this", length, "alias", slice), false)
		return verticaTimeseriesKey, anyExpr(window)
	}

	// LIMIT n OVER (PARTITION BY ... ORDER BY ...) keeps n rows per partition; the window holds
	// the count. https://docs.vertica.com/latest/en/sql-reference/statements/select/limit-clause/
	limit := P.QUERY_MODIFIER_PARSERS[TK_LIMIT]
	P.QUERY_MODIFIER_PARSERS[TK_LIMIT] = func(p *Parser) (string, any) {
		key, value := limit(p)
		if l, ok := value.(*Expr); ok && l.IsA(KLimit) && p.matchNoAdvance(TK_OVER) {
			l.Set("expression", p.parseWindow(l.Expression(), false))
		}
		return key, value
	}

	// left INTERPOLATE PREVIOUS VALUE right, in a join condition.
	P.h.parseRange = func(p *Parser, this *Expr, parseIs bool) *Expr {
		this = p.baseParseRange(this, parseIs)
		if this != nil && p.matchTextSeq("INTERPOLATE", "PREVIOUS", "VALUE") {
			return p.expression(New(KOperator, "this", this, "operator", verticaInterpolate, "expression", p.parseBitwise()))
		}
		return this
	}

	// Hints such as INSERT /*+ DIRECT */ and SELECT /*+ LABEL(x) */ stay in place; Postgres reads
	// them as plain comments. https://docs.vertica.com/latest/en/sql-reference/language-elements/hints/
	d.T._COMMENTS["/*+"] = "*/"
	d.tok = newTokenizerConfig(d.T, d.S)
	G := d.G
	G.QUERY_HINTS = true

	G.AFTER_HAVING_MODIFIER_TRANSFORMS[verticaTimeseriesKey] = func(g *Generator, e *Expr) string {
		window := e.ArgE(verticaTimeseriesKey)
		if window == nil {
			return ""
		}
		slice := window.This()
		spec := window.Copy()
		spec.Set("this", nil)
		return g.seg("TIMESERIES") + " " + g.sql(slice.ArgE("alias")) + " AS " + g.sql(slice.This()) + g.sql(spec)
	}
	G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS = append([]string{verticaTimeseriesKey}, G.AFTER_HAVING_MODIFIER_TRANSFORMS_KEYS...)

	generatorFor := func(kind Kind) GenFunc {
		if f := G.TRANSFORMS[kind]; f != nil {
			return f
		}
		return G.methods[kind]
	}

	operator := generatorFor(KOperator)
	G.TRANSFORMS[KOperator] = func(g *Generator, e *Expr) string {
		if e.Text("operator") == verticaInterpolate {
			return g.sql(e.This()) + " " + verticaInterpolate + " " + g.sql(e.Expression())
		}
		return operator(g, e)
	}

	for _, kind := range []Kind{KSelect, KUnion, KIntersect, KExcept} {
		query := generatorFor(kind)
		G.TRANSFORMS[kind] = func(g *Generator, e *Expr) string {
			epoch := e.ArgE("epoch")
			if epoch == nil {
				return query(g, e)
			}
			return "AT " + epoch.Name() + " " + g.sql(epoch.ArgE("value")) + " " + strings.TrimLeft(query(g, e), " ")
		}
	}
}

// verticaParseEpoch parses the epoch after AT: EPOCH LATEST, EPOCH n or TIME 'timestamp'.
func verticaParseEpoch(p *Parser) *Expr {
	var name string
	var value *Expr
	switch {
	case p.matchTextSeq("EPOCH", "LATEST"):
		name, value = "EPOCH", chunkAVar("LATEST")
	case p.matchTextSeq("EPOCH"):
		name, value = "EPOCH", p.parseNumber()
	case p.matchTextSeq("TIME"):
		name, value = "TIME", p.parseString()
	default:
		return nil
	}
	if value == nil {
		p.raiseError("Expected an epoch after AT "+name, nil)
	}
	return New(KProperty, "this", chunkAVar(name), "value", value)
}
