package sqlengine

// Dremio: Trino's SQL plus Dremio's version references (AT BRANCH / TAG / COMMIT / REF /
// SNAPSHOT / TIMESTAMP) and its CREATE TABLE layout clauses.
// https://docs.dremio.com/current/reference/sql/commands/

func init() { registerCustomizer("dremio", customizeDremio) }

func customizeDremio(d *Dialect) {
	d.P.h.parseVersion = dremioParseVersion
	d.P.h.parseInsertTable = dremioParseInsertTable
	d.G.h.versionSQL = dremioVersionSQL
	// LIMIT n OFFSET m, the order Dremio documents; Trino writes OFFSET first.
	d.G.h.offsetLimitModifiers = (*Generator).baseOffsetLimitModifiers

	// CREATE TABLE t [(columns)] [PARTITION BY (...)] [LOCALSORT BY (...)] [AS query]
	// https://docs.dremio.com/current/reference/sql/commands/apache-iceberg-tables/apache-iceberg-create/
	d.P.PROPERTY_PARSERS["LOCALSORT"] = func(p *Parser, _ propKwargs) any {
		if !p.matchTextSeq("BY") {
			p.raiseError("Expected BY after LOCALSORT", nil)
		}
		return p.expression(New(KSortKeyProperty, "this", p.parseWrappedIdVars(false)))
	}
	// Both clauses follow the column list; Trino would put them in WITH (...).
	d.G.PROPERTIES_LOCATION[KPartitionedByProperty] = Loc_POST_SCHEMA
	d.G.PROPERTIES_LOCATION[KSortKeyProperty] = Loc_POST_SCHEMA
	d.G.methods[KPartitionedByProperty] = func(g *Generator, e *Expr) string {
		return "PARTITION BY (" + g.expressions(e.This(), exprsOpts{flat: true}) + ")"
	}
	d.G.methods[KSortKeyProperty] = func(g *Generator, e *Expr) string {
		return "LOCALSORT BY (" + g.expressions(e, exprsOpts{key: "this", flat: true}) + ")"
	}
}

// dremioParseInsertTable parses INSERT INTO t [AT BRANCH b] [(columns)]: the branch comes
// between the table and its column list.
func dremioParseInsertTable(p *Parser) *Expr {
	this := p.baseParseInsertTable()
	if !this.IsA(KTable) {
		return this
	}
	if version := p.parseVersion(); version != nil {
		this.Set("version", version)
		return p.parseSchema(this)
	}
	return this
}

// dremioVersionKinds are the words that may follow AT after a table name. A table reads the
// branch, tag, commit or reference it names, or the snapshot or point in time it pins.
// https://docs.dremio.com/current/reference/sql/commands/select/
var dremioVersionKinds = map[string]bool{
	"BRANCH": true, "TAG": true, "COMMIT": true, "REF": true, "REFERENCE": true,
	"SNAPSHOT": true, "TIMESTAMP": true,
}

// dremioParseVersion parses AT <kind> <value> [AS OF <timestamp>] after a table name, and falls
// back to the standard time travel clauses (FOR TIMESTAMP AS OF ...) otherwise. The version is
// kept with kind "AT"; a branch, tag or reference read AS OF a timestamp keeps that timestamp in
// as_of.
func dremioParseVersion(p *Parser) *Expr {
	if !pyUpperEq(p.curr.Text, "AT") || p.next == nil || !dremioVersionKinds[upperText(p.next)] {
		return p.baseParseVersion()
	}
	p.advance(1)
	kind := upperText(p.curr)
	p.advance(1)

	var value *Expr
	switch {
	case kind == "TIMESTAMP":
		value = p.parseBitwise()
	case p.curr.Type == TK_STRING || p.curr.Type == TK_NUMBER:
		value = p.parsePrimary()
	default:
		value = p.parseIdVar(true, nil)
	}
	if value == nil {
		p.raiseError("Expected a value after AT "+kind, nil)
	}
	version := p.expression(New(KVersion, "this", kind, "kind", "AT", "expression", value))
	if p.matchTextSeq("AS", "OF") {
		version.Set("as_of", p.parseBitwise())
	}
	return version
}

func dremioVersionSQL(g *Generator, e *Expr) string {
	switch e.Text("kind") {
	case "AT":
		sql := "AT " + e.Name() + " " + g.sqlKey(e, "expression")
		if e.ArgB("as_of") {
			sql += " AS OF " + g.sqlKey(e, "as_of")
		}
		return sql
	case "AS OF":
		// Time travel read from another dialect (FOR TIMESTAMP AS OF / FOR VERSION AS OF).
		if e.Name() == "VERSION" {
			return "AT SNAPSHOT " + g.sqlKey(e, "expression")
		}
		return "AT " + e.Name() + " " + g.sqlKey(e, "expression")
	}
	return g.baseVersionSQL(e)
}
