package sqlengine

// Azure Synapse Analytics (dedicated and serverless SQL pools): T-SQL with its own table options,
// CREATE TABLE AS SELECT and RENAME OBJECT.
// https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-as-select-azure-sql-data-warehouse

func init() { registerCustomizer("synapse", customizeSynapse) }

func customizeSynapse(d *Dialect) {
	// BEGIN ... END blocks, IF and WHILE parse as in T-SQL.
	tsqlReserveEnd(d)
	P := d.P
	tsqlParseCompoundAssignments(P)
	// CREATE TABLE ... WITH (CLUSTERED COLUMNSTORE INDEX [ORDER (...)] | CLUSTERED INDEX (...),
	// PARTITION (...)). DISTRIBUTION = ... and HEAP already parse as properties.
	clusteredBy := P.PROPERTY_PARSERS["CLUSTERED"]
	P.PROPERTY_PARSERS["CLUSTERED"] = func(p *Parser, kw propKwargs) any {
		if p.matchNoAdvance(TK_INDEX) || pyUpperEq(p.curr.Text, "COLUMNSTORE") {
			return synapseKeywordOption(p, "CLUSTERED", "")
		}
		return clusteredBy(p, kw)
	}
	// The tokenizer reads CLUSTERED INDEX as one token.
	P.PROPERTY_PARSERS["CLUSTERED INDEX"] = func(p *Parser, _ propKwargs) any {
		return synapseKeywordOption(p, "CLUSTERED", "INDEX ")
	}
	partitionOf := P.PROPERTY_PARSERS["PARTITION"]
	P.PROPERTY_PARSERS["PARTITION"] = func(p *Parser, kw propKwargs) any {
		if p.matchNoAdvance(TK_L_PAREN) {
			return synapseKeywordOption(p, "PARTITION", "")
		}
		return partitionOf(p, kw)
	}

	// RENAME OBJECT [::] name TO new_name is a statement, not a command to keep as text.
	d.T.COMMANDS = d.T.COMMANDS.Without(TK_RENAME)
	d.tok = newTokenizerConfig(d.T, d.S)
	P.STATEMENT_PARSERS[TK_RENAME] = synapseParseRename

	d.G.h.createSQL = synapseCreateSQL
	d.G.h.alterSQL = synapseAlterSQL
	d.G.methods[KProperty] = synapsePropertySQL
}

// synapseKeywordOption parses a table option that is a keyword followed by more words or a
// parenthesized list, up to the comma or parenthesis that ends it, and keeps the rest as written:
// CLUSTERED COLUMNSTORE INDEX ORDER (a), PARTITION (a RANGE RIGHT FOR VALUES (1, 2)).
func synapseKeywordOption(p *Parser, keyword, prefix string) *Expr {
	start := p.curr
	depth := 0
	for p.curr.ok() {
		switch p.curr.Type {
		case TK_L_PAREN:
			depth++
		case TK_R_PAREN:
			if depth == 0 {
				return synapseOptionValue(p, keyword, prefix, start)
			}
			depth--
		case TK_COMMA:
			if depth == 0 {
				return synapseOptionValue(p, keyword, prefix, start)
			}
		}
		p.advance(1)
	}
	return synapseOptionValue(p, keyword, prefix, start)
}

func synapseOptionValue(p *Parser, keyword, prefix string, start *Token) *Expr {
	if start == p.curr {
		p.raiseError("Expected a value after "+keyword, nil)
	}
	return p.expression(New(KProperty, "this", chunkAVar(keyword), "value", chunkAVar(prefix+p.findSQL(start, p.prev))))
}

// synapseKeywordOptions are the table options synapseKeywordOption parses; they are written back
// as keyword and value, with no "=".
var synapseKeywordOptions = map[string]bool{"CLUSTERED": true, "PARTITION": true}

func synapsePropertySQL(g *Generator, e *Expr) string {
	if synapseKeywordOptions[e.Name()] && e.ArgE("value").IsA(KVar) {
		return e.Name() + " " + e.ArgE("value").Name()
	}
	return g.propertySQL(e)
}

func synapseParseRename(p *Parser) *Expr {
	start := p.prev
	if !p.matchTextSeq("OBJECT") {
		return p.parseAsCommand(start)
	}
	p.match(TK_DCOLON)
	this := p.parseTableParts(false, false, false, false)
	if !p.matchTextSeq("TO") {
		p.raiseError("Expected TO after the object to rename", nil)
	}
	newName := p.parseTableParts(false, false, false, false)
	return p.expression(New(
		KAlter,
		"this", this,
		"kind", "TABLE",
		"actions", []*Expr{p.expression(New(KAlterRename, "this", newName))},
	))
}

// synapseAlterSQL writes a table rename as RENAME OBJECT, the only way Synapse renames a table.
// Both names are written without aliases, which RENAME OBJECT does not take, so a name a rewrite
// aliased to its old one (dbo.old_dev AS old) stays a plain name.
func synapseAlterSQL(g *Generator, e *Expr) string {
	actions := e.ArgL("actions")
	if len(actions) == 1 && actions[0].IsA(KAlterRename) && e.KindText() == "TABLE" {
		return "RENAME OBJECT " + synapseObjectName(g, e.This()) + " TO " + synapseObjectName(g, actions[0].This())
	}
	return tsqlAlterSQL(g, e)
}

func synapseObjectName(g *Generator, table *Expr) string {
	if table.Alias() == "" {
		return g.sql(table)
	}
	table = table.Copy()
	table.Set("alias", nil)
	return g.sql(table)
}

// synapseCreateSQL keeps CREATE TABLE ... AS SELECT as written: Synapse runs CTAS natively, and
// its table options (DISTRIBUTION, HEAP, ...) have no place in the SELECT ... INTO T-SQL uses.
func synapseCreateSQL(g *Generator, e *Expr) string {
	query := e.Expression()
	if e.KindText() != "TABLE" || e.ArgB("exists") || e.Find(KLikeProperty) != nil || !query.IsA(KQuery) {
		return tsqlCreateSQL(g, e)
	}
	// CTEs moved up to the CREATE go back into the query: CTAS takes them after AS.
	if with := e.ArgE("with_"); with != nil {
		query.Set("with_", with.Pop())
	}
	return g.baseCreateSQL(e)
}
