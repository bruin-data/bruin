package sqlengine

import "strings"

// Snowflake Scripting: [DECLARE ...] BEGIN ... [EXCEPTION WHEN ... THEN ...] END blocks, with LET,
// assignments, IF / ELSEIF / ELSE, CASE, FOR, WHILE, REPEAT, LOOP, BREAK / CONTINUE and RETURN
// inside them. Any other statement in a block is an ordinary SQL statement.
// https://docs.snowflake.com/en/developer-guide/snowflake-scripting/index

func customizeSnowflakeScripting(d *Dialect) {
	P := d.P
	// Keep the literal separate from IMMEDIATE and any runtime concatenation.
	d.T.COMMANDS = d.T.COMMANDS.Without(TK_EXECUTE)
	d.tok = newTokenizerConfig(d.T, d.S)
	P.STATEMENT_PARSERS[TK_EXECUTE] = snowflakeParseExecute
	P.h.parseBlock = func(p *Parser) *Expr {
		// A quoted procedure body ends here, not at the end of the batch.
		if !p.next.ok() && (p.curr.Type == TK_RAW_STRING || p.curr.Type == TK_STRING) {
			return p.parseString()
		}
		return p.baseParseBlock()
	}
	P.h.parseRoutineStatement = snowflakeParseScriptStatement
	// BEGIN alone, BEGIN TRANSACTION, BEGIN WORK and BEGIN NAME n start a transaction; any other
	// BEGIN starts a block.
	P.STATEMENT_PARSERS[TK_BEGIN] = func(p *Parser) *Expr {
		if !p.curr.ok() || snowflakeBeginsTransaction(p) {
			return p.parseTransaction()
		}
		return snowflakeParseBlockBody(p, nil)
	}
	// SELECT ... INTO :a, :b sets script variables; Snowflake has no SELECT INTO table.
	parseInto := P.h.parseInto
	P.h.parseInto = func(p *Parser) *Expr {
		if !p.matchNoAdvance(TK_INTO) || p.next.Type != TK_COLON {
			return parseInto(p)
		}
		p.advance(1)
		variables := p.parseCSV(p.parseBitwise, TK_COMMA)
		return p.expression(New(KInto, "expressions", variables, "variables", true))
	}
	// DECLARE is a word in Snowflake: a block's declarations reach parseExpression.
	parseExpression := P.h.parseExpression
	P.h.parseExpression = func(p *Parser) *Expr {
		// A quoted "DECLARE" is a variable name, which matchTextSeq does not match.
		if p.index == 0 && p.matchTextSeq("DECLARE") {
			return snowflakeParseDeclareBlock(p)
		}
		return parseExpression(p)
	}

	G := d.G
	intoSQL := G.h.intoSQL
	G.h.intoSQL = func(g *Generator, e *Expr) string {
		if e.ArgB("variables") {
			return g.seg("INTO") + " " + g.expressions(e, exprsOpts{flat: true})
		}
		return intoSQL(g, e)
	}
	G.methods[KBlock] = snowflakeBlockSQL
	G.h.executeSQL = func(g *Generator, e *Expr) string {
		if !e.ArgB("immediate") {
			return g.baseExecuteSQL(e)
		}
		sql := "EXECUTE IMMEDIATE " + g.sql(e.This())
		if len(e.Expressions()) > 0 {
			sql += " USING (" + g.expressions(e, exprsOpts{flat: true}) + ")"
		}
		return sql
	}
	// Inside a block a bare BEGIN opens a nested block, so a transaction there is BEGIN TRANSACTION.
	transactionSQL := G.h.transactionSQL
	G.h.transactionSQL = func(g *Generator, e *Expr) string {
		sql := transactionSQL(g, e)
		if sql == "BEGIN" && e.FindAncestor(KBlock) != nil {
			return "BEGIN TRANSACTION"
		}
		return sql
	}
	G.methods[KDeclareItem] = snowflakeDeclareItemSQL
	G.methods[KIfBlock] = routineIfblockSQL
	G.methods[KCaseStatement] = routineCasestatementSQL
	for kind, base := range map[Kind]GenFunc{KWhileBlock: routineWhileblockSQL, KLoopBlock: routineLoopblockSQL, KRepeatBlock: routineRepeatblockSQL, KForIn: snowflakeForSQL} {
		G.methods[kind] = func(g *Generator, e *Expr) string {
			return base(g, e) + snowflakeEndLabelSQL(g, e)
		}
	}
	G.methods[KLeave] = func(g *Generator, e *Expr) string { return strings.TrimSpace("BREAK " + g.sqlKey(e, "this")) }
	G.methods[KIterate] = func(g *Generator, e *Expr) string { return strings.TrimSpace("CONTINUE " + g.sqlKey(e, "this")) }
	// A bare RAISE re-raises the current exception; it has nothing after the word.
	command := G.methods[KCommand]
	G.methods[KCommand] = func(g *Generator, e *Expr) string { return strings.TrimRight(command(g, e), " ") }
	G.methods[KReturn] = func(g *Generator, e *Expr) string { return strings.TrimSpace("RETURN " + g.sqlKey(e, "this")) }
}

func snowflakeParseExecute(p *Parser) *Expr {
	start := p.prev
	if p.matchTextSeq("IMMEDIATE") && (!p.next.ok() || p.next.Type == TK_USING) && p.matchAnyNoAdvance(TK_RAW_STRING, TK_STRING) {
		body := snowflakeQuotedSQL(p, p.parseString())
		var bindings []*Expr
		if p.match(TK_USING) {
			bindings = p.parseWrappedCSV(p.parseDisjunction, TK_COMMA, false)
		}
		return p.expression(New(KExecute, "this", body, "immediate", true, "expressions", bindings))
	}
	return p.parseAsCommand(start)
}

func snowflakeQuotedSQL(p *Parser, literal *Expr) *Expr {
	// Reuse the statement parser, including BEGIN/END handling. Leave bodies we
	// cannot parse intact instead of emitting a partially parsed statement.
	sql := literal.Text("this")
	tokens, err := p.d.Tokenize(sql)
	if err != nil {
		return literal
	}
	inner := p.d.pooledParser(nil)
	defer releaseParser(inner)
	inner.depth, inner.maxNodes = p.depth, p.maxNodes
	statements, err := inner.ParseTokens(tokens, sql)
	p.nodeCount += inner.nodeCount
	if err != nil || len(statements) != 1 || statements[0] == nil {
		return literal
	}
	return p.expression(New(KBlock, "expressions", statements, "quoted", true, "dollar", literal.IsA(KRawString)))
}

// snowflakeParseScriptStatement parses one statement of a block: a scripting statement, or else
// an ordinary SQL statement.
func snowflakeParseScriptStatement(p *Parser) *Expr {
	switch {
	case p.match(TK_BEGIN):
		// Inside a block a bare BEGIN opens a nested block, so a transaction names itself.
		if snowflakeBeginsTransaction(p) {
			return p.parseTransaction()
		}
		return snowflakeParseBlockBody(p, nil)
	case p.matchTextSeq("DECLARE"):
		return snowflakeParseDeclareBlock(p)
	case p.matchTextSeq("LET"):
		item := snowflakeParseDeclaration(p, true)
		item.Set("let", true)
		return item
	case p.matchTextSeq("IF"):
		return parseRoutineIf(p)
	case p.match(TK_CASE):
		return parseRoutineCase(p)
	case p.match(TK_FOR):
		return snowflakeEndLabel(p, snowflakeParseFor(p))
	case p.matchTextSeq("WHILE"):
		condition := p.parseDisjunction()
		snowflakeExpectWord(p, "DO", "LOOP")
		body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
		snowflakeExpectWord(p, "WHILE", "LOOP")
		return snowflakeEndLabel(p, p.expression(New(KWhileBlock, "this", condition, "body", body)))
	case p.matchTextSeq("LOOP"):
		return snowflakeEndLabel(p, parseRoutineLoop(p, nil))
	case p.matchTextSeq("REPEAT"):
		return snowflakeEndLabel(p, parseRoutineRepeat(p, nil))
	case p.matchTexts("BREAK", "EXIT"):
		return p.expression(New(KLeave, "this", snowflakeOptionalLabel(p)))
	case p.matchTexts("CONTINUE", "ITERATE"):
		return p.expression(New(KIterate, "this", snowflakeOptionalLabel(p)))
	case p.matchTextSeq("RETURN"):
		if !p.curr.ok() {
			return p.expression(New(KReturn, "this", New(KVar, "this", "")))
		}
		return p.expression(New(KReturn, "this", p.parseDisjunction()))
	case p.matchTexts("OPEN", "CLOSE", "RAISE") || p.match(TK_FETCH):
		// Cursor and exception statements name cursors and exceptions, not tables.
		return p.parseAsCommand(p.prev)
	case p.match(TK_COMMAND):
		// The tokenizer gathers a command's text only at the start of the script or after a
		// semicolon, so after THEN or DO the command takes its tokens to the end of the
		// statement: CALL a.p(1).
		return p.parseAsCommand(p.prev)
	}
	return p.parseStatement()
}

// snowflakeBeginsTransaction reports whether the BEGIN just read starts a transaction: BEGIN
// TRANSACTION, BEGIN WORK or BEGIN NAME n.
func snowflakeBeginsTransaction(p *Parser) bool {
	return p.matchTextSeqNoAdvance("TRANSACTION") || p.matchTextSeqNoAdvance("WORK") || p.matchTextSeqNoAdvance("NAME")
}

func snowflakeExpectWord(p *Parser, words ...string) {
	if !p.matchTexts(words...) {
		p.raiseError("Expected "+strings.Join(words, " or "), nil)
	}
}

// snowflakeOptionalLabel parses the label of a BREAK or CONTINUE; without one, the label is empty.
func snowflakeOptionalLabel(p *Parser) *Expr {
	if !p.curr.ok() {
		return New(KVar, "this", "")
	}
	return p.parseIdVar(true, nil)
}

// snowflakeEndLabel parses the label that may follow the END of a loop: END LOOP outer.
func snowflakeEndLabel(p *Parser, loop *Expr) *Expr {
	if p.curr.ok() && p.s.ID_VAR_TOKENS.Has(p.curr.Type) {
		loop.Set("end_label", p.parseIdVar(true, nil))
	}
	return loop
}

func snowflakeEndLabelSQL(g *Generator, e *Expr) string {
	if label := e.ArgE("end_label"); label != nil {
		return " " + g.sql(label)
	}
	return ""
}

// snowflakeParseFor parses FOR i IN [REVERSE] start TO end and FOR row IN cursor, with a DO or
// LOOP body that ends with END FOR or END LOOP.
func snowflakeParseFor(p *Parser) *Expr {
	variable := p.parseIdVar(true, nil)
	if !p.match(TK_IN) {
		p.raiseError("Expected IN", nil)
	}
	reverse := p.matchTextSeq("REVERSE")
	start := p.parseBitwise()
	var end *Expr
	if p.matchTextSeq("TO") {
		end = p.parseBitwise()
	}
	snowflakeExpectWord(p, "DO", "LOOP")
	body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
	snowflakeExpectWord(p, "FOR", "LOOP")
	return p.expression(New(KForIn, "this", variable, "expression", body, "start", start, "end", end, "reverse", reverse))
}

func snowflakeForSQL(g *Generator, e *Expr) string {
	sql := "FOR " + g.sqlKey(e, "this") + " IN "
	if e.ArgB("reverse") {
		sql += "REVERSE "
	}
	sql += g.sqlKey(e, "start")
	if e.ArgB("end") {
		sql += " TO " + g.sqlKey(e, "end")
	}
	return sql + " DO " + g.sqlKey(e, "expression") + "; END FOR"
}

// snowflakeParseDeclareBlock parses the declarations after DECLARE, one per statement, and the
// block they belong to.
func snowflakeParseDeclareBlock(p *Parser) *Expr {
	var items []*Expr
	for !p.match(TK_BEGIN) {
		if !p.curr.ok() {
			if p.chunkIndex >= len(p.chunks) {
				p.raiseError("Expected BEGIN after DECLARE", p.prev)
				return nil
			}
			p.advanceChunk()
			continue
		}
		items = append(items, snowflakeParseDeclaration(p, false))
		if p.curr.ok() && !p.matchNoAdvance(TK_BEGIN) {
			p.raiseError("Expected ; after a declaration", nil)
			return nil
		}
	}
	return snowflakeParseBlockBody(p, p.expression(New(KDeclare, "expressions", items)))
}

// snowflakeParseDeclaration parses a variable, cursor, result set or exception declaration of a
// DECLARE section or a LET: name [type] [DEFAULT | := value], name CURSOR FOR query,
// name EXCEPTION (number, 'message').
func snowflakeParseDeclaration(p *Parser, let bool) *Expr {
	name := p.parseIdVar(true, nil)
	if name == nil {
		p.raiseError("Expected a name", nil)
		return nil
	}
	if p.matchTextSeq("CURSOR", "FOR") {
		return p.expression(New(KDeclareItem, "this", []*Expr{name}, "kind", VarExpr("CURSOR"), "default", p.parseStatement()))
	}
	if p.matchTextSeqNoAdvance("RESULTSET") {
		p.advance(1)
		kind := VarExpr("RESULTSET")
		var value *Expr
		if p.match(TK_DEFAULT) || p.match(TK_COLON_EQ) {
			value = p.parseDisjunction()
		}
		return p.expression(New(KDeclareItem, "this", []*Expr{name}, "kind", kind, "default", value))
	}
	if !let && pyUpperEq(p.curr.Text, "EXCEPTION") {
		start := p.curr
		for p.curr.ok() {
			p.advance(1)
		}
		return p.expression(New(KDeclareItem, "this", []*Expr{name}, "kind", VarExpr(p.findSQL(start, p.prev))))
	}
	var kind *Expr
	if p.curr.ok() && p.curr.Type != TK_DEFAULT && p.curr.Type != TK_COLON_EQ {
		kind = p.parseTypes(false, false, true, false)
	}
	var value *Expr
	if p.match(TK_DEFAULT) || p.match(TK_COLON_EQ) {
		value = p.parseDisjunction()
	} else if let {
		p.raiseError("Expected := or DEFAULT in LET", nil)
	}
	return p.expression(New(KDeclareItem, "this", []*Expr{name}, "kind", kind, "default", value))
}

// snowflakeDeclareItemSQL writes a declaration or a LET. A cursor is declared FOR its query.
func snowflakeDeclareItemSQL(g *Generator, e *Expr) string {
	sql := g.expressions(e, exprsOpts{key: "this", flat: true})
	if e.ArgB("let") {
		sql = "LET " + sql
	}
	kind := e.ArgE("kind")
	if kind.IsA(KVar) && kind.Name() == "CURSOR" {
		return sql + " CURSOR FOR " + g.sqlKey(e, "default")
	}
	if kind != nil {
		sql += " " + g.sql(kind)
	}
	if e.ArgB("default") {
		if e.ArgB("let") {
			sql += " := " + g.sqlKey(e, "default")
		} else {
			sql += " DEFAULT " + g.sqlKey(e, "default")
		}
	}
	return sql
}

// snowflakeParseBlockBody parses the statements of a block after its BEGIN, its EXCEPTION
// handlers and the closing END.
func snowflakeParseBlockBody(p *Parser, declare *Expr) *Expr {
	statements := parseRoutineStatements(p, "EXCEPTION", "END")
	var handlers []*Expr
	if pyUpperEq(p.prev.Text, "EXCEPTION") {
		snowflakeExpectWord(p, "WHEN")
		for pyUpperEq(p.prev.Text, "WHEN") {
			condition := p.parseDisjunction()
			// EXIT (the default) or CONTINUE says where the block resumes after the handler.
			var resume any
			if p.matchTexts("EXIT", "CONTINUE") {
				resume = pyUpper(p.prev.Text)
			}
			snowflakeExpectWord(p, "THEN")
			body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "WHEN", "END")))
			handlers = append(handlers, p.expression(New(KIf, "this", condition, "true", body, "resume", resume)))
		}
	}
	statements = append(statements, New(KEndStatement))
	return p.expression(New(KBlock, "expressions", statements, "begin", true, "declare", declare, "exception", handlers))
}

// snowflakeBlockSQL writes a block with its DECLARE section and EXCEPTION handlers.
func snowflakeBlockSQL(g *Generator, e *Expr) string {
	if e.ArgB("quoted") {
		stmt := e.Expressions()[0]
		sql := g.sql(stmt)
		if stmt.IsA(KBlock) {
			sql += ";"
		}
		if e.ArgB("dollar") && !strings.Contains(sql, "$$") {
			return "$$ " + sql + " $$"
		}
		return g.sql(LiteralString(sql))
	}
	declare := e.ArgE("declare")
	handlers := e.ArgL("exception")
	if declare == nil && len(handlers) == 0 {
		return g.blockSQL(e)
	}
	var b strings.Builder
	if declare != nil {
		b.WriteString("DECLARE ")
		for _, item := range declare.Expressions() {
			b.WriteString(g.sql(item) + "; ")
		}
	}
	b.WriteString("BEGIN ")
	for _, statement := range e.Expressions() {
		if !statement.IsA(KEndStatement) {
			b.WriteString(g.sql(statement) + "; ")
		}
	}
	if len(handlers) > 0 {
		b.WriteString("EXCEPTION ")
		for _, handler := range handlers {
			resume := ""
			if r := handler.Text("resume"); r != "" {
				resume = " " + r
			}
			b.WriteString("WHEN " + g.sqlKey(handler, "this") + resume + " THEN " + g.sqlKey(handler, "true") + "; ")
		}
	}
	b.WriteString("END")
	return b.String()
}
