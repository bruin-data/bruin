package sqlengine

import "strings"

// BigQuery procedural language: BEGIN ... [EXCEPTION WHEN ERROR THEN ...] END blocks, IF /
// ELSEIF / ELSE, CASE, LOOP, WHILE, REPEAT, FOR ... IN, labels, BREAK / LEAVE, CONTINUE /
// ITERATE, RETURN and RAISE, at the top level of a script and in CREATE PROCEDURE bodies. Any other
// statement in a block is an ordinary SQL statement.
// https://cloud.google.com/bigquery/docs/reference/standard-sql/procedural-language

func customizeBigQueryScripting(d *Dialect) {
	// BEGIN starts a block or a transaction, and the loop and branch keywords start statements
	// that span several semicolons: none is a command whose rest is kept as text.
	d.T.KEYWORDS["BEGIN"] = TK_BEGIN
	for _, word := range []string{"ELSEIF", "EXCEPTION", "LOOP", "REPEAT", "WHILE"} {
		delete(d.T.KEYWORDS, word)
	}
	d.tok = newTokenizerConfig(d.T, d.S)

	P := d.P
	P.h.parseRoutineStatement = bigqueryParseScriptStatement
	// A CREATE PROCEDURE body; CREATE has already consumed its BEGIN.
	P.h.parseBlock = func(p *Parser) *Expr { return bigqueryParseBlockBody(p, false, nil) }
	P.STATEMENT_PARSERS[TK_BEGIN] = func(p *Parser) *Expr {
		p.retreat(p.index - 1)
		return bigqueryParseScriptStatement(p)
	}
	P.STATEMENT_PARSERS[TK_FOR] = func(p *Parser) *Expr {
		p.retreat(p.index - 1)
		return bigqueryParseScriptStatement(p)
	}
	P.h.parseWhileblock = func(p *Parser) *Expr { return parseRoutineWhile(p, nil) }
	// Statements that start with a word (IF, LOOP, a label, BREAK, ...) reach parseExpression.
	parseExpression := P.h.parseExpression
	P.h.parseExpression = func(p *Parser) *Expr {
		if p.index == 0 && bigqueryStartsScriptStatement(p) {
			return bigqueryParseScriptStatement(p)
		}
		return parseExpression(p)
	}

	G := d.G
	// CREATE PROCEDURE p(...) BEGIN ... END takes no AS before its body.
	G.PROCEDURE_BEGIN_WITHOUT_AS = true
	G.methods[KIfBlock] = routineIfblockSQL
	G.methods[KCaseStatement] = routineCasestatementSQL
	G.methods[KWhileBlock] = routineWhileblockSQL
	G.methods[KLoopBlock] = routineLoopblockSQL
	G.methods[KRepeatBlock] = routineRepeatblockSQL
	G.methods[KBlock] = bigqueryBlockSQL
	G.methods[KForIn] = func(g *Generator, e *Expr) string {
		return routineLabelSQL(g, e) + "FOR " + g.sqlKey(e, "this") + " DO " + g.sqlKey(e, "expression") + "; END FOR"
	}
	G.methods[KLeave] = func(g *Generator, e *Expr) string { return strings.TrimSpace("LEAVE " + g.sqlKey(e, "this")) }
	G.methods[KIterate] = func(g *Generator, e *Expr) string { return strings.TrimSpace("ITERATE " + g.sqlKey(e, "this")) }
	G.methods[KReturn] = func(g *Generator, e *Expr) string { return strings.TrimSpace("RETURN " + g.sqlKey(e, "this")) }
	G.methods[KAssert] = func(g *Generator, e *Expr) string {
		sql := "ASSERT " + g.sql(e.This())
		if description := e.ArgE("description"); description != nil {
			sql += " AS " + g.sql(description)
		}
		return sql
	}
}

// bigqueryStartsScriptStatement reports whether the statement at the current token is a
// procedural statement that starts with a word rather than a keyword token.
func bigqueryStartsScriptStatement(p *Parser) bool {
	if p.next.ok() && p.next.Type == TK_COLON {
		return true
	}
	switch upperText(p.curr) {
	case "ASSERT":
		return p.next.Type != TK_DOT && p.matchTextSeqNoAdvance("ASSERT")
	case "CASE":
		return bigqueryCaseIsStatement(p)
	case "IF":
		return bigqueryIfHasThen(p)
	case "LOOP", "REPEAT", "BREAK", "LEAVE", "CONTINUE", "ITERATE", "RETURN", "RAISE":
		return true
	}
	return false
}

// bigqueryCaseIsStatement reports whether the CASE at the current token is a CASE statement. The
// tokens run to the end of the current statement, and a CASE statement's first branch ends a
// statement before the CASE closes, so a CASE that stays open is a statement, while one that closes
// is an expression unless it closes with END CASE: CASE WHEN a THEN 1 END + 1 is an expression,
// CASE WHEN x THEN SET y = CASE WHEN z THEN 1 END; ... END CASE a statement.
func bigqueryCaseIsStatement(p *Parser) bool {
	depth := 0
	for i := p.index; i < p.tokensSize; i++ {
		switch p.tokens[i].Type {
		case TK_CASE:
			depth++
		case TK_END:
			depth--
			endCase := i+1 < p.tokensSize && p.tokens[i+1].Type == TK_CASE
			if endCase {
				i++
			}
			if depth == 0 {
				return endCase
			}
		}
	}
	return true
}

// bigqueryIfHasThen reports whether the IF at the current token is followed by a THEN outside
// parentheses and CASE expressions: IF x > 0 THEN is a statement, IF(x > 0, a, b) a function.
func bigqueryIfHasThen(p *Parser) bool {
	depth := 0
	for _, tok := range p.tokens[p.index+1 : p.tokensSize] {
		switch tok.Type {
		case TK_L_PAREN, TK_CASE:
			depth++
		case TK_R_PAREN, TK_END:
			depth--
		case TK_THEN:
			if depth == 0 {
				return true
			}
		}
	}
	return false
}

// bigqueryScriptCommands start statements kept as commands, such as EXECUTE IMMEDIATE and CALL.
var bigqueryScriptCommands = newTokenSet(TK_COMMAND, TK_EXECUTE)

// bigqueryParseScriptStatement parses one statement of a script or block: a procedural statement,
// or else an ordinary SQL statement.
func bigqueryParseScriptStatement(p *Parser) *Expr {
	var label *Expr
	if p.next.ok() && p.next.Type == TK_COLON && p.curr.Type != TK_STRING {
		label = p.parseIdVar(true, nil)
		p.match(TK_COLON)
	}

	var statement *Expr
	switch {
	case p.matchNoAdvance(TK_BEGIN):
		p.advance(1)
		// BEGIN [TRANSACTION] alone starts a transaction.
		if !p.curr.ok() || pyUpperEq(p.curr.Text, "TRANSACTION") {
			return p.parseTransaction()
		}
		statement = bigqueryParseBlockBody(p, true, label)
	case p.matchTextSeq("IF"):
		statement = parseRoutineIf(p)
	case p.match(TK_CASE):
		statement = parseRoutineCase(p)
	case p.matchTextSeq("LOOP"):
		statement = parseRoutineLoop(p, label)
	case p.matchTextSeq("WHILE"):
		statement = parseRoutineWhile(p, label)
	case p.matchTextSeq("REPEAT"):
		statement = parseRoutineRepeat(p, label)
	case p.match(TK_FOR):
		this := p.parseRange(nil, false)
		routineExpect(p, "DO")
		body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
		routineExpect(p, "FOR")
		statement = p.expression(New(KForIn, "this", this, "expression", body, "label", label))
	case p.matchTexts("BREAK", "LEAVE"):
		return p.expression(New(KLeave, "this", bigqueryParseOptionalLabel(p)))
	case p.matchTexts("CONTINUE", "ITERATE"):
		return p.expression(New(KIterate, "this", bigqueryParseOptionalLabel(p)))
	case p.matchTextSeq("RETURN"):
		return p.expression(New(KReturn, "this", New(KVar, "this", "")))
	case p.next.Type != TK_DOT && p.matchTextSeq("ASSERT"):
		condition := p.parseCondition()
		var description *Expr
		if p.match(TK_ALIAS) {
			if !p.matchAnyNoAdvance(TK_STRING, TK_RAW_STRING) {
				p.raiseError("Expected string literal after ASSERT ... AS", nil)
			}
			var text strings.Builder
			for p.matchAnyNoAdvance(TK_STRING, TK_RAW_STRING) {
				if description != nil && p.isConnected() {
					p.raiseError("Adjacent string literals need to be separated by whitespace or comments", nil)
				}
				description = p.parseString()
				text.WriteString(description.ThisS())
			}
			description = LiteralString(text.String())
		}
		return p.expression(New(KAssert, "this", condition, "description", description))
	case p.matchTextSeq("RAISE"):
		return p.parseAsCommand(p.prev)
	case p.matchSet(bigqueryScriptCommands):
		// The tokenizer gathers a command's text only at the start of the script or after a
		// semicolon, so after THEN, DO or BEGIN the command takes its tokens up to the end of
		// the statement: EXECUTE IMMEDIATE 'SELECT 1'.
		return p.parseAsCommand(p.prev)
	default:
		if label != nil {
			p.raiseError("Expected BEGIN, LOOP, WHILE, REPEAT or FOR after a label", nil)
		}
		return p.parseStatement()
	}

	// END LOOP lbl: the closing label repeats the opening one.
	if label != nil && p.curr.ok() && strings.EqualFold(p.curr.Text, label.Name()) {
		p.advance(1)
	}
	return statement
}

// bigqueryParseOptionalLabel parses the label of a BREAK or CONTINUE; without one, the label is
// empty.
func bigqueryParseOptionalLabel(p *Parser) *Expr {
	if !p.curr.ok() {
		return New(KVar, "this", "")
	}
	return p.parseIdVar(true, nil)
}

// bigqueryParseBlockBody parses the statements of a BEGIN block after its BEGIN, an optional
// EXCEPTION WHEN ERROR THEN handler, and the closing END. With begin the block writes its own
// BEGIN; a CREATE PROCEDURE body leaves it to the CREATE.
func bigqueryParseBlockBody(p *Parser, begin bool, label *Expr) *Expr {
	statements := parseRoutineStatements(p, "EXCEPTION", "END")
	var handler *Expr
	if pyUpperEq(p.prev.Text, "EXCEPTION") {
		if !p.matchTextSeq("WHEN", "ERROR", "THEN") {
			p.raiseError("Expected WHEN ERROR THEN after EXCEPTION", nil)
		}
		handler = p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
	}
	statements = append(statements, New(KEndStatement))
	return p.expression(New(KBlock, "expressions", statements, "begin", begin, "exception", handler, "label", label))
}

// bigqueryBlockSQL writes a BEGIN block with its label and EXCEPTION handler.
func bigqueryBlockSQL(g *Generator, e *Expr) string {
	handler := e.ArgE("exception")
	if handler == nil {
		return routineLabelSQL(g, e) + g.blockSQL(e)
	}
	var parts []string
	for _, statement := range e.Expressions() {
		if !statement.IsA(KEndStatement) {
			parts = append(parts, g.sql(statement)+"; ")
		}
	}
	sql := strings.Join(parts, "") + "EXCEPTION WHEN ERROR THEN " + g.sql(handler) + "; END"
	if e.ArgB("begin") {
		sql = "BEGIN " + sql
	}
	return routineLabelSQL(g, e) + sql
}
