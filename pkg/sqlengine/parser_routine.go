package sqlengine

import "strings"

// Procedural (SQL/PSM-style) routine statements: BEGIN ... END blocks, IF / ELSEIF / ELSE,
// CASE, WHILE, LOOP and REPEAT, with labels, LEAVE and ITERATE. Trino uses them in SQL routine
// bodies and BigQuery in scripts. A dialect adds its own statements by overriding the
// parseRoutineStatement hook.

// parseRoutineStatements parses routine statements, across semicolon-separated chunks, up
// to and including one of the terminators. Unlike a top-level block it stops at a terminator
// even when tokens follow it: the enclosing query does (... END SELECT f(1)).
func parseRoutineStatements(p *Parser, terminators ...string) []*Expr {
	statements := []*Expr{}

	for !p.matchTexts(terminators...) {
		if !p.curr.ok() {
			if p.chunkIndex >= len(p.chunks) {
				p.raiseError("Unexpected end of routine body", nil)
				break
			}

			p.advanceChunk()
		} else if !p.match(TK_SEMICOLON) {
			statement := p.parseRoutineStatement()
			if statement == nil {
				break
			}

			statements = append(statements, statement)
		}
	}

	return statements
}

func parseRoutineBlock(p *Parser) *Expr {
	p.match(TK_BEGIN)
	statements := parseRoutineStatements(p, "END")
	statements = append(statements, New(KEndStatement))

	return p.expression(New(KBlock, "expressions", statements, "begin", true))
}

// parseRoutineIf parses the rest of an IF routine statement, nesting each ELSEIF branch into
// the "false" slot of the previous branch.
func parseRoutineIf(p *Parser) *Expr {
	parseBranch := func() *Expr {
		condition := p.parseDisjunction()
		routineExpect(p, "THEN")
		trueBlock := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "ELSEIF", "ELSE", "END")))
		return p.expression(New(KIfBlock, "this", condition, "true", trueBlock))
	}

	this := parseBranch()
	tail := this
	for pyUpperEq(p.prev.Text, "ELSEIF") {
		chunk, index := p.chunkIndex, p.index
		node := parseBranch()
		tail.Set("false", node)
		tail = node
		if p.chunkIndex == chunk && p.index == index {
			break
		}
	}

	if pyUpperEq(p.prev.Text, "ELSE") {
		tail.Set("false", p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END"))))
	}

	routineExpect(p, "IF")
	return this
}

func parseRoutineCase(p *Parser) *Expr {
	this := p.parseDisjunction()

	parseBranch := func() *Expr {
		condition := p.parseDisjunction()
		routineExpect(p, "THEN")
		trueBlock := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "WHEN", "ELSE", "END")))
		return p.expression(New(KIf, "this", condition, "true", trueBlock))
	}

	ifs := []*Expr{}
	routineExpect(p, "WHEN")
	for pyUpperEq(p.prev.Text, "WHEN") {
		chunk, index := p.chunkIndex, p.index
		ifs = append(ifs, parseBranch())
		if p.chunkIndex == chunk && p.index == index {
			break
		}
	}

	var defaultBlock *Expr
	if pyUpperEq(p.prev.Text, "ELSE") {
		defaultBlock = p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
	}

	routineExpect(p, "CASE")
	return p.expression(New(KCaseStatement, "this", this, "ifs", ifs, "default", defaultBlock))
}

func parseRoutineWhile(p *Parser, label *Expr) *Expr {
	condition := p.parseDisjunction()
	routineExpect(p, "DO")
	body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
	routineExpect(p, "WHILE")
	return p.expression(New(KWhileBlock, "this", condition, "body", body, "label", label))
}

func parseRoutineLoop(p *Parser, label *Expr) *Expr {
	body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "END")))
	routineExpect(p, "LOOP")
	return p.expression(New(KLoopBlock, "body", body, "label", label))
}

func parseRoutineRepeat(p *Parser, label *Expr) *Expr {
	body := p.expression(New(KBlock, "expressions", parseRoutineStatements(p, "UNTIL")))
	until := p.parseDisjunction()
	routineExpect(p, "END", "REPEAT")
	return p.expression(New(KRepeatBlock, "body", body, "until", until, "label", label))
}

// routineExpect consumes the words of a required keyword, such as the IF of END IF, or reports
// that they are missing.
func routineExpect(p *Parser, words ...string) {
	if !p.matchTextSeq(words...) {
		p.raiseError("Expected "+strings.Join(words, " "), nil)
	}
}

func (p *Parser) baseParseRoutineStatement() *Expr {
	// A "label:" may name a WHILE, LOOP or REPEAT block for ITERATE and LEAVE. Any non-reserved
	// keyword (SET, IF, ITERATE, ...) can be a label, so the colon is looked for first.
	var label *Expr
	if p.next.Type == TK_COLON {
		label = p.parseIdVar(true, nil)
		p.match(TK_COLON)
	}

	if p.matchNoAdvance(TK_BEGIN) {
		return parseRoutineBlock(p)
	}

	if p.matchTextSeq("RETURN") {
		return p.expression(New(KReturn, "this", p.parseDisjunction()))
	}

	if p.matchTextSeq("IF") {
		return parseRoutineIf(p)
	}

	if p.matchTextSeq("CASE") {
		return parseRoutineCase(p)
	}

	if p.match(TK_DECLARE) {
		return p.parseDeclare()
	}

	if p.match(TK_SET) {
		return p.parseSet(false, false)
	}

	if p.matchTextSeq("ITERATE") {
		return p.expression(New(KIterate, "this", p.parseIdVar(true, nil)))
	}

	if p.matchTextSeq("LEAVE") {
		return p.expression(New(KLeave, "this", p.parseIdVar(true, nil)))
	}

	if p.matchTextSeq("WHILE") {
		return parseRoutineWhile(p, label)
	}

	if p.matchTextSeq("LOOP") {
		return parseRoutineLoop(p, label)
	}

	if p.matchTextSeq("REPEAT") {
		return parseRoutineRepeat(p, label)
	}

	p.raiseError("Expected routine statement", nil)
	return nil
}

// routineIfblockSQL renders an IF routine statement, flattening the ELSEIF branches nested in the
// "false" slots back into IF ... THEN ...; ELSEIF ... THEN ...; [ELSE ...;] END IF.
func routineIfblockSQL(g *Generator, e *Expr) string {
	var branches []string
	node := e
	for node != nil && node.IsA(KIfBlock) {
		keyword := "IF"
		if len(branches) > 0 {
			keyword = "ELSEIF"
		}
		branches = append(branches, keyword+" "+g.sqlKey(node, "this")+" THEN "+g.sqlKey(node, "true")+";")
		node = node.ArgE("false")
	}

	if node != nil {
		branches = append(branches, "ELSE "+g.sql(node)+";")
	}

	return strings.Join(branches, " ") + " END IF"
}

func routineCasestatementSQL(g *Generator, e *Expr) string {
	branches := []string{"CASE"}
	if this := g.sqlKey(e, "this"); this != "" {
		branches[0] = "CASE " + this
	}

	for _, node := range e.ArgL("ifs") {
		branches = append(branches, "WHEN "+g.sqlKey(node, "this")+" THEN "+g.sqlKey(node, "true")+";")
	}

	if defaultBlock := e.ArgE("default"); defaultBlock != nil {
		branches = append(branches, "ELSE "+g.sql(defaultBlock)+";")
	}

	branches = append(branches, "END CASE")
	return strings.Join(branches, " ")
}

func routineLabelSQL(g *Generator, e *Expr) string {
	if label := e.ArgE("label"); label != nil {
		return g.sql(label) + ": "
	}
	return ""
}

func routineWhileblockSQL(g *Generator, e *Expr) string {
	return routineLabelSQL(g, e) + "WHILE " + g.sqlKey(e, "this") + " DO " + g.sqlKey(e, "body") + "; END WHILE"
}

func routineLoopblockSQL(g *Generator, e *Expr) string {
	return routineLabelSQL(g, e) + "LOOP " + g.sqlKey(e, "body") + "; END LOOP"
}

func routineRepeatblockSQL(g *Generator, e *Expr) string {
	return routineLabelSQL(g, e) + "REPEAT " + g.sqlKey(e, "body") + "; UNTIL " + g.sqlKey(e, "until") + " END REPEAT"
}
