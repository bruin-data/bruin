package sqlparser

import (
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// proceduralReader reads PL/SQL, PL/pgSQL and the procedures of MySQL and Databricks, which the SQL parser does not know, into the trees that it makes of
// the scripts of other dialects. It finds where each statement ends and leaves the SQL in it to the parser. A
// statement that the parser rejects becomes a command, whose effects count as unknown.
type proceduralReader struct {
	d       *sqlengine.Dialect
	sql     []rune
	tokens  []*sqlengine.Token
	at      int
	cursors map[string]cursor

	// These are for MySQL and Databricks, whose blocks start with their declarations.
	standard  bool            // the language is SQL/PSM
	variables map[string]bool // the declared variables and parameters
	blocks    map[string]bool // the labels of the blocks around the current statement
	notFound  *sqlengine.Expr // what runs when a FETCH or a SELECT INTO finds no row, before the script goes on
}

type cursor struct {
	parameters []string
	query      *sqlengine.Expr
}

type proceduralError struct{ error }

// readProcedural reads a script, or the body of a routine.
func readProcedural(sql string, d *sqlengine.Dialect) (trees []*sqlengine.Expr, err error) {
	tokens, err := d.TokenizeScript(sql)
	if err != nil {
		return nil, errors.Wrap(err, "parse error")
	}
	r := &proceduralReader{
		d: d, sql: []rune(sql), tokens: tokens, cursors: map[string]cursor{},
		standard: slices.Contains(standardDialects, d.Name), variables: map[string]bool{}, blocks: map[string]bool{},
	}
	defer func() {
		if p := recover(); p != nil {
			trees, err = nil, errors.Errorf("parse error: the script ends too early, or could not be read: %v", p)
			if failure, ok := p.(proceduralError); ok {
				err = failure.error
			}
		}
	}()
	for r.at < len(r.tokens) {
		trees = append(trees, r.statement()...)
	}
	return trees, nil
}

func (r *proceduralReader) fail(expected string) {
	line := "the end"
	if r.at < len(r.tokens) {
		line = fmt.Sprintf("line %d", r.tokens[r.at].Line)
	}
	panic(proceduralError{errors.Errorf("parse error: expected %s at %s", expected, line)})
}

// word returns token i in upper case, or nothing if it is quoted or there is none.
func (r *proceduralReader) word(i int) string {
	if i >= len(r.tokens) || slices.Contains([]sqlengine.TokenType{
		sqlengine.TK_STRING, sqlengine.TK_RAW_STRING, sqlengine.TK_HEREDOC_STRING, sqlengine.TK_NATIONAL_STRING, sqlengine.TK_IDENTIFIER,
	}, r.tokens[i].Type) {
		return ""
	}
	return strings.ToUpper(r.tokens[i].Text)
}

// match moves past the given words, if they are next.
func (r *proceduralReader) match(words ...string) bool {
	for i, w := range words {
		if r.word(r.at+i) != w {
			return false
		}
	}
	r.at += len(words)
	return true
}

func (r *proceduralReader) expect(words ...string) {
	if !r.match(words...) {
		r.fail(strings.Join(words, " "))
	}
}

func (r *proceduralReader) next(words ...string) bool {
	return r.at < len(r.tokens) && slices.Contains(words, r.word(r.at))
}

// text returns the SQL of the tokens from a up to b.
func (r *proceduralReader) text(a, b int) string {
	if a >= b {
		return ""
	}
	return string(r.sql[r.tokens[a].Start : r.tokens[b-1].End+1])
}

// find returns the first of the words between a and b that is outside parentheses and CASE expressions, or b.
func (r *proceduralReader) find(a, b int, words ...string) int {
	parens, cases := 0, 0
	for i := a; i < b; i++ {
		w := r.word(i)
		if parens == 0 && cases == 0 && w != "" && slices.Contains(words, w) {
			return i
		}
		switch w {
		case "(", "[":
			parens++
		case ")", "]":
			parens = max(0, parens-1)
		case "CASE":
			cases++
		case "END":
			cases = max(0, cases-1)
		}
	}
	return b
}

// upTo moves to the first of the words and returns the SQL before it.
func (r *proceduralReader) upTo(words ...string) string {
	start := r.at
	r.at = r.find(start, len(r.tokens), words...)
	if r.at == len(r.tokens) && !slices.Contains(words, ";") {
		r.fail(strings.Join(words, " or "))
	}
	return r.text(start, r.at)
}

func (r *proceduralReader) name() *sqlengine.Expr {
	if r.at >= len(r.tokens) {
		r.fail("a name")
	}
	t := r.tokens[r.at]
	r.at++
	quoted := t.Type == sqlengine.TK_IDENTIFIER
	return sqlengine.ToIdentifier(t.Text, &quoted)
}

func (r *proceduralReader) end() {
	if r.at < len(r.tokens) {
		r.expect(";")
	}
}

func block(statements []*sqlengine.Expr) *sqlengine.Expr {
	return sqlengine.New(sqlengine.KBlock, "expressions", statements)
}

func commandOf(word, rest string) *sqlengine.Expr {
	return sqlengine.New(sqlengine.KCommand, "this", word, "expression", " "+strings.TrimSpace(rest))
}

// statements reads up to one of the words, which it leaves.
func (r *proceduralReader) statements(ends ...string) (out []*sqlengine.Expr) {
	for !r.next(ends...) {
		if r.at >= len(r.tokens) {
			r.fail(strings.Join(ends, " or "))
		}
		out = append(out, r.statement()...)
	}
	return out
}

func (r *proceduralReader) statement() []*sqlengine.Expr {
	if r.standard {
		if out, ok := r.standardStatement(); ok {
			return out
		}
	}
	switch {
	case r.match(";"), r.match("/"):
		return nil
	case r.match("<<"), r.match("<", "<"): // a label
		r.name()
		if !r.match(">>") {
			r.expect(">", ">")
		}
		return nil
	case !r.standard && r.next("DECLARE", "BEGIN"):
		return []*sqlengine.Expr{r.block()}
	case r.match("IF"):
		out := r.condition()
		r.expect("END")
		r.expect("IF")
		r.end()
		return []*sqlengine.Expr{out}
	case r.match("CASE"):
		return []*sqlengine.Expr{r.caseStatement()}
	case r.next("LOOP", "WHILE", "FOR", "FOREACH", "FORALL"):
		return r.loop()
	case r.next("CREATE"):
		if routine := r.create(); routine != nil {
			return []*sqlengine.Expr{routine}
		}
	}
	start := r.at
	r.upTo(";")
	stop := r.at
	r.end()
	return r.simple(start, stop)
}

func (r *proceduralReader) block() *sqlengine.Expr {
	var items []*sqlengine.Expr
	if r.match("DECLARE") {
		items = r.declarations("BEGIN")
	}
	return r.blockAfter(items)
}

// blockAfter reads BEGIN ... EXCEPTION ... END and what may follow it, for a block with the given declarations.
func (r *proceduralReader) blockAfter(items []*sqlengine.Expr) *sqlengine.Expr {
	r.expect("BEGIN")
	out := block(r.statements("EXCEPTION", "END"))
	if len(items) > 0 {
		out.Set("declare", sqlengine.New(sqlengine.KDeclare, "expressions", items))
	}
	if r.match("EXCEPTION") {
		var handlers []*sqlengine.Expr
		for r.match("WHEN") {
			when := sqlengine.VarExpr(strings.ToUpper(r.upTo("THEN")))
			r.expect("THEN")
			handlers = append(handlers, sqlengine.New(sqlengine.KIf, "this", when, "true", block(r.statements("WHEN", "END"))))
		}
		out.Set("exception", handlers)
	}
	r.expect("END")
	r.upTo(";", "/") // its name
	if !r.next("/") {
		r.end()
	}
	return out
}

// declarations reads up to one of the words, which it leaves.
func (r *proceduralReader) declarations(ends ...string) (items []*sqlengine.Expr) {
	for !r.next(ends...) {
		if r.at >= len(r.tokens) {
			r.fail(strings.Join(ends, " or "))
		}
		if r.match("DECLARE") { // Postgres allows it to be repeated
			continue
		}
		var item *sqlengine.Expr
		if r.next("PROCEDURE", "FUNCTION") {
			item = r.routine()
		} else {
			start := r.at
			r.upTo(";")
			stop := r.at
			r.end()
			item = r.declaration(start, stop)
		}
		if item != nil {
			items = append(items, item)
		}
	}
	return items
}

func (r *proceduralReader) declaration(start, stop int) *sqlengine.Expr {
	after := r.at
	defer func() { r.at = after }()
	r.at = start
	item := func(name *sqlengine.Expr, kind string, value *sqlengine.Expr) *sqlengine.Expr {
		return sqlengine.New(sqlengine.KDeclareItem, "this", []*sqlengine.Expr{name}, "kind", sqlengine.VarExpr(kind), "default", value)
	}
	switch {
	case r.match("PRAGMA"):
		return nil
	case r.match("TYPE"), r.match("SUBTYPE"):
		return item(r.name(), r.text(start, stop), nil)
	}
	leading := r.match("CURSOR")
	name := r.name()
	if leading || r.next("CURSOR", "SCROLL", "NO") {
		c := cursor{}
		from := r.find(r.at, stop, "IS", "FOR")
		if open := r.find(r.at, from, "("); open < from {
			r.at = open + 1
			for r.at < from && !r.match(")") {
				c.parameters = append(c.parameters, r.name().Name())
				r.at = min(r.find(r.at, from, ",", ")"), from)
				r.match(",")
			}
		}
		if from < stop {
			c.query = r.query(from+1, stop)
			r.cursors[strings.ToLower(name.Name())] = c
			return item(name, "CURSOR", nil) // it reads its tables when it is opened
		}
		r.at = start + 1
	}
	at := r.find(r.at, stop, ":=", "DEFAULT", "=")
	if alias := r.find(r.at, stop, "ALIAS"); alias == r.at && r.word(alias+1) == "FOR" {
		return item(name, "ALIAS", r.expression(alias+2, stop))
	}
	return item(name, strings.ToUpper(strings.Join(strings.Fields(r.text(r.at, at)), " ")), r.expression(at+1, stop))
}

// condition reads the rest of an IF up to its END.
func (r *proceduralReader) condition() *sqlengine.Expr {
	start := r.at
	r.upTo("THEN")
	out := sqlengine.New(sqlengine.KIfBlock, "this", r.expression(start, r.at))
	r.expect("THEN")
	out.Set("true", block(r.statements("ELSIF", "ELSEIF", "ELSE", "END")))
	switch {
	case r.match("ELSIF"), r.match("ELSEIF"):
		out.Set("false", r.condition())
	case r.match("ELSE"):
		out.Set("false", block(r.statements("END")))
	}
	return out
}

// caseStatement reads a CASE statement as the IF it stands for. It raises an error if no branch fits.
func (r *proceduralReader) caseStatement() *sqlengine.Expr {
	start := r.at
	r.upTo("WHEN")
	operand := r.expression(start, r.at)
	var out, last *sqlengine.Expr
	for r.match("WHEN") {
		start := r.at
		r.upTo("THEN")
		var when *sqlengine.Expr
		if operand == nil {
			when = r.expression(start, r.at)
		} else {
			when = sqlengine.New(sqlengine.KIn, "this", operand.Copy(), "expressions", r.expressions(start, r.at))
		}
		r.expect("THEN")
		branch := sqlengine.New(sqlengine.KIfBlock, "this", when, "true", block(r.statements("WHEN", "ELSE", "END")))
		if last == nil {
			out = branch
		} else {
			last.Set("false", branch)
		}
		last = branch
	}
	if last == nil {
		r.fail("WHEN")
	}
	if r.match("ELSE") {
		last.Set("false", block(r.statements("END")))
	} else {
		last.Set("false", block([]*sqlengine.Expr{commandOf("RAISE", "CASE_NOT_FOUND")}))
	}
	r.expect("END")
	r.expect("CASE")
	r.end()
	return out
}

func (r *proceduralReader) loop() []*sqlengine.Expr {
	body := func() *sqlengine.Expr {
		r.expect("LOOP")
		out := block(r.statements("END"))
		r.expect("END")
		r.expect("LOOP")
		r.upTo(";") // its label
		r.end()
		return out
	}
	switch {
	case r.next("LOOP"):
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KLoopBlock, "body", body())}
	case r.match("WHILE"):
		start := r.at
		r.upTo("LOOP")
		condition := r.expression(start, r.at)
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KWhileBlock, "this", condition, "body", body())}
	}
	forAll := r.word(r.at) == "FORALL"
	r.at++
	variable := r.name()
	for r.match(",") {
		variable = sqlengine.ToIdentifier(variable.Name()+", "+r.name().Name(), nil)
	}
	r.upTo("IN")
	r.expect("IN")
	reverse := r.match("REVERSE")
	r.match("ARRAY")
	start := r.at
	ends := []string{"LOOP"}
	if forAll {
		ends = []string{"INSERT", "UPDATE", "DELETE", "MERGE", "EXECUTE", "SAVE"}
	}
	r.upTo(ends...)
	stop := r.at
	out := sqlengine.New(sqlengine.KForIn, "this", variable, "reverse", reverse)
	before := r.iterated(out, start, stop)
	if forAll {
		r.match("SAVE", "EXCEPTIONS")
		out.Set("expression", block(r.statement()))
	} else {
		out.Set("expression", body())
	}
	return append(before, out)
}

// iterated fills in what a FOR loop goes through: numbers, a query, a cursor or an array. It returns the
// statements that give the parameters of the cursor their values.
func (r *proceduralReader) iterated(loop *sqlengine.Expr, start, stop int) []*sqlengine.Expr {
	text := r.text(start, stop)
	if from, to, isRange := strings.Cut(text, ".."); isRange && !strings.Contains(text, "'") {
		loop.Set("start", r.parseExpression(from))
		loop.Set("end", r.parseExpression(strings.TrimSpace(to)))
		return nil
	}
	switch r.word(start) {
	case "EXECUTE":
		loop.Set("start", r.dynamic(start+1, stop)[0])
	case "SELECT", "WITH", "(":
		loop.Set("start", r.query(start, stop))
	default:
		if c, assigned, ok := r.opened(start, stop); ok {
			loop.Set("start", c)
			return assigned
		}
		loop.Set("start", r.expression(start, stop))
	}
	return nil
}

// opened returns the query of the cursor that is named between start and stop, and what sets its parameters.
func (r *proceduralReader) opened(start, stop int) (query *sqlengine.Expr, assigned []*sqlengine.Expr, ok bool) {
	c, ok := r.cursors[strings.ToLower(r.tokens[start].Text)]
	if !ok || (stop > start+1 && r.word(start+1) != "(") {
		return nil, nil, false
	}
	if stop > start+1 {
		for i, value := range r.expressions(start+2, stop-1) {
			if i < len(c.parameters) {
				assigned = append(assigned, assignment(sqlengine.ToIdentifier(c.parameters[i], nil), value))
			}
		}
	}
	return c.query.Copy(), assigned, true
}

func assignment(target, value *sqlengine.Expr) *sqlengine.Expr {
	return sqlengine.New(sqlengine.KPropertyEQ, "this", target, "expression", value)
}

// fetched returns the assignments that a FETCH stands for: each variable gets a part of the next row, and the
// cursor moves.
func fetched(name, direction string, targets []*sqlengine.Expr) (out []*sqlengine.Expr) {
	state := func() *sqlengine.Expr {
		return sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(name, nil))
	}
	for i, target := range targets {
		out = append(out, assignment(target, newCall("bruin_fetched", state(), sqlengine.LiteralInt(i), sqlengine.LiteralString(direction))))
	}
	return append(out, assignment(sqlengine.ToIdentifier(name, nil), newCall("bruin_next", state(), sqlengine.LiteralString(direction))))
}

func (r *proceduralReader) parse(text string) []*sqlengine.Expr {
	trees, err := r.d.Parse(text, nil)
	if err != nil {
		word, rest, _ := strings.Cut(strings.TrimSpace(text), " ")
		return []*sqlengine.Expr{commandOf(strings.ToUpper(word), rest)}
	}
	return slices.DeleteFunc(trees, func(e *sqlengine.Expr) bool { return e == nil || e.IsA(sqlengine.KSemicolon) })
}

func (r *proceduralReader) query(start, stop int) *sqlengine.Expr {
	trees := r.parse(r.text(start, stop))
	if len(trees) != 1 || !trees[0].UnnestSubqueryOrParen().IsA(sqlengine.KQuery) {
		r.fail("a query")
	}
	return trees[0].UnnestSubqueryOrParen()
}

func (r *proceduralReader) expression(start, stop int) *sqlengine.Expr {
	if start >= stop {
		return nil
	}
	return r.parseExpression(r.text(start, stop))
}

func (r *proceduralReader) parseExpression(text string) *sqlengine.Expr {
	parsed, err := r.d.ParseOne("SELECT "+text, nil)
	if err != nil || !parsed.IsA(sqlengine.KSelect) || len(parsed.Selects()) == 0 {
		panic(proceduralError{errors.Errorf("parse error: %q is not an expression", text)})
	}
	if len(parsed.Selects()) > 1 || !onlyArgs(parsed, "expressions") { // PL/pgSQL allows the rest of a query too
		return sqlengine.New(sqlengine.KSubquery, "this", parsed)
	}
	return parsed.Selects()[0].Copy()
}

func (r *proceduralReader) expressions(start, stop int) (out []*sqlengine.Expr) {
	for start < stop {
		comma := r.find(start, stop, ",")
		out = append(out, r.expression(start, comma))
		start = comma + 1
	}
	return out
}

// targets reads the variables after an INTO and returns where they end. Only the variable counts, not which of
// its fields.
func (r *proceduralReader) targets(at, stop int) (out []*sqlengine.Expr, end int) {
	if r.word(at) == "STRICT" {
		at++
	}
	for at < stop {
		quoted := r.tokens[at].Type == sqlengine.TK_IDENTIFIER
		name := ""
		if w := r.word(at); w == ":" || w == "@" && at+1 < stop {
			name = strings.TrimPrefix(w, ":")
			at++
		}
		out = append(out, sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(name+r.tokens[at].Text, &quoted)))
		at++
		for at < stop {
			if r.word(at) == "." {
				at += 2
			} else if w := r.word(at); w == "(" || w == "[" {
				at = r.find(at+1, stop, ")", "]") + 1
			} else {
				break
			}
		}
		if at >= stop || r.word(at) != "," {
			break
		}
		at++
	}
	return out, min(at, stop)
}

func intoVariables(targets []*sqlengine.Expr) *sqlengine.Expr {
	return sqlengine.New(sqlengine.KInto, "expressions", targets, "variables", true)
}

// quietFunctions are functions without an effect on any table. Of others the SQL does not say what they do.
var quietFunctions = []string{
	"pg_notify", "pg_sleep", "pg_advisory_lock", "pg_advisory_xact_lock", "pg_advisory_unlock", "pg_advisory_unlock_all",
	"pg_try_advisory_lock", "pg_try_advisory_xact_lock", "setval", "lastval", "currval", "nextval",
}

func callsUnknownFunction(e *sqlengine.Expr) bool {
	return slices.ContainsFunc(e.FindAllList(sqlengine.KAnonymous), func(call *sqlengine.Expr) bool {
		return !slices.Contains(quietFunctions, strings.ToLower(call.Name()))
	})
}

// diagnosticsPrefix starts the names that stand for what GET DIAGNOSTICS reads.
const diagnosticsPrefix = "diagnostics "

// simple reads the statement between start and stop, which holds no other statement.
func (r *proceduralReader) simple(start, stop int) []*sqlengine.Expr {
	if start >= stop {
		return nil
	}
	one := func(e *sqlengine.Expr) []*sqlengine.Expr { return []*sqlengine.Expr{e} }
	rest := r.text(start+1, stop)
	first, second := r.word(start), r.word(start+1)
	if start+1 >= stop {
		second = ""
	}
	// An assignment can start with any word.
	if at := r.find(start, stop, ":=", "="); !r.standard && at < stop && at > start && (r.word(at) == ":=" || r.d.Name != dialectOracle) {
		if targets, end := r.targets(start, at); end == at && len(targets) == 1 {
			target := targets[0]
			value := r.expression(at+1, stop)
			simple := at == start+1 || (at == start+2 && r.word(start) == ":")
			if !simple { // the rest of the variable stays
				value = newCall("bruin_replaced", target.Copy(), sqlengine.LiteralString(strings.ToLower(r.text(start, at))), value)
			}
			return one(assignment(target.This().Copy(), value))
		}
	}
	switch first {
	case "NULL":
		if second == "" {
			return nil
		}
	case "RETURN":
		switch second {
		case "NEXT":
			return nil
		case "QUERY":
			if r.word(start+2) == "EXECUTE" {
				return r.dynamic(start+3, stop)
			}
			return r.simple(start+2, stop)
		}
		return one(sqlengine.New(sqlengine.KReturn, "this", r.expression(start+1, stop)))
	case "RAISE":
		if slices.Contains([]string{"NOTICE", "WARNING", "INFO", "LOG", "DEBUG"}, second) {
			return nil
		}
		return one(commandOf("RAISE", rest))
	case "ASSERT", "SIGNAL", "RESIGNAL":
		return one(commandOf("RAISE", rest))
	case "EXIT", "CONTINUE":
		kind := sqlengine.KLeave
		if first == "CONTINUE" {
			kind = sqlengine.KIterate
		}
		when := r.find(start, stop, "WHEN")
		out := sqlengine.New(kind, "this", sqlengine.VarExpr(strings.ToUpper(r.text(start+1, when))))
		if when < stop {
			out = sqlengine.New(sqlengine.KIfBlock, "this", r.expression(when+1, stop), "true", block(one(out)))
		}
		return one(out)
	case "PERFORM":
		if slices.Contains([]string{"INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "DROP", "ALTER", "SELECT", "COPY"}, second) {
			return r.simple(start+1, stop) // Vertica
		}
		parsed := r.parse("SELECT " + rest)
		if !parsed[0].IsA(sqlengine.KSelect) || callsUnknownFunction(parsed[0]) {
			return one(commandOf("PERFORM", rest))
		}
		parsed[0].Set("into", intoVariables(one(sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier("bruin performed", nil)))))
		return parsed
	case "GET":
		at := start + 1
		for at < stop && r.word(at) != "DIAGNOSTICS" {
			at++
		}
		var out []*sqlengine.Expr
		if at++; r.word(at) == "CONDITION" {
			at += 2
		}
		for at < stop {
			comma := r.find(at, stop, ",")
			targets, end := r.targets(at, comma)
			if len(targets) != 1 || end+1 >= comma {
				return one(commandOf("GET", rest))
			}
			what := sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(diagnosticsPrefix+strings.ToLower(r.text(end+1, comma)), nil))
			out = append(out, assignment(targets[0].This().Copy(), what))
			at = comma + 1
		}
		return out
	case "EXECUTE":
		at := start + 1
		if second == "IMMEDIATE" {
			at++
		}
		return r.dynamic(at, stop)
	case "OPEN":
		name := r.tokens[start+1].Text
		if at := r.find(start, stop, "FOR"); at < stop {
			if w := r.word(at + 1); w != "SELECT" && w != "WITH" && w != "(" {
				return one(commandOf("OPEN", rest))
			}
			return one(assignment(sqlengine.ToIdentifier(name, nil), sqlengine.New(sqlengine.KSubquery, "this", r.query(at+1, stop))))
		}
		query, assigned, ok := r.opened(start+1, stop)
		if !ok {
			return one(commandOf("OPEN", rest))
		}
		return append(assigned, assignment(sqlengine.ToIdentifier(name, nil), sqlengine.New(sqlengine.KSubquery, "this", query)))
	case "FETCH":
		into := r.find(start, stop, "INTO")
		at := into - 1
		if r.word(at) == "COLLECT" {
			at -= 2
		}
		if into == stop || at <= start {
			return one(commandOf("FETCH", rest))
		}
		targets, _ := r.targets(into+1, stop)
		name := r.tokens[at].Text
		direction := strings.TrimSpace(strings.TrimSuffix(strings.ToUpper(r.text(start+1, at)), "FROM"))
		return append(fetched(name, strings.TrimSpace(strings.TrimSuffix(direction, "IN")), targets), r.whenMissing(newCall("bruin_missing", sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(name, nil))))...)
	case "CLOSE", "SAVEPOINT", "LOCK", "PIPE":
		return nil
	case "COMMIT":
		return one(sqlengine.New(sqlengine.KCommit))
	case "ROLLBACK":
		return one(sqlengine.New(sqlengine.KRollback))
	case "LEAVE", "ITERATE":
		switch {
		case r.blocks[strings.ToLower(second)]: // what follows the block may or may not run
			return one(sqlengine.New(sqlengine.KReturn))
		case first == "LEAVE":
			return one(sqlengine.New(sqlengine.KLeave, "this", sqlengine.VarExpr(second)))
		}
		return one(sqlengine.New(sqlengine.KIterate, "this", sqlengine.VarExpr(second)))
	case "GOTO", "SET":
		if set := r.assignments(start+1, stop); r.standard && first == "SET" && set != nil {
			return set
		}
		if first == "GOTO" || second == "TRANSACTION" {
			return one(commandOf(first, rest))
		}
	case "CALL":
		if call := r.call(start+1, stop); call != nil {
			return one(call)
		}
		return one(commandOf("CALL", rest))
	case "SELECT", "WITH":
		out := r.selectInto(start, stop)
		if out[0].ArgE("into") != nil {
			query := out[0].Copy()
			query.Set("into", nil)
			out = append(out, r.whenMissing(sqlengine.New(sqlengine.KNot, "this", sqlengine.New(sqlengine.KExists, "this", query)))...)
		}
		return out
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		return r.returningInto(start, stop)
	}
	if r.d.Name == dialectOracle {
		if call := r.call(start, stop); call != nil {
			return one(call)
		}
	}
	return r.parse(r.text(start, stop))
}

// selectInto reads a query that may store its row in variables.
func (r *proceduralReader) selectInto(start, stop int) []*sqlengine.Expr {
	into := r.find(start, stop, "INTO")
	if into == stop {
		return r.parse(r.text(start, stop))
	}
	if r.find(start, into, "INSERT", "UPDATE", "DELETE", "MERGE") < into { // WITH ... INSERT INTO
		return r.returningInto(start, stop)
	}
	targets, end := r.targets(into+1, stop)
	if r.word(into-1) == "COLLECT" {
		into -= 2
	}
	parsed := r.parse(r.text(start, into) + " " + r.text(end, stop))
	if len(targets) == 0 || !parsed[0].IsA(sqlengine.KQuery) {
		return []*sqlengine.Expr{commandOf(r.word(start), r.text(start+1, stop))}
	}
	parsed[0].Set("into", intoVariables(targets))
	return parsed
}

// returningInto reads an INSERT, UPDATE, DELETE or MERGE that may store something in variables.
func (r *proceduralReader) returningInto(start, stop int) []*sqlengine.Expr {
	returning := r.find(start, stop, "RETURNING", "RETURN")
	into := r.find(returning, stop, "INTO")
	if into == stop {
		return r.parse(r.text(start, stop))
	}
	targets, _ := r.targets(into+1, stop)
	if r.word(into-1) == "COLLECT" {
		into -= 2
	}
	parsed := r.parse(r.text(start, returning))
	if !parsed[0].IsA(sqlengine.KCommand) {
		parsed[0].Set("returning", sqlengine.New(sqlengine.KReturning, "expressions", r.expressions(returning+1, into), "into", intoVariables(targets)))
	}
	return parsed
}

// call reads the call of a procedure, name(arguments), or returns nil.
func (r *proceduralReader) call(start, stop int) *sqlengine.Expr {
	at := start + 1
	for at+1 < stop && r.word(at) == "." {
		at += 2
	}
	name := r.text(start, at)
	var arguments []*sqlengine.Expr
	if at < stop {
		if r.word(at) != "(" || r.find(at+1, stop, ")") != stop-1 {
			return nil
		}
		for from := at + 1; from < stop-1; {
			comma := r.find(from, stop-1, ",")
			var name *sqlengine.Expr
			if r.word(from+1) == "=>" && from+2 < comma {
				name = sqlengine.VarExpr(r.tokens[from].Text)
				from += 2
			}
			argument := r.expression(from, comma)
			if name != nil {
				argument = sqlengine.New(sqlengine.KKwarg, "this", name, "expression", argument)
			}
			arguments = append(arguments, argument)
			from = comma + 1
		}
	}
	upper := strings.ToUpper(strings.TrimPrefix(strings.ToUpper(name), "SYS."))
	switch {
	case upper == "RAISE_APPLICATION_ERROR":
		return commandOf("RAISE", r.text(start, stop))
	case slices.ContainsFunc(quietPackages, func(prefix string) bool { return strings.HasPrefix(upper, prefix) }):
		return commandOf("PRINT", r.text(start, stop))
	}
	return sqlengine.New(sqlengine.KExecute, "this", sqlengine.LiteralString(name), "expressions", arguments, "procedure", true)
}

// quietPackages start the names of Oracle procedures without an effect on any table.
var quietPackages = []string{
	"DBMS_OUTPUT.", "DBMS_STATS.", "DBMS_APPLICATION_INFO.", "DBMS_LOCK.", "DBMS_SESSION.SLEEP", "DBMS_SESSION.SET_IDENTIFIER",
}

// dynamic reads the statement in the string between start and stop. Only a constant says what it does.
func (r *proceduralReader) dynamic(start, stop int) []*sqlengine.Expr {
	end := r.find(start, stop, "INTO", "USING", "RETURNING", "RETURN")
	unknown := []*sqlengine.Expr{sqlengine.New(sqlengine.KExecute, "this", sqlengine.LiteralString(r.text(start, stop)))}
	if r.standard && end < stop { // it has other placeholders
		return unknown
	}
	var code strings.Builder
	for i := start; i < end; i++ {
		switch t := r.tokens[i]; {
		case t.Type == sqlengine.TK_STRING || t.Type == sqlengine.TK_RAW_STRING || t.Type == sqlengine.TK_HEREDOC_STRING:
			code.WriteString(t.Text)
		case t.Text != "||":
			return unknown
		}
	}
	text := code.String()
	if using := r.find(end, stop, "USING"); using < stop {
		var ok bool
		if text, ok = r.bind(text, r.text(using+1, r.find(using, stop, "INTO", "RETURNING", "RETURN"))); !ok {
			return unknown
		}
	}
	trees, err := readProcedural(text, r.d)
	if err != nil || r.find(end, stop, "RETURNING", "RETURN") < stop {
		return unknown
	}
	if into := r.find(end, stop, "INTO"); into < stop {
		if len(trees) != 1 || !trees[0].IsA(sqlengine.KQuery) {
			return unknown
		}
		targets, _ := r.targets(into+1, stop)
		trees[0].Set("into", intoVariables(targets))
	}
	return trees
}

// bind puts the values after USING in the place of :1 or $1. It gives up when it is not sure which is which.
func (r *proceduralReader) bind(text, using string) (string, bool) {
	values, err := readList(using, r.d)
	if err != nil {
		return "", false
	}
	tokens, err := r.d.TokenizeScript(text)
	if err != nil {
		return "", false
	}
	code := []rune(text)
	var out strings.Builder
	last, used := 0, 0
	seen := map[string]bool{}
	for i := 0; i+1 < len(tokens); i++ {
		t, name := tokens[i], tokens[i+1]
		if (t.Text != ":" && t.Text != "$") || name.Start != t.End+1 {
			continue
		}
		at := used
		if t.Text == "$" {
			if _, err := fmt.Sscanf(name.Text, "%d", &at); err != nil {
				return "", false
			}
			at--
		} else if seen[name.Text] {
			return "", false
		}
		if at < 0 || at >= len(values) {
			return "", false
		}
		seen[name.Text] = true
		used++
		out.WriteString(string(code[last:t.Start]) + "(" + values[at] + ")")
		last = int(name.End) + 1
	}
	return out.String() + string(code[last:]), true
}

// readList splits a list of expressions at its commas.
func readList(text string, d *sqlengine.Dialect) (out []string, err error) {
	tokens, err := d.TokenizeScript(text)
	if err != nil {
		return nil, err
	}
	r := &proceduralReader{d: d, sql: []rune(text), tokens: tokens}
	for start := 0; start < len(tokens); {
		comma := r.find(start, len(tokens), ",")
		from := start
		if w := r.word(from); w == "IN" {
			from++
		} else if w == "OUT" {
			return nil, errors.New("an OUT argument")
		}
		out = append(out, r.text(from, comma))
		start = comma + 1
	}
	return out, nil
}

// create reads CREATE PROCEDURE, FUNCTION and PACKAGE, or returns nil if it creates something else.
func (r *proceduralReader) create() *sqlengine.Expr {
	start := r.at
	r.at++
	r.match("OR", "REPLACE")
	if r.standard {
		if r.match("DEFINER") {
			r.at = r.find(r.at, len(r.tokens), "PROCEDURE", "FUNCTION", ";")
		}
		if routine := r.standardRoutine(); routine != nil {
			return routine
		}
		r.at = start
		return nil
	}
	if !r.match("EDITIONABLE") {
		r.match("NONEDITIONABLE")
	}
	if r.d.Name == dialectOracle {
		if r.next("PROCEDURE", "FUNCTION") {
			if routine := r.routine(); routine != nil {
				return routine
			}
			r.fail("the body of a routine")
		}
		if r.match("PACKAGE") {
			r.match("BODY")
			name := sqlengine.ToIdentifier(r.upTo("IS", "AS"), nil)
			r.at++
			items := r.declarations("BEGIN", "END")
			out := block(nil)
			if r.next("BEGIN") {
				out = r.blockAfter(nil)
			} else {
				r.expect("END")
				r.upTo(";", "/")
				if !r.next("/") {
					r.end()
				}
			}
			return sqlengine.New(sqlengine.KCreate, "kind", "PACKAGE", "this", sqlengine.New(sqlengine.KTable, "this", name),
				"expression", out, "expressions", items)
		}
	}
	r.at = start
	return nil
}

// routine reads a PL/SQL procedure or function, or returns nil if it is only announced.
func (r *proceduralReader) routine() *sqlengine.Expr {
	kind := r.word(r.at)
	r.at++
	start := r.at
	r.upTo("IS", "AS", ";")
	stop := r.at
	if r.match(";") {
		return nil
	}
	r.at++
	open := r.find(start, stop, "(", "RETURN", "AUTHID", "DETERMINISTIC", "PIPELINED", "PARALLEL_ENABLE", "RESULT_CACHE")
	name := sqlengine.New(sqlengine.KTable, "this", sqlengine.ToIdentifier(r.text(start, open), nil))
	var parameters []*sqlengine.Expr
	rest := open
	if r.word(open) == "(" {
		rest = r.find(open+1, stop, ")") + 1
		for at := open + 1; at < rest-1; {
			comma := r.find(at, rest-1, ",")
			quoted := r.tokens[at].Type == sqlengine.TK_IDENTIFIER
			value := r.find(at, comma, ":=", "DEFAULT")
			parameters = append(parameters, sqlengine.New(sqlengine.KColumnDef, "this", sqlengine.ToIdentifier(r.tokens[at].Text, &quoted),
				"kind", sqlengine.VarExpr(strings.ToUpper(r.text(at+1, value))), "default", r.expression(value+1, comma)))
			at = comma + 1
		}
	}
	if r.next("LANGUAGE", "EXTERNAL") {
		r.fail("PL/SQL")
	}
	body := r.blockAfter(r.declarations("BEGIN"))
	return sqlengine.New(sqlengine.KCreate, "kind", kind, "this", sqlengine.New(sqlengine.KUserDefinedFunction, "this", name, "expressions", parameters, "wrapped", true),
		"properties", sqlengine.New(sqlengine.KProperties, "expressions", []*sqlengine.Expr{sqlengine.VarExpr(strings.ToUpper(r.text(rest, stop)))}), "expression", body)
}
