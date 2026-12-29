package sqlparser

import (
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// standardDialects have the procedural language of the SQL standard, SQL/PSM.
var standardDialects = []string{"mysql", "doris", "starrocks", "databricks", "spark"}

// standardStatement reads the statements that SQL/PSM writes in its own way. It returns false for the others.
func (r *proceduralReader) standardStatement() (out []*sqlengine.Expr, ok bool) {
	label := ""
	if r.word(r.at+1) == ":" && slices.Contains([]string{"BEGIN", "LOOP", "WHILE", "REPEAT", "FOR"}, r.word(r.at+2)) {
		label = strings.ToLower(r.name().Name())
		r.at++
	}
	switch {
	case r.next("BEGIN") && (r.at+1 == len(r.tokens) || slices.Contains([]string{";", "WORK", "TRANSACTION"}, r.word(r.at+1))):
		r.upTo(";")
		r.end()
		return nil, true
	case r.match("BEGIN"):
		return []*sqlengine.Expr{r.standardBlock(label)}, true
	case r.match("LOOP"):
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KLoopBlock, "body", r.standardBody("LOOP"))}, true
	case r.match("WHILE"):
		condition := r.expressionUpTo("DO")
		r.expect("DO")
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KWhileBlock, "this", condition, "body", r.standardBody("WHILE"))}, true
	case r.match("REPEAT"):
		body := block(r.statements("UNTIL"))
		r.expect("UNTIL")
		condition := r.expressionUpTo("END")
		r.standardEnd("REPEAT")
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KRepeatBlock, "this", condition, "body", body)}, true
	case r.match("FOR"):
		variable := sqlengine.ToIdentifier("bruin_row", nil)
		if r.word(r.at+1) == "AS" {
			variable = r.name()
			r.expect("AS")
		}
		start := r.at
		r.upTo("DO")
		query := r.query(start, r.at)
		r.expect("DO")
		return []*sqlengine.Expr{sqlengine.New(sqlengine.KForIn, "this", variable, "start", query, "expression", r.standardBody("FOR"))}, true
	}
	return nil, false
}

func (r *proceduralReader) expressionUpTo(word string) *sqlengine.Expr {
	start := r.at
	r.upTo(word)
	return r.expression(start, r.at)
}

// standardBody reads the statements of a loop, and its END.
func (r *proceduralReader) standardBody(kind string) *sqlengine.Expr {
	out := block(r.statements("END"))
	r.standardEnd(kind)
	return out
}

func (r *proceduralReader) standardEnd(kind string) {
	r.expect("END")
	if kind != "" {
		r.expect(kind)
	}
	r.upTo(";") // its label
	r.end()
}

// standardBlock reads the rest of a block after BEGIN: the declarations, the statements and END.
func (r *proceduralReader) standardBlock(label string) *sqlengine.Expr {
	r.match("NOT")
	r.match("ATOMIC")
	if label != "" && !r.blocks[label] {
		r.blocks[label] = true
		defer delete(r.blocks, label)
	}
	outer := r.notFound
	defer func() { r.notFound = outer }()

	var items, exits, statements []*sqlengine.Expr
	for r.match("DECLARE") {
		if r.word(r.at+1) != "HANDLER" {
			start := r.at
			r.upTo(";")
			stop := r.at
			if item := r.standardDeclaration(start, stop); item != nil {
				items = append(items, item)
			}
			r.at = stop
			r.end()
			continue
		}
		resumes := r.match("CONTINUE")
		if !resumes {
			r.at++ // EXIT
		}
		r.expect("HANDLER", "FOR")
		conditions := r.handled()
		handler := block(r.statement())
		missing := func(condition string) bool {
			return slices.Contains([]string{"NOT FOUND", "SQLSTATE 02000", "1329"}, condition)
		}
		switch {
		case !resumes: // the block ends with what the handler does
			exits = append(exits, sqlengine.New(sqlengine.KIf, "this", sqlengine.VarExpr(strings.Join(conditions, ", ")), "true", handler))
			if slices.ContainsFunc(conditions, missing) {
				r.notFound = nil
			}
		case slices.ContainsFunc(conditions, func(c string) bool { return !missing(c) }):
			// Any statement may fail and be skipped, and the SQL does not tell which.
			statements = append(statements, commandOf("DECLARE", "CONTINUE HANDLER FOR "+strings.Join(conditions, ", ")))
		default:
			r.notFound = handler
		}
	}
	if r.notFound != nil && r.notFound == outer {
		used := namesIn(outer)
		for _, assigned := range outer.FindAllList(sqlengine.KPropertyEQ) {
			used[strings.ToLower(assigned.This().Name())] = true
		}
		for _, item := range items {
			for _, name := range childExprs(item.Arg("this")) {
				if used[strings.ToLower(name.Name())] {
					r.fail("a variable that the handler around the block does not use")
				}
			}
		}
	}
	out := block(append(statements, r.statements("END")...))
	if len(items) > 0 {
		out.Set("declare", sqlengine.New(sqlengine.KDeclare, "expressions", items))
	}
	if len(exits) > 0 {
		out.Set("exception", exits)
	}
	r.standardEnd("")
	return out
}

// handled reads the conditions that a handler is for.
func (r *proceduralReader) handled() (conditions []string) {
	for {
		var condition string
		switch {
		case r.match("NOT"):
			r.expect("FOUND")
			condition = "NOT FOUND"
		case r.match("SQLSTATE"):
			r.match("VALUE")
			condition = "SQLSTATE " + r.name().Name()
		default:
			condition = strings.ToUpper(r.name().Name())
		}
		conditions = append(conditions, condition)
		if !r.match(",") {
			return conditions
		}
	}
}

// whenMissing returns what the handler for NOT FOUND does if the condition holds.
func (r *proceduralReader) whenMissing(condition *sqlengine.Expr) []*sqlengine.Expr {
	if r.notFound == nil {
		return nil
	}
	return []*sqlengine.Expr{sqlengine.New(sqlengine.KIfBlock, "this", condition, "true", r.notFound.Copy())}
}

// standardDeclaration reads what follows DECLARE up to stop, or returns nil if it is no variable or cursor.
func (r *proceduralReader) standardDeclaration(start, stop int) *sqlengine.Expr {
	r.at = start
	r.match("OR", "REPLACE")
	if !r.match("VARIABLE") {
		r.match("VAR")
	}
	names := []*sqlengine.Expr{r.name()}
	for r.match(",") {
		names = append(names, r.name())
	}
	if r.next("CONDITION") {
		return nil
	}
	if at := r.find(r.at, stop, "CURSOR"); at <= r.at+1 && at < stop {
		query := r.query(r.find(at, stop, "FOR")+1, stop)
		r.cursors[strings.ToLower(names[0].Name())] = cursor{query: query}
		return sqlengine.New(sqlengine.KDeclareItem, "this", names, "kind", sqlengine.VarExpr("CURSOR")) // it reads its tables when it is opened
	}
	for _, name := range names {
		r.variables[strings.ToLower(name.Name())] = true
	}
	value := r.find(r.at, stop, "DEFAULT", "=")
	kind := strings.ToUpper(strings.Join(strings.Fields(r.text(r.at, value)), " "))
	return sqlengine.New(sqlengine.KDeclareItem, "this", names, "kind", sqlengine.VarExpr(kind), "default", r.expression(value+1, stop))
}

// assignments reads a SET of declared variables between start and stop, or returns nil if it sets something else.
func (r *proceduralReader) assignments(start, stop int) (out []*sqlengine.Expr) {
	for start < stop {
		comma := r.find(start, stop, ",")
		if w := r.word(start + 1); start+2 >= comma || !r.variables[strings.ToLower(r.tokens[start].Text)] || (w != "=" && w != ":=") {
			return nil
		}
		out = append(out, assignment(sqlengine.ToIdentifier(r.tokens[start].Text, nil), r.expression(start+2, comma)))
		start = comma + 1
	}
	return out
}

// standardRoutine reads a CREATE from PROCEDURE or FUNCTION on, or returns nil if the SQL parser can read it.
func (r *proceduralReader) standardRoutine() *sqlengine.Expr {
	if !r.next("PROCEDURE", "FUNCTION") {
		return nil
	}
	kind := r.word(r.at)
	r.at++
	r.match("IF", "NOT", "EXISTS")
	start := r.at
	name := r.upTo("(")
	if start == r.at {
		r.fail("the name of a routine")
	}
	closed := r.find(r.at+1, len(r.tokens), ")")
	var parameters []*sqlengine.Expr
	for at := r.at + 1; at < closed; {
		comma := r.find(at, closed, ",")
		mode := ""
		if w := r.word(at); at+1 < comma && slices.Contains([]string{"IN", "OUT", "INOUT"}, w) {
			mode = strings.Replace(w, "INOUT", "IN OUT", 1) + " "
			at++
		}
		value := r.find(at, comma, "DEFAULT")
		r.variables[strings.ToLower(r.tokens[at].Text)] = true
		parameters = append(parameters, sqlengine.New(sqlengine.KColumnDef, "this", sqlengine.ToIdentifier(r.tokens[at].Text, nil),
			"kind", sqlengine.VarExpr(mode+strings.ToUpper(r.text(at+1, value))), "default", r.expression(value+1, comma)))
		at = comma + 1
	}
	body := r.find(closed+1, len(r.tokens), "BEGIN", "AS", ";", "RETURN", "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "MERGE", "WITH", "CALL",
		"SET", "IF", "TRUNCATE", "CREATE", "DROP")
	properties := strings.ToUpper(r.text(closed+1, body))
	if r.word(body) == "AS" {
		body++
	}
	if r.word(body-1) == ":" { // its label
		body -= 2
	}
	r.at = body
	if body >= len(r.tokens) || r.next(";") || (kind == functionKind && !r.next("BEGIN") && r.word(body+1) != ":") {
		return nil
	}
	return sqlengine.New(sqlengine.KCreate, "kind", kind, "this", sqlengine.New(sqlengine.KUserDefinedFunction,
		"this", sqlengine.New(sqlengine.KTable, "this", sqlengine.ToIdentifier(name, nil)), "expressions", parameters, "wrapped", true),
		"properties", sqlengine.New(sqlengine.KProperties, "expressions", []*sqlengine.Expr{sqlengine.VarExpr(properties)}), "expression", block(r.statement()))
}
