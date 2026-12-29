package sqlparser

import (
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/pkg/errors"
)

// ScriptComparison is what differs in the tables that two versions of a script write.
type ScriptComparison struct {
	// Tables holds every table that outlives the script, by the name the script writes it under.
	Tables map[string]*QueryComparison
	// Result compares the query that the script ends with. It is nil if neither version has one.
	Result *QueryComparison
}

// CompareScripts compares two versions of a script, or of the body of a stored procedure. It follows every
// table from statement to statement: each write makes a new version of the table, which is compared with the
// matching write of the other script. A table that it cannot follow is reported as unknown, never as unchanged.
func CompareScripts(oldSQL, newSQL, dialect string, tables KnownTables, upstreams map[string]*QueryComparison) *ScriptComparison {
	d, err := getDialect(dialect)
	if err != nil {
		return &ScriptComparison{Result: unknownBecause("%s", err)}
	}
	versions := [2]*script{}
	var trees [2][]*sqlengine.Expr
	for i, sql := range []string{oldSQL, newSQL} {
		if trees[i], err = parseScript(sql, d); err != nil {
			return &ScriptComparison{Result: unknownBecause("%s version: %s", []string{"old", "new"}[i], err)}
		}
	}
	taken := takenNames(slices.Concat(trees[0], trees[1]), tables, upstreams)
	for i := range versions {
		versions[i] = readScript(trees[i], d, taken)
	}
	return compareScripts(versions[0], versions[1], d, tables, upstreams)
}

// ScriptTables lists the tables that a script reads or writes, and the ones it writes. Its temporary tables are
// left out. hidden is a statement whose effects its text does not tell, such as a CALL, or empty.
func ScriptTables(sql, dialect string) (named, written []string, hidden string, err error) {
	d, err := getDialect(dialect)
	if err != nil {
		return nil, nil, "", err
	}
	trees, err := parseScript(sql, d)
	if err != nil {
		return nil, nil, "", err
	}
	s := readScript(trees, d, func(string) bool { return false })
	for _, cell := range slices.Sorted(maps.Keys(s.read)) {
		if !s.isTemp[cell] {
			named = append(named, s.shown[cell])
		}
	}
	return named, s.outliving(), s.hidden, nil
}

// IsScript reports whether sql is more than one query with the functions and variables it uses.
func IsScript(sql, dialect string) bool {
	d, err := getDialect(dialect)
	if err != nil {
		return false
	}
	trees, err := parseScript(sql, d)
	if err != nil || len(trees) == 0 {
		return false
	}
	last := len(trees) - 1
	return !trees[last].UnnestSubqueryOrParen().IsA(sqlengine.KQuery) || trees[last].ArgE("into") != nil ||
		slices.ContainsFunc(trees[:last], func(s *sqlengine.Expr) bool {
			return (definedFunction(s, d) == "" || writesTables(routineBody(s, d))) && (d.Name != dialectBigQuery || !s.IsA(sqlengine.KDeclare))
		})
}

func unknownBecause(format string, args ...any) *QueryComparison {
	return &QueryComparison{Verdict: QueryUnknown, Reason: fmt.Sprintf(format, args...)}
}

func rowsBecause(format string, args ...any) *QueryComparison {
	return &QueryComparison{Verdict: QueryChanged, RowsChanged: true, Reason: fmt.Sprintf(format, args...)}
}

func parseScript(sql string, d *sqlengine.Dialect) ([]*sqlengine.Expr, error) {
	if len(sql) > DefaultMaxQueryLength {
		return nil, errors.New("the script is too long to analyze")
	}
	if d.Name == dialectOracle && plSQL.MatchString(sql) || slices.Contains(standardDialects, d.Name) && standardSQL.MatchString(sql) {
		return readProcedural(sql, d)
	}
	if d.Is("tsql") {
		sql = alterProcedure.ReplaceAllString(sql, "${1}CREATE OR ALTER ${2}")
	}
	parsed, err := d.Parse(sql, nil)
	if err != nil {
		return nil, errors.Wrap(err, "parse error")
	}
	if d.Is("tsql") {
		parsed = readCursors(parsed)
		for _, s := range parsed {
			expandCompoundAssignments(s)
		}
	}
	for i, s := range parsed {
		if s.IsA(sqlengine.KCommand) && strings.EqualFold(s.Name(), "DO") {
			if body := anonymousBlock(s, d); body != nil {
				parsed[i] = block(body)
			}
		}
	}
	return slices.DeleteFunc(parsed, func(s *sqlengine.Expr) bool { return s == nil || s.IsA(sqlengine.KSemicolon) }), nil
}

var (
	// plSQL matches Oracle scripts that hold more than plain SQL.
	plSQL = regexp.MustCompile(`(?i)\b(BEGIN|PACKAGE)\b`)
	// standardSQL does so for the dialects with SQL/PSM.
	standardSQL = regexp.MustCompile(`(?i)\bBEGIN\b|\bCREATE\b[^;(]*\bPROCEDURE\b`)
	// alterProcedure matches the ALTER PROCEDURE that has a new body, which reads like a CREATE.
	alterProcedure = regexp.MustCompile(`(?im)^(\s*)ALTER\s+(PROC|PROCEDURE|FUNCTION)\b`)
	sqlCursor      = regexp.MustCompile(`(?is)^\s*(?:(NEXT|PRIOR|FIRST|LAST)\s+)?(?:FROM\s+)?([\w@]+)(?:\s+INTO\s+(.+))?$`)
)

// compoundOperators maps the T-SQL assignment operators that also read what they assign to.
var compoundOperators = map[string]sqlengine.Kind{
	"+=": sqlengine.KAdd, "-=": sqlengine.KSub, "*=": sqlengine.KMul, "/=": sqlengine.KDiv, "%=": sqlengine.KMod,
	"&=": sqlengine.KBitwiseAnd, "|=": sqlengine.KBitwiseOr, "^=": sqlengine.KBitwiseXor,
}

// expandCompoundAssignments turns a += 1 into a = a + (1), so that the steps see that it reads a.
func expandCompoundAssignments(e *sqlengine.Expr) {
	for _, eq := range e.FindAllList(sqlengine.KEQ) {
		operator, _ := eq.MetaGet("compound_operator").(string)
		kind, ok := compoundOperators[operator]
		if !ok {
			continue
		}
		value := eq.Expression()
		if value.IsA(sqlengine.KBinary) {
			value = sqlengine.New(sqlengine.KParen, "this", value)
		}
		delete(eq.Meta(), "compound_operator")
		eq.Set("expression", sqlengine.New(kind, "this", eq.This().Copy(), "expression", value))
	}
}

// readCursors replaces the OPEN and FETCH of T-SQL cursors by the assignments that they stand for.
func readCursors(trees []*sqlengine.Expr) []*sqlengine.Expr {
	root := block(trees)
	queries := map[string]*sqlengine.Expr{}
	reused := map[string]bool{}
	// A cursor reads its tables when it is opened, but its variables when it is declared. declared adds a cursor
	// and returns what it takes from the variables.
	declared := func(name string, query *sqlengine.Expr) *sqlengine.Expr {
		if other := queries[name]; other != nil && treeText(other) != treeText(query) {
			reused[name] = true // nothing tells which one an OPEN means
		}
		queries[name] = query
		if used := query.FindAllList(sqlengine.KParameter); len(used) > 0 {
			return newCall("bruin_declared", copies(used)...)
		}
		return nil
	}
	for _, item := range root.FindAllList(sqlengine.KDeclareItem) {
		if names := childExprs(item.Arg("this")); len(names) == 1 && item.ArgE("kind").IsA(sqlengine.KVar) && item.ArgB("default") {
			taken := declared(strings.ToLower(names[0].Name()), item.ArgE("default").Copy())
			item.Set("default", nil)
			if taken != nil {
				item.Set("default", taken)
			}
		}
	}
	for _, set := range root.FindAllList(sqlengine.KSet) {
		if len(set.Expressions()) != 1 || !set.Expressions()[0].This().Expression().IsA(sqlengine.KDeclareItem) {
			continue
		}
		variable := set.Expressions()[0].This()
		name, query := "@"+strings.ToLower(variable.This().Name()), variable.Expression().ArgE("default")
		if !query.IsA(sqlengine.KQuery) {
			reused[name] = true
			continue
		}
		value := declared(name, query.Copy())
		if value == nil {
			value = sqlengine.New(sqlengine.KNull)
		}
		set.Replace(assignment(sqlengine.ToIdentifier(name, nil), value))
	}
	for _, command := range root.FindAllList(sqlengine.KCommand) {
		m := sqlCursor.FindStringSubmatch(command.Text("expression"))
		if m == nil {
			continue
		}
		name := strings.ToLower(m[2])
		if queries[name] == nil || reused[name] {
			continue // a FETCH that is left makes the script one that is not followed
		}
		switch strings.ToUpper(command.Name()) {
		case "OPEN":
			value := sqlengine.New(sqlengine.KSubquery, "this", queries[name].Copy())
			if queries[name].Find(sqlengine.KParameter) != nil {
				value = newCall("bruin_opened", sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(name, nil)), value)
			}
			command.Replace(assignment(sqlengine.ToIdentifier(name, nil), value))
		case "FETCH":
			targets := []*sqlengine.Expr{sqlengine.ToIdentifier("@@fetch_status", nil)}
			for target := range strings.SplitSeq(m[3], ",") {
				if target = strings.TrimSpace(target); target != "" {
					targets = append(targets, sqlengine.ToIdentifier(target, nil))
				}
			}
			command.Replace(block(fetched(name, strings.ToUpper(m[1]), targets)))
		}
	}
	return root.Expressions()
}

// anonymousBlock returns the statements of a DO block, or nil if they could not be read.
func anonymousBlock(do *sqlengine.Expr, d *sqlengine.Dialect) []*sqlengine.Expr {
	text := do.Text("expression")
	if rest := do.ArgE("expression"); rest != nil {
		text = rest.Name()
	}
	tokens, err := d.TokenizeScript(text)
	if err != nil {
		return nil
	}
	body, language := "", "plpgsql"
	for i, t := range tokens {
		switch {
		case t.Type == sqlengine.TK_HEREDOC_STRING || t.Type == sqlengine.TK_STRING:
			body = t.Text
		case i > 0 && strings.EqualFold(tokens[i-1].Text, "LANGUAGE"):
			language = strings.ToLower(t.Text)
		}
	}
	if trees, err := readProcedural(body, d); err == nil && language == "plpgsql" {
		return trees
	}
	return nil
}

// routineBody returns the statements of a procedure or function, or nil if they could not be read.
func routineBody(e *sqlengine.Expr, d *sqlengine.Dialect) []*sqlengine.Expr {
	body := e.ArgE("expression")
	if !e.IsA(sqlengine.KCreate) || !body.IsA(sqlengine.KHeredoc, sqlengine.KRawString, sqlengine.KLiteral) {
		if body == nil {
			return nil
		}
		return []*sqlengine.Expr{body}
	}
	language := e.Find(sqlengine.KLanguageProperty)
	switch strings.ToLower(language.Name()) {
	case "plpgsql", "plvsql":
		if trees, err := readProcedural(body.Name(), d); err == nil {
			return trees
		}
	case "sql":
		if trees, err := parseScript(body.Name(), d); err == nil {
			return trees
		}
	}
	return nil
}

// writesTables reports whether the statements can do more than return something.
func writesTables(statements []*sqlengine.Expr) bool {
	return slices.ContainsFunc(statements, func(e *sqlengine.Expr) bool {
		return len(e.FindAllList(sqlengine.KInsert, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KMerge, sqlengine.KCreate, sqlengine.KDrop,
			sqlengine.KTruncateTable, sqlengine.KAlter, sqlengine.KExecute, sqlengine.KExecuteSql)) > 0 ||
			slices.ContainsFunc(e.FindAllList(sqlengine.KCommand), func(c *sqlengine.Expr) bool {
				return !slices.Contains(harmlessCommands, strings.ToUpper(c.Name())) && !slices.Contains(stopCommands, strings.ToUpper(c.Name()))
			})
	})
}

// takenNames returns a function that reports whether a temporary table's name can also stand for another table.
func takenNames(trees []*sqlengine.Expr, tables KnownTables, upstreams map[string]*QueryComparison) func(name string) bool {
	names := slices.Collect(maps.Keys(upstreams))
	names = slices.AppendSeq(names, maps.Keys(tables.Declared))
	for _, t := range tables.Complete {
		names = append(names, t.Name)
	}
	for _, tree := range trees {
		for _, t := range tree.FindAllList(sqlengine.KTable) {
			if t.ArgB("db") && t.This().IsA(sqlengine.KIdentifier) {
				names = append(names, fullTableName(t))
			}
		}
	}
	return func(name string) bool {
		return slices.ContainsFunc(names, func(other string) bool { return SameTable(strings.TrimLeft(other, "."), name) })
	}
}

type stepKind string

const (
	stepReplace stepKind = "a query that fills it" // the query's result becomes the table
	stepInsert  stepKind = "an INSERT"
	stepUpdate  stepKind = "an UPDATE"
	stepDelete  stepKind = "a DELETE"
	stepMerge   stepKind = "a MERGE"
	stepDefine  stepKind = "a CREATE TABLE" // an empty table with these columns
	stepEmpty   stepKind = "a TRUNCATE"
	stepOther   stepKind = "another statement"    // only compared as a whole
	stepCount   stepKind = "the statement before" // how many rows version of the cell of wrote
	stepRestore stepKind = "the end of a block"   // the cell holds what version did again
)

// Cells are what a script writes: tables, by lower case name, and these.
const (
	resultCell    = "" // what its queries return
	settingsCell  = "\x00settings"
	variableCell  = "\x00variable "
	functionCell  = "\x00function "
	conditionCell = "\x00condition "
	inHandler     = "\x00handler"
)

func isTableCell(cell string) bool { return cell != resultCell && cell[0] != 0 }

// scriptStep is one write of one cell.
type scriptStep struct {
	kind    stepKind
	text    string            // the statement, without query and columns
	query   *sqlengine.Expr   // where the rows come from
	columns []string          // where the query's columns go, by position, if the statement says it
	reads   map[string]int    // the version of every cell it reads
	names   map[string]bool   // every column and variable it names outside query
	star    bool              // it can read any column
	sets    []scriptSet       // what an UPDATE or MERGE assigns
	keys    map[string]bool   // the names that decide which rows a MERGE changes
	itself  bool              // a DELETE that also reads its table to decide which rows to delete
	source  string            // the table a MERGE reads, if it is not a query
	under   []string          // the conditions it depends on
	maybe   bool              // it may not run
	fresh   bool              // nothing that was in the table before the script is left
	has     []string          // every column of the table after it, nil if unknown
	defined map[string]string // the text of each column that a stepDefine creates
	of      string
	version int

	typed   string // the declared type of the variable it writes
	typedAt int    // the version of the variable that declares it
}

// inferredType is the type of a variable that takes the type of its first value.
const inferredType = "\x00inferred"

type scriptSet struct {
	column string
	text   string
	names  map[string]bool
}

// script is a script as the steps that write each cell, in order.
type script struct {
	d       *sqlengine.Dialect
	taken   func(name string) bool
	steps   map[string][]*scriptStep
	shown   map[string]string // how a table's name is written
	temp    map[string]string // the names that mean a temporary table, and what it is called in the trees
	isTemp  map[string]bool
	dropped map[string]bool
	views   map[string]map[string]int
	read    map[string]bool            // every table it names
	spelled map[string]string          // how the case of each table's name was first written
	stops   bool                       // an earlier statement may have ended the script
	wrote   string                     // the cell that the current statement wrote last
	shared  map[string]bool            // the variables that outlive the routines of a package
	local   map[string]*sqlengine.Expr // the routines that the script itself defines and calls
	calls   int
	blocked string // why the script cannot be followed
	hidden  string // the statement that can do anything
}

func readScript(trees []*sqlengine.Expr, d *sqlengine.Dialect, taken func(string) bool) (s *script) {
	s = &script{
		d: d, taken: taken, steps: map[string][]*scriptStep{}, shown: map[string]string{}, temp: map[string]string{}, isTemp: map[string]bool{},
		dropped: map[string]bool{}, views: map[string]map[string]int{}, read: map[string]bool{},
		shared: map[string]bool{}, local: map[string]*sqlengine.Expr{}, spelled: map[string]string{},
	}
	defer func() {
		if r := recover(); r != nil {
			s.block(fmt.Sprintf("the script could not be analyzed: %v", r))
		}
	}()
	s.checkSpelling(trees)
	for _, tree := range trees {
		s.statement(tree.Copy(), nil, false)
	}
	for view, reads := range s.views {
		for table, version := range reads {
			if version != len(s.steps[table]) {
				s.block("the view " + s.shown[view] + " reads " + s.shown[table] + ", which is written after it")
			}
		}
	}
	for cell := range s.steps {
		for name := range s.read {
			if isTableCell(cell) && !s.isTemp[cell] && !s.isTemp[name] && cell != name && (SameTable(name, cell) || SameTable(cell, name)) {
				s.block(s.shown[cell] + " and " + s.shown[name] + " may be the same table")
			}
		}
	}
	return s
}

// checkSpelling blocks scripts with two tables whose names differ only in case, as the steps tell tables apart
// without it.
func (s *script) checkSpelling(trees []*sqlengine.Expr) {
	for _, tree := range trees {
		for _, t := range tree.FindAllList(sqlengine.KTable) {
			if !t.This().IsA(sqlengine.KIdentifier) || readsCTE(t) {
				continue
			}
			parts := t.Parts()
			for i, part := range parts {
				name := part.Name()
				if s.d.Name != dialectBigQuery { // which tells tables and datasets apart by case
					name = s.d.NormalizeIdentifier(part.Copy()).Name()
				}
				key := spellingKey(name, len(parts)-i)
				if other, seen := s.spelled[key]; seen && other != name {
					s.block("it uses tables whose names differ only in case, " + other + " and " + name)
				}
				s.spelled[key] = name
			}
		}
	}
}

// spellingKey returns the key in spelled of a part of a table's name, the last of which is the first from the end.
func spellingKey(part string, fromEnd int) string {
	return strconv.Itoa(fromEnd) + " " + strings.ToLower(part)
}

func (s *script) block(reason string) {
	if s.blocked == "" {
		s.blocked = reason
	}
}

func (s *script) hide(what string) {
	what = strings.Join(strings.Fields(what), " ")
	if len(what) > 60 {
		what = what[:60] + "..."
	}
	if s.hidden == "" {
		s.hidden = what
	}
	s.block("it runs " + what + ", and the SQL does not say what that does")
}

func (s *script) outliving() (names []string) {
	for _, cell := range slices.Sorted(maps.Keys(s.steps)) {
		if isTableCell(cell) && !s.isTemp[cell] {
			names = append(names, s.shown[cell])
		}
	}
	return names
}

func (s *script) add(cell string, step *scriptStep) {
	if strings.HasPrefix(cell, variableCell) {
		if n := s.restored(cell, len(s.steps[cell])); step.typed != "" {
			step.typedAt = len(s.steps[cell]) + 1
		} else if n > 0 { // a value is converted to the type that the variable was declared with
			step.typed, step.typedAt = s.steps[cell][n-1].typed, s.steps[cell][n-1].typedAt
		}
	}
	steps := s.steps[cell]
	step.maybe = step.maybe || s.stops
	replaces := step.kind == stepReplace || step.kind == stepEmpty || step.kind == stepDefine
	step.fresh = (replaces && !step.maybe) || (len(steps) > 0 && steps[len(steps)-1].fresh) || (s.isTemp[cell] && len(steps) == 0)
	if step.has == nil && step.kind != stepReplace && step.kind != stepOther && len(steps) > 0 {
		step.has = steps[len(steps)-1].has
	}
	s.steps[cell] = append(steps, step)
	delete(s.dropped, cell)
	if isTableCell(cell) || cell == resultCell || strings.HasPrefix(cell, variableCell) {
		s.wrote = cell
	}
}

// namesIn returns the names of the columns and variables in e. A column counts under each of its parts, as
// the first can be a variable or the struct that holds it.
func namesIn(e *sqlengine.Expr) map[string]bool {
	out := map[string]bool{}
	if e == nil {
		return out
	}
	for _, c := range e.FindAllList(sqlengine.KColumn) {
		for _, part := range c.Parts() {
			out[strings.ToLower(part.Name())] = true
		}
	}
	for _, p := range e.FindAllList(sqlengine.KParameter, sqlengine.KPlaceholder) {
		out[parameterName(p)] = true
	}
	return out
}

// parameterName is the name of @x or :x. An @ stays, as only T-SQL has both a column x and a variable @x.
func parameterName(p *sqlengine.Expr) string {
	if p.IsA(sqlengine.KPlaceholder) {
		return strings.ToLower(p.Name())
	}
	if inner := p.This(); inner.IsA(sqlengine.KParameter) { // @@x
		return "@" + parameterName(inner)
	}
	return "@" + strings.ToLower(p.This().Name())
}

func readsStar(e *sqlengine.Expr) bool {
	return slices.ContainsFunc(e.FindAllList(sqlengine.KStar), func(star *sqlengine.Expr) bool { return !star.Parent().IsA(sqlengine.KCount) })
}

// tableName is the name of a table in lower case, the key of its cell.
func tableName(t *sqlengine.Expr) string {
	return strings.ToLower(strings.TrimLeft(fullTableName(t), "."))
}

// renameTemporary gives the temporary tables in e the names that they have in the comparison.
func (s *script) renameTemporary(e *sqlengine.Expr) {
	rename := func(t *sqlengine.Expr, name string) {
		if t.ArgE("alias") == nil {
			t.Set("alias", sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(t.Name(), nil)))
		}
		quoted := true
		t.Set("this", sqlengine.ToIdentifier(name, &quoted))
	}
	hashed := func(id *sqlengine.Expr) bool {
		var prefix string
		switch {
		case id.IsA(sqlengine.KIdentifier) && id.ArgB("temporary"):
			prefix = "#"
		case id.IsA(sqlengine.KIdentifier) && id.ArgB("global_"):
			prefix = "##"
		default:
			return false
		}
		quoted := true
		id.Replace(sqlengine.ToIdentifier(prefix+strings.ToLower(id.Name()), &quoted))
		return true
	}
	for _, c := range e.FindAllList(sqlengine.KColumn) {
		if table := c.ArgE("table"); table != nil {
			hashed(table)
		}
	}
	for _, r := range e.FindAllList(sqlengine.KReturning) { // OUTPUT INTO @t reads as a value
		into := r.ArgE("into")
		if into.IsA(sqlengine.KSchema) {
			into = into.This()
		}
		if s.d.Name == "tsql" && into.IsA(sqlengine.KParameter) {
			into.Replace(sqlengine.New(sqlengine.KTable, "this", into.Copy()))
		}
	}
	for _, t := range e.FindAllList(sqlengine.KTable) {
		switch this := t.This(); {
		case this.IsA(sqlengine.KParameter): // a table variable
			quoted := true
			t.Set("this", sqlengine.ToIdentifier(parameterName(this), &quoted))
		case hashed(this) || t.ArgB("db") || readsCTE(t):
		default:
			if name := s.temp[strings.ToLower(t.Name())]; name != "" && name != t.Name() {
				rename(t, name)
			}
		}
	}
}

// isTemporaryName reports whether a name can only be that of a temporary table or a table variable.
func isTemporaryName(cell string) bool {
	return strings.HasPrefix(cell, "#") || strings.HasPrefix(cell, "@")
}

// nameColumns names the columns of a query that have no name, as they go somewhere by their position.
func nameColumns(query *sqlengine.Expr) {
	for query.IsA(sqlengine.KSetOperation) {
		query = query.This().UnnestSubqueryOrParen()
	}
	if !query.IsA(sqlengine.KSelect) || query.KindText() != "" {
		return
	}
	items := slices.Clone(query.Selects())
	for i, item := range items {
		if !item.IsA(sqlengine.KAlias, sqlengine.KColumn, sqlengine.KStar, sqlengine.KDot, sqlengine.KAliases) && !readsStar(item) {
			items[i] = sqlengine.AliasExpr(item.Copy(), sqlengine.ToIdentifier("bruin_column_"+strconv.Itoa(i+1), nil), nil, false)
		}
	}
	query.Set("expressions", items)
}

// newStep returns a step for e with everything it reads. query is left out of text and names.
func (s *script) newStep(kind stepKind, e, query *sqlengine.Expr, under []string, maybe bool) *scriptStep {
	nameColumns(query)
	step := &scriptStep{kind: kind, query: query, reads: map[string]int{settingsCell: len(s.steps[settingsCell])}, under: under, maybe: maybe}
	parts := []*sqlengine.Expr{e}
	if query != nil {
		parts = append(parts, query)
	}
	for _, part := range parts {
		if part == nil {
			continue
		}
		names := namesIn(part)
		for _, t := range part.FindAllList(sqlengine.KTable) {
			if t.This().IsA(sqlengine.KIdentifier) && !readsCTE(t) {
				cell := tableName(t)
				if s.shown[cell] == "" {
					s.shown[cell] = strings.TrimLeft(fullTableName(t), ".")
				}
				s.read[cell] = true
				step.reads[cell] = len(s.steps[cell])
			}
		}
		for name := range names {
			if n := len(s.steps[variableCell+name]); n > 0 {
				step.reads[variableCell+name] = n
			}
		}
		for _, call := range part.FindAllList(sqlengine.KAnonymous) {
			name := functionCell + strings.ToLower(call.Name())
			if n := len(s.steps[name]); n > 0 {
				step.reads[name] = n
			}
			name = variableCell + strings.ToLower(call.Name())
			if n := len(s.steps[name]); n > 0 { // ROWCOUNT_BIG()
				step.reads[name] = n
			}
		}
	}
	if e != nil {
		e = sqlengine.NormalizeIdentifiers(e.Copy(), s.d)
		step.text, step.names, step.star = treeText(e), namesIn(e), readsStar(e)
	}
	return step
}

// valueQuery returns SELECT <value>, or the query that value is, so that values are compared like queries.
func valueQuery(value *sqlengine.Expr) *sqlengine.Expr {
	if value == nil {
		return nil
	}
	if query := value.This(); value.IsA(sqlengine.KSubquery) && onlyArgs(value, "this") && query.IsA(sqlengine.KSelect) && len(query.Selects()) == 1 && !query.IsStar() {
		query = query.Copy()
		query.Set("expressions", []*sqlengine.Expr{sqlengine.AliasExpr(query.Selects()[0].Unalias().Copy(), sqlengine.ToIdentifier("value", nil), nil, false)})
		return query
	}
	return sqlengine.New(sqlengine.KSelect, "expressions", []*sqlengine.Expr{sqlengine.AliasExpr(value.Copy(), sqlengine.ToIdentifier("value", nil), nil, false)})
}

// setVariable adds a step that gives a variable what query returns, or what e says if query is nil.
func (s *script) setVariable(name string, e, query *sqlengine.Expr, under []string, maybe bool) {
	cell := variableCell + strings.ToLower(name)
	step := s.newStep(stepOther, e, query, under, maybe)
	if maybe || s.stops {
		step.reads[cell] = len(s.steps[cell])
	}
	s.add(cell, step)
}

// typeText returns the type that item declares, with the options that come with it.
func (s *script) typeText(item *sqlengine.Expr) string {
	if item.ArgE("kind") == nil {
		return inferredType
	}
	item = sqlengine.NormalizeIdentifiers(item.Copy(), s.d)
	item.Set("this", nil)
	item.Set("default", nil)
	return treeText(item)
}

// harmlessCommands are statements the engine does not parse that write no table.
var harmlessCommands = []string{
	"PRINT", "ANALYZE", "VACUUM", "OPTIMIZE", "GRANT", "REVOKE", "EXPLAIN", "UPDATE STATISTICS", "GO", "WAITFOR", "CHECKPOINT", "SAVE",
	"OPEN", "CLOSE", "DEALLOCATE", "BREAK", "CONTINUE", "COMMENT",
}

var stopCommands = []string{"THROW", "RAISE", "RAISERROR", "SIGNAL"}

// statement adds the steps of one statement. maybe means that it can be skipped, for a reason that is the
// same in both versions as long as the conditions in under are.
func (s *script) statement(e *sqlengine.Expr, under []string, maybe bool) {
	if s.d.Is("mysql") {
		for _, d := range e.FindAllList(sqlengine.KDelete) {
			deleteUsing(d)
		}
	}
	s.renameTemporary(e)
	s.wrote = settingsCell
	s.follow(e, under, maybe)
	if !e.IsA(sqlengine.KBlock, sqlengine.KIfBlock, sqlengine.KEndStatement) && (!e.IsA(sqlengine.KCreate) || e.KindText() == "TABLE") {
		s.count(e, under, maybe)
	}
}

// rowCounts lists what tells how many rows the statement before wrote, and lastIdentities what tells the last key
// that a table gave out.
var (
	rowCounts = map[string][]string{
		"tsql": {"@@rowcount", "@@error", "rowcount_big"}, dialectBigQuery: {"@@row_count"}, dialectSnowflake: {"sqlrowcount", "sqlfound", "sqlnotfound", "sqlid", "last_query_id"},
		dialectOracle: {"rowcount", "found", "notfound", "bulk_rowcount"}, "postgres": {"found", diagnosticsPrefix + "row_count"}, "mysql": {"row_count", "found_rows", diagnosticsPrefix + "row_count"},
		"databricks": {diagnosticsPrefix + "row_count"}, "spark": {diagnosticsPrefix + "row_count"},
	}
	lastIdentities = map[string][]string{
		"tsql": {"@@identity", "scope_identity", "ident_current"}, dialectOracle: {"currval"}, "postgres": {"lastval", "currval", "last_insert_id"}, "mysql": {"last_insert_id"},
	}
)

// count records that the number of rows of e is what the names in rowCounts tell from here on.
func (s *script) count(e *sqlengine.Expr, under []string, maybe bool) {
	family := s.d.Name
	switch {
	case s.d.Is("tsql"):
		family = "tsql"
	case slices.Contains([]string{"redshift", "vertica"}, family):
		family = "postgres"
	}
	if e.IsA(sqlengine.KPropertyEQ, sqlengine.KSet, sqlengine.KDeclare, sqlengine.KDeclareItem, sqlengine.KReturn) && family != "tsql" {
		return
	}
	names := rowCounts[family]
	if e.Find(sqlengine.KInsert, sqlengine.KMerge) != nil {
		names = slices.Concat(names, lastIdentities[family])
	}
	if len(names) == 0 {
		return
	}
	step := &scriptStep{kind: stepCount, text: e.Kind().Name(), of: s.wrote, version: len(s.steps[s.wrote]), reads: map[string]int{settingsCell: len(s.steps[settingsCell])}, under: under, maybe: maybe}
	switch {
	case s.wrote != settingsCell:
	case e.IsA(sqlengine.KExecute): // what it names is no table
		step = s.newStep(stepOther, nil, nil, under, maybe)
		step.text = treeText(e)
	default:
		step = s.newStep(stepOther, e, nil, under, maybe)
	}
	for _, name := range names {
		s.add(variableCell+name, step.clone())
	}
}

func (s *script) follow(e *sqlengine.Expr, under []string, maybe bool) {
	switch {
	case e.IsA(sqlengine.KBlock):
		if !onlyArgs(e, "expressions", "begin", "declare", "exception", "try", "catch", "label", "quoted", "dollar") {
			s.block("it has a block that could not be read in full")
		}
		declare := e.ArgE("declare")
		if declare != nil {
			defer s.restore(s.versions(declare.Expressions()))
			for _, item := range declare.Expressions() {
				if item.IsA(sqlengine.KCreate) {
					s.local[strings.ToLower(routineName(item))] = item
				} else {
					s.declare(item, under, false)
				}
			}
		}
		handler := append(childExprs(e.Arg("exception")), childExprs(e.Arg("catch"))...)
		for _, child := range e.Expressions() {
			s.statement(child, under, maybe || len(handler) > 0)
		}
		for _, child := range handler {
			within := append(slices.Clone(under), inHandler)
			if child.IsA(sqlengine.KIf) { // Snowflake's WHEN <exception> THEN
				when := child.Copy()
				when.Set("true", nil)
				within = append(within, inHandler+treeText(sqlengine.NormalizeIdentifiers(when, s.d)))
				child = child.ArgE("true")
			}
			s.statement(child, within, true)
		}
	case e.IsA(sqlengine.KIfBlock):
		step := s.newStep(stepOther, nil, valueQuery(e.This()), under, maybe)
		cell := conditionCell + treeText(sqlengine.NormalizeIdentifiers(e.This().Copy(), s.d))
		s.add(cell, step)
		if s.d.Is("tsql") {
			s.count(sqlengine.New(sqlengine.KIf), under, maybe) // it resets @@ROWCOUNT
		}
		key := cell + "\x00" + strconv.Itoa(len(s.steps[cell]))
		for _, branch := range []string{"true", "false"} {
			for _, child := range childExprs(e.Arg(branch)) {
				s.statement(child, append(slices.Clone(under), key+"\x00"+branch), true)
			}
		}
	case e.IsA(sqlengine.KEndStatement, sqlengine.KTransaction, sqlengine.KCommit, sqlengine.KComment, sqlengine.KGrant, sqlengine.KRevoke, sqlengine.KAnalyze):
	case e.IsA(sqlengine.KRollback):
		if !slices.Contains(under, inHandler) {
			s.block("it rolls back what it wrote")
		}
	case e.IsA(sqlengine.KReturn), e.IsA(sqlengine.KColumn) && strings.EqualFold(e.Name(), "RETURN"):
		s.stop(e, under)
	case e.IsA(sqlengine.KCommand):
		s.command(e, under, maybe)
	case e.IsA(sqlengine.KDeclare):
		for _, item := range e.Expressions() {
			s.declare(item, under, maybe)
		}
	case e.IsA(sqlengine.KDeclareItem):
		s.declare(e, under, maybe)
	case e.IsA(sqlengine.KPropertyEQ) && e.This().IsA(sqlengine.KIdentifier):
		s.setVariable(e.This().Name(), nil, valueQuery(e.Expression()), under, maybe)
	case e.IsA(sqlengine.KPropertyEQ) && e.This().IsA(sqlengine.KColumn):
		parts := e.This().Parts()
		s.setVariable(parts[0].Name(), e, nil, under, maybe || len(parts) > 1)
	case e.IsA(sqlengine.KExecute, sqlengine.KExecuteSql):
		s.execute(e, under, maybe)
	case e.IsA(sqlengine.KForIn) && s.insertPerRow(e) != nil:
		s.insert(s.insertPerRow(e), under, maybe)
	case e.IsA(sqlengine.KSet):
		s.set(e, under, maybe)
	case e.IsA(sqlengine.KUse):
		s.add(settingsCell, s.newStep(stepOther, e, nil, under, maybe))
	case e.IsA(sqlengine.KCreate):
		s.create(e, under, maybe)
	case e.IsA(sqlengine.KDrop):
		s.drop(e, under, maybe)
	case e.IsA(sqlengine.KTruncateTable):
		for _, t := range e.Expressions() {
			if !t.IsA(sqlengine.KTable) || e.ArgB("is_database") || e.ArgB("partition") {
				s.other(e, under, maybe)
				return
			}
		}
		for _, t := range e.Expressions() {
			s.write(t, s.newStep(stepEmpty, nil, nil, under, maybe))
		}
	case e.IsA(sqlengine.KInsert):
		s.insert(e, under, maybe)
	case e.IsA(sqlengine.KUpdate):
		s.update(e, under, maybe)
	case e.IsA(sqlengine.KDelete):
		s.delete(e, under, maybe)
	case e.IsA(sqlengine.KMerge):
		s.merge(e, under, maybe)
	case e.IsA(sqlengine.KAlter, sqlengine.KMultitableInserts, sqlengine.KWhileBlock, sqlengine.KLoopBlock, sqlengine.KRepeatBlock, sqlengine.KForIn, sqlengine.KCaseStatement):
		s.other(e, under, maybe)
	case e.UnnestSubqueryOrParen().IsA(sqlengine.KQuery):
		s.query(e.UnnestSubqueryOrParen(), under, maybe)
	default:
		s.hide((&rowExplainer{d: s.d}).text(e))
	}
}

// stop handles a statement that ends the script, so that what follows may not run.
func (s *script) stop(e *sqlengine.Expr, under []string) {
	if slices.Contains(under, inHandler) {
		return
	}
	step := s.newStep(stepOther, nil, nil, under, true)
	step.text = "stop " + e.Kind().Name()
	s.add(settingsCell, step)
	s.stops = true
}

func (s *script) command(e *sqlengine.Expr, under []string, maybe bool) {
	word := strings.ToUpper(e.Name())
	text := e.Text("expression")
	if rest := e.ArgE("expression"); rest != nil {
		text = rest.Name()
	}
	text = strings.TrimSpace(text)
	switch {
	case slices.Contains(harmlessCommands, word):
	case word == "SET", word == "ALTER" && sessionSetting.MatchString(text):
		s.add(settingsCell, s.newStep(stepOther, e, nil, under, maybe))
	case word == "ALTER" && indexSetting.MatchString(text):
	case word == "TRUNCATE" && truncateOptions.MatchString(text):
		if parsed, err := s.d.ParseOne("TRUNCATE "+truncateOptions.FindStringSubmatch(text)[1], nil); err == nil && parsed.IsA(sqlengine.KTruncateTable) {
			s.statement(parsed, under, maybe)
			return
		}
		s.hide(word + " " + text)
	case word == "ALTER" && appendTable.MatchString(text): // Redshift moves the rows of one table to another
		m := appendTable.FindStringSubmatch(text)
		both, err := s.d.ParseOne("SELECT 1 FROM "+m[1]+", "+m[2], nil)
		if err != nil {
			s.hide(word + " " + text)
			return
		}
		s.renameTemporary(both)
		step := s.newStep(stepOther, both, nil, under, maybe)
		step.text = word + " " + text
		for _, t := range both.FindAllList(sqlengine.KTable) {
			s.write(t, step.clone())
		}
	case slices.Contains(stopCommands, word):
		s.stop(e, under)
	case word == "REPLACE": // MySQL's INSERT that deletes the rows with the same key
		insert, err := s.d.ParseOne("INSERT "+text, nil)
		if err != nil || !insert.IsA(sqlengine.KInsert) {
			s.hide(word + " " + text)
			return
		}
		insert.Set("ignore", sqlengine.VarExpr(word))
		s.statement(insert, under, maybe)
	default:
		s.hide(word + " " + text)
	}
}

var (
	sessionSetting  = regexp.MustCompile(`(?i)^SESSION\s+SET\b`)
	indexSetting    = regexp.MustCompile(`(?i)^INDEX\b`)
	truncateOptions = regexp.MustCompile(`(?i)^(TABLE\s+\S+)\s+((DROP|REUSE)\s+STORAGE|(PRESERVE|PURGE)\s+MATERIALIZED\s+VIEW\s+LOG|IMMEDIATE|\s)+$`)
	appendTable     = regexp.MustCompile(`(?i)^TABLE\s+(\S+)\s+APPEND\s+FROM\s+(\S+)(\s+(IGNOREEXTRA|FILLTARGET))*$`)
)

func (s *script) declare(item *sqlengine.Expr, under []string, maybe bool) {
	for _, name := range childExprs(item.Arg("this")) {
		variable := name.Name()
		if name.IsA(sqlengine.KParameter) {
			variable = parameterName(name)
		}
		if columns := item.ArgE("kind"); columns.IsA(sqlengine.KSchema) {
			step := s.newStep(stepDefine, nil, nil, under, maybe)
			s.define(step, columns)
			s.shown[variable] = variable
			s.isTemp[variable] = true
			s.add(variable, step)
			continue
		}
		step := s.newStep(stepOther, nil, valueQuery(item.ArgE("default")), under, maybe)
		step.typed = s.typeText(item)
		if maybe || s.stops {
			step.reads[variableCell+strings.ToLower(variable)] = len(s.steps[variableCell+strings.ToLower(variable)])
		}
		s.add(variableCell+strings.ToLower(variable), step)
	}
}

func (s *script) set(e *sqlengine.Expr, under []string, maybe bool) {
	for _, item := range e.Expressions() {
		var names []string
		if this := item.This(); this.IsA(sqlengine.KEQ, sqlengine.KPropertyEQ) {
			for _, p := range this.This().FindAllList(sqlengine.KParameter) {
				names = append(names, parameterName(p))
			}
			for _, c := range this.This().FindAllList(sqlengine.KColumn, sqlengine.KIdentifier) {
				if name := strings.ToLower(c.Name()); len(s.steps[variableCell+name]) > 0 {
					names = append(names, name)
				}
			}
		}
		if len(names) == 0 && item.This().IsA(sqlengine.KEQ) && slices.Contains([]string{"NOCOUNT", "XACT_ABORT"}, strings.ToUpper(item.This().This().Name())) {
			continue // these only decide what is reported, and what an error undoes
		}
		if len(names) == 0 { // a setting of the session, or a parameter of the procedure
			s.add(settingsCell, s.newStep(stepOther, item, nil, under, maybe))
			continue
		}
		slices.Sort(names)
		if names = slices.Compact(names); len(names) == 1 && item.This().This().IsA(sqlengine.KColumn, sqlengine.KParameter) {
			s.setVariable(names[0], nil, valueQuery(item.This().Expression()), under, maybe)
			continue
		}
		for _, name := range names {
			s.setVariable(name, item, nil, under, maybe)
		}
	}
	if len(e.Expressions()) == 0 {
		s.add(settingsCell, s.newStep(stepOther, e, nil, under, maybe))
	}
}

// onlyArgs reports whether e has nothing but the given arguments.
func onlyArgs(e *sqlengine.Expr, allowed ...string) bool {
	for _, key := range e.ArgKeys() {
		value := e.Arg(key)
		if value == nil || value == false || slices.Contains(allowed, key) {
			continue
		}
		if v := reflect.ValueOf(value); (v.Kind() == reflect.Slice || v.Kind() == reflect.Pointer) && (v.IsNil() || (v.Kind() == reflect.Slice && v.Len() == 0)) {
			continue
		}
		return false
	}
	return true
}

// target splits what a statement writes to into the table and the columns, if it lists them.
func (s *script) target(this *sqlengine.Expr) (table *sqlengine.Expr, columns []string) {
	if !this.IsA(sqlengine.KSchema) {
		return this, nil
	}
	for _, c := range this.Expressions() {
		if c.IsA(sqlengine.KColumnDef) {
			c = c.This()
		}
		if c.IsA(sqlengine.KColumn) {
			c = c.This()
		}
		if c.IsA(sqlengine.KIdentifier) {
			columns = append(columns, s.d.NormalizeIdentifier(c.Copy()).Name())
		}
	}
	return this.This(), columns
}

// write adds a step for the table t. It returns false when t is not a table.
func (s *script) write(t *sqlengine.Expr, step *scriptStep) bool {
	if !t.IsA(sqlengine.KTable) || !t.This().IsA(sqlengine.KIdentifier) {
		s.hide("a write to something other than a table")
		return false
	}
	cell := tableName(t)
	if s.shown[cell] == "" {
		s.shown[cell] = strings.TrimLeft(fullTableName(t), ".")
	}
	s.read[cell] = true
	if isTemporaryName(cell) {
		s.isTemp[cell] = true
	}
	s.add(cell, step)
	return true
}

// makeTemporary makes the name of t mean a temporary table from here on.
func (s *script) makeTemporary(t *sqlengine.Expr) {
	cell := tableName(t)
	if !t.ArgB("db") && !isTemporaryName(cell) {
		name := t.Name()
		if s.onlyDropped(cell) {
			delete(s.steps, cell)
			delete(s.read, cell)
			delete(s.dropped, cell)
		}
		if s.taken(name) || (len(s.steps[cell]) > 0 && !s.isTemp[cell]) || s.read[cell] && !s.isTemp[cell] {
			name = t.Name() + " (temporary)"
		}
		if !strings.HasSuffix(t.Name(), " (temporary)") {
			s.temp[strings.ToLower(t.Name())] = name
			quoted := true
			t.Set("this", sqlengine.ToIdentifier(name, &quoted))
		}
	}
	s.isTemp[tableName(t)] = true
}

const dropIfExists = "DROP IF EXISTS"

// onlyDropped reports whether all that the script did with a table is DROP TABLE IF EXISTS. Before the CREATE of a
// temporary table with that name, it means the one that an earlier run left.
func (s *script) onlyDropped(cell string) bool {
	if len(s.steps[cell]) == 0 {
		return false
	}
	for other, steps := range s.steps {
		for _, step := range steps {
			if _, reads := step.reads[cell]; reads && other != cell || other == cell && step.text != dropIfExists {
				return false
			}
		}
	}
	return true
}

// define fills in the columns that a table is created with.
func (s *script) define(step *scriptStep, schema *sqlengine.Expr) {
	step.defined, step.has = map[string]string{}, []string{}
	schema = sqlengine.NormalizeIdentifiers(schema.Copy(), s.d)
	var rest []string
	for _, c := range schema.Expressions() {
		if !c.IsA(sqlengine.KColumnDef) {
			rest = append(rest, treeText(c))
			continue
		}
		step.has = append(step.has, c.Name())
		step.defined[c.Name()] = treeText(c)
	}
	step.text += strings.Join(rest, " ")
}

func (s *script) create(e *sqlengine.Expr, under []string, maybe bool) {
	kind := e.KindText()
	if strings.HasSuffix(kind, " INDEX") {
		kind = "INDEX"
	}
	switch kind {
	case "PROCEDURE", "PROC":
		s.procedure(e, under, maybe)
		return
	case "PACKAGE":
		s.packaged(e, under)
		return
	case functionKind:
		if body := routineBody(e, s.d); writesTables(body) || body == nil && writesSomething.MatchString(e.Text("expression")+e.Expression().Name()) {
			s.procedure(e, under, maybe)
			return
		}
		name := e.This().Name()
		if e.This().IsA(sqlengine.KUserDefinedFunction) {
			name = e.This().This().Name()
		}
		cell := functionCell + strings.ToLower(name)
		if definedFunction(e, s.d) == "" {
			cell = settingsCell
		}
		s.add(cell, s.newStep(stepOther, e, nil, under, maybe))
		return
	case "SCHEMA", "DATABASE", "INDEX", "SEQUENCE":
		return
	case "TABLE", "VIEW":
	default:
		s.hide("CREATE " + kind)
		return
	}
	table, columns := s.target(e.This())
	if !table.IsA(sqlengine.KTable) {
		s.hide("CREATE " + kind)
		return
	}
	var query *sqlengine.Expr
	if written := e.ArgE("expression"); written != nil {
		query = written.UnnestSubqueryOrParen()
	}
	temporary := e.Find(sqlengine.KTemporaryProperty) != nil || isTemporaryName(tableName(table))
	switch {
	case query != nil && (!query.IsA(sqlengine.KQuery) || e.ArgE("with_") != nil || writesTables([]*sqlengine.Expr{query})), query == nil && e.ArgE("clone") != nil,
		query == nil && (!e.This().IsA(sqlengine.KSchema) || len(e.FindAllList(sqlengine.KTable)) > 1):
		if temporary {
			s.makeTemporary(table)
		}
		s.other(e, under, maybe)
		return
	case query != nil:
		query = query.Copy()
		e.Set("expression", nil)
	}
	shell := e.Copy()
	shell.Set("this", nil)
	for _, key := range []string{"exists", "replace", "refresh"} {
		shell.Set(key, nil)
	}
	step := s.newStep(stepDefine, shell, query, under, maybe)
	if query != nil {
		step.kind, step.columns = stepReplace, columns
		if step.has = columns; columns == nil {
			step.has = selectedNames(query, s.d)
		} else {
			typed := &scriptStep{}
			s.define(typed, e.This())
			step.text += fmt.Sprint(typed.defined) + typed.text
		}
	} else {
		s.define(step, e.This())
	}
	// What the new table's name meant until now is another table.
	if temporary {
		s.makeTemporary(table)
	}
	if cell := tableName(table); e.ArgB("exists") && !s.dropped[cell] && (!s.isTemp[cell] || len(s.steps[cell]) > 0) {
		step.maybe = true
		step.text += " IF NOT EXISTS" // without it, the statement replaces the table or fails
	}
	if s.write(table, step) && kind == "VIEW" {
		s.views[tableName(table)] = maps.Clone(step.reads)
		maps.DeleteFunc(s.views[tableName(table)], func(cell string, _ int) bool { return !isTableCell(cell) })
	}
}

// selectedNames returns the names of a query's columns, or nil if its SELECT list does not tell them.
func selectedNames(query *sqlengine.Expr, d *sqlengine.Dialect) (names []string) {
	for query.IsA(sqlengine.KSetOperation) {
		if query.ArgB("by_name") {
			return nil
		}
		query = query.This().UnnestSubqueryOrParen()
	}
	if !query.IsA(sqlengine.KSelect) || query.KindText() != "" {
		return nil
	}
	for _, item := range query.Selects() {
		var id *sqlengine.Expr
		switch {
		case item.IsA(sqlengine.KAlias):
			id = item.ArgE("alias")
		case item.IsA(sqlengine.KColumn):
			id = item.This()
		}
		if !id.IsA(sqlengine.KIdentifier) {
			return nil
		}
		name := d.NormalizeIdentifier(id.Copy()).Name()
		if slices.Contains(names, name) {
			return nil
		}
		names = append(names, name)
	}
	return names
}

// writesSomething matches the words of a function that could not be read and may do more than return something.
var writesSomething = regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|CREATE|DROP|ALTER|EXECUTE|PERFORM|CALL|COPY)\b`)

func routineName(e *sqlengine.Expr) string {
	if this := e.This(); this.This() != nil && this.This().Name() != "" {
		return this.This().Name()
	}
	return e.This().Name()
}

func (s *script) procedure(e *sqlengine.Expr, under []string, maybe bool) {
	signature := e.Copy()
	signature.Set("expression", nil)
	for _, key := range []string{"replace", "begin"} {
		signature.Set(key, nil)
	}
	signature.Set("this", nil)
	step := s.newStep(stepOther, signature, nil, under, maybe)
	s.add(settingsCell, step)
	for _, parameter := range e.This().Expressions() {
		name := parameter.Name()
		if p := parameter.Find(sqlengine.KParameter); p != nil {
			name = parameterName(p)
		}
		step := s.newStep(stepOther, parameter, nil, under, false)
		step.typed = s.typeText(parameter)
		s.add(variableCell+strings.ToLower(name), step)
	}
	body := routineBody(e, s.d)
	s.checkSpelling(body)
	if body == nil {
		s.hide("the routine " + routineName(e) + ", whose body could not be read")
		return
	}
	for _, statement := range body {
		s.statement(statement, under, maybe)
	}
}

// packaged follows each routine of an Oracle package. Nothing says which of them run, or in which order.
func (s *script) packaged(e *sqlengine.Expr, under []string) {
	var routines []*sqlengine.Expr
	for _, item := range e.Expressions() {
		if item.IsA(sqlengine.KCreate) {
			s.local[strings.ToLower(routineName(item))] = item
			s.local[strings.ToLower(e.This().Name()+"."+routineName(item))] = item
			routines = append(routines, item)
			continue
		}
		s.declare(item, under, false)
		for _, name := range childExprs(item.Arg("this")) {
			s.shared[variableCell+strings.ToLower(name.Name())] = true
		}
	}
	s.statement(e.ArgE("expression"), under, true)
	for _, routine := range routines {
		if routine.KindText() == functionKind && !writesTables(routineBody(routine, s.d)) {
			s.create(routine.Copy(), under, false)
			continue
		}
		s.stops = false
		restore := s.versions(append(routine.This().Expressions(), childExprs(routine.ArgE("expression").Arg("declare"))...))
		s.procedure(routine.Copy(), append(slices.Clone(under), inHandler+" "+routineName(routine)), true)
		s.restore(restore)
	}
}

// versions returns the variables among the declared ones that hide one that exists, with its current version.
func (s *script) versions(declared []*sqlengine.Expr) map[string]int {
	out := map[string]int{}
	for _, item := range declared {
		for _, name := range append(childExprs(item.Arg("this")), item) {
			cell := variableCell + strings.ToLower(name.Name())
			if n := len(s.steps[cell]); n > 0 {
				out[cell] = n
			}
		}
	}
	return out
}

// restore ends the scope of the variables that hid these.
func (s *script) restore(versions map[string]int) {
	for _, cell := range slices.Sorted(maps.Keys(versions)) {
		if len(s.steps[cell]) > versions[cell] {
			s.steps[cell] = append(s.steps[cell], &scriptStep{kind: stepRestore, version: versions[cell], reads: map[string]int{}})
		}
	}
}

// maxCallDepth bounds how deep calls between the routines of a script are followed.
const maxCallDepth = 8

// execute follows an EXEC, CALL or EXECUTE IMMEDIATE when the script says what it runs.
func (s *script) execute(e *sqlengine.Expr, under []string, maybe bool) {
	what := e.This()
	if routine := s.local[strings.ToLower(what.Name())]; routine != nil && e.ArgB("procedure") && s.calls < maxCallDepth {
		s.calls++
		defer func() { s.calls-- }()
		s.call(routine, e.Expressions(), under, maybe)
		return
	}
	code := what
	if e.IsA(sqlengine.KExecuteSql) {
		if len(e.Expressions()) == 1 {
			code = e.Expressions()[0]
		}
	}
	if code.IsA(sqlengine.KParen) {
		code = code.This()
	}
	if s.d.Is("tsql") && code.IsA(sqlengine.KLiteral, sqlengine.KNational) {
		if trees, err := parseScript(code.Name(), s.d); err == nil {
			for _, tree := range trees {
				if tree.Find(sqlengine.KTemporaryProperty) != nil || tree.Find(sqlengine.KDeclare) != nil {
					s.hide("dynamic SQL with a scope of its own")
				}
				s.statement(tree, under, maybe)
			}
			return
		}
	}
	text := (&rowExplainer{d: s.d}).text(e)
	if what.IsA(sqlengine.KLiteral) && !s.d.Is("tsql") { // as the reader of procedures leaves it
		if text = "EXECUTE " + what.Name(); e.ArgB("procedure") {
			text = what.Name() + "()"
		}
	}
	s.hide(text)
}

// call follows the call of a routine that the script defines.
func (s *script) call(routine *sqlengine.Expr, arguments []*sqlengine.Expr, under []string, maybe bool) {
	parameters := routine.This().Expressions()
	values := make([]*sqlengine.Expr, len(parameters))
	for i, argument := range arguments {
		if argument.IsA(sqlengine.KKwarg, sqlengine.KPropertyEQ) {
			i = slices.IndexFunc(parameters, func(p *sqlengine.Expr) bool { return strings.EqualFold(p.Name(), argument.This().Name()) })
			argument = argument.Expression()
		}
		if i < 0 || i >= len(parameters) {
			s.hide(routineName(routine) + "(), with arguments that it does not have")
			return
		}
		values[i] = argument
	}
	restore := s.versions(parameters)
	// The arguments use the variables of the caller, so all are read before the first is set.
	var set []*scriptStep
	for i, p := range parameters {
		if values[i] == nil {
			values[i] = p.ArgE("default")
		}
		step := s.newStep(stepOther, nil, valueQuery(values[i]), under, false)
		step.typed = s.typeText(p)
		set = append(set, step)
	}
	for i, p := range parameters {
		s.add(variableCell+strings.ToLower(p.Name()), set[i])
	}
	s.statement(routine.ArgE("expression").Copy(), under, maybe)
	var results []*scriptStep
	var targets []string
	for i, p := range parameters {
		if kind := p.Text("kind"); values[i].IsA(sqlengine.KColumn) && slices.Contains(strings.Fields(kind+" "+p.ArgE("kind").Name()), "OUT") {
			value := sqlengine.New(sqlengine.KColumn, "this", sqlengine.ToIdentifier(p.Name(), nil))
			results = append(results, s.newStep(stepOther, nil, valueQuery(value), under, true))
			targets = append(targets, variableCell+strings.ToLower(values[i].Parts()[0].Name()))
		}
	}
	s.restore(restore)
	for i, step := range results {
		s.add(targets[i], step)
	}
}

// insertPerRow returns the INSERT ... SELECT that does the same as a loop over a query that only inserts one row at
// a time, or nil if e is another loop.
func (s *script) insertPerRow(e *sqlengine.Expr) *sqlengine.Expr {
	source := e.ArgE("start").UnnestSubqueryOrParen()
	body := slices.DeleteFunc(slices.Clone(e.Expression().Expressions()), func(e *sqlengine.Expr) bool {
		return e.IsA(sqlengine.KEndStatement, sqlengine.KCommit)
	})
	if s.d.Name == dialectSnowflake || !source.IsA(sqlengine.KQuery) || len(body) != 1 || !body[0].IsA(sqlengine.KInsert) || strings.Contains(e.Name(), ",") {
		return nil
	}
	insert := body[0].Copy()
	values := insert.ArgE("expression")
	if !values.IsA(sqlengine.KValues) || len(values.Expressions()) != 1 || !onlyArgs(insert, "this", "expression", "hint") || len(values.FindAllList(sqlengine.KQuery)) > 1 {
		return nil
	}
	row := values.Expressions()[0]
	items := []*sqlengine.Expr{row}
	if row.IsA(sqlengine.KTuple) {
		items = row.Expressions()
	}
	alias := sqlengine.New(sqlengine.KTableAlias, "this", sqlengine.ToIdentifier(e.Name(), nil))
	from := sqlengine.New(sqlengine.KFrom, "this", sqlengine.New(sqlengine.KSubquery, "this", source.Copy(), "alias", alias))
	insert.Set("expression", sqlengine.New(sqlengine.KSelect, "expressions", items, "from_", from))
	return insert
}

func (s *script) drop(e *sqlengine.Expr, under []string, maybe bool) {
	switch kind := e.KindText(); kind {
	case "TABLE", "VIEW":
		// A script that goes on to use the table creates it first, so only a drop that is left at the end matters.
		for _, t := range append([]*sqlengine.Expr{e.This()}, childExprs(e.Arg("tables"))...) {
			if !t.IsA(sqlengine.KTable) {
				continue
			}
			cell := tableName(t)
			if !s.isTemp[cell] && !isTemporaryName(cell) {
				step := s.newStep(stepOther, e, nil, under, maybe)
				if step.text = "DROP"; e.ArgB("exists") {
					step.text = dropIfExists
				}
				s.write(t, step)
				s.dropped[cell] = true
			} else if !maybe {
				maps.DeleteFunc(s.temp, func(_, name string) bool { return strings.EqualFold(name, cell) })
			}
		}
	case "PROCEDURE", "PROC", functionKind, "INDEX", "SEQUENCE":
	default:
		s.hide("DROP " + kind)
	}
}

func (s *script) insert(e *sqlengine.Expr, under []string, maybe bool) {
	table, columns := s.target(e.This())
	query := e.ArgE("expression")
	if query != nil {
		query = query.UnnestSubqueryOrParen()
	}
	if query.IsA(sqlengine.KExecute, sqlengine.KExecuteSql) {
		s.write(table, s.newStep(stepOther, nil, nil, under, maybe))
		s.execute(query, under, maybe)
		s.hide("an INSERT of what a procedure returns")
		return
	}
	s.output(e, under, maybe)
	if !onlyArgs(e, "this", "expression", "with_", "by_name", "hint", "overwrite") || writesWithin(e) || !table.IsA(sqlengine.KTable) || query == nil || (e.ArgB("overwrite") && s.d.Name != dialectSnowflake) {
		s.other(e, under, maybe)
		return
	}
	if with := e.ArgE("with_"); with != nil {
		if query.ArgE("with_") != nil || !query.IsA(sqlengine.KQuery) {
			s.other(e, under, maybe)
			return
		}
		e.Set("with_", nil)
		query.Set("with_", with)
	}
	var step *scriptStep
	if query.IsA(sqlengine.KQuery) && !query.IsA(sqlengine.KValues) {
		e.Set("expression", nil)
		query = query.Copy()
		step = s.newStep(stepInsert, nil, query, under, maybe)
		step.columns = columns
		if e.ArgB("by_name") {
			step.columns = selectedNames(query, s.d)
		}
	} else {
		step = s.newStep(stepInsert, query, nil, under, maybe)
		step.columns = columns
	}
	if e.ArgB("overwrite") {
		step.kind = stepReplace
	}
	cell := tableName(table)
	if step.columns == nil && !e.ArgB("by_name") {
		if steps := s.steps[cell]; len(steps) > 0 {
			step.columns = steps[len(steps)-1].has
		}
	}
	s.write(table, step)
}

// deleteUsing turns MySQL's DELETE FROM a, b USING t AS a JOIN u AS b into DELETE a, b FROM t AS a JOIN u AS b.
func deleteUsing(e *sqlengine.Expr) {
	using := childExprs(e.Arg("using"))
	if len(using) != 1 || e.This() == nil || aliased(using[0], e.This()) == e.This() {
		return
	}
	named := []*sqlengine.Expr{e.This()}
	for _, join := range childExprs(e.This().Arg("joins")) {
		named = append(named, join.This())
	}
	e.This().Set("joins", nil)
	e.Set("using", nil)
	e.Set("this", using[0])
	e.Set("tables", named)
}

// aliased returns the table that name stands for in the FROM clause of a statement that writes to an alias.
func aliased(from *sqlengine.Expr, name *sqlengine.Expr) *sqlengine.Expr {
	if from == nil || name.ArgB("db") {
		return name
	}
	for _, t := range from.FindAllList(sqlengine.KTable) {
		called := t.Alias()
		if called == "" {
			called = t.Name()
		}
		if strings.EqualFold(called, name.Name()) && t.FindAncestor(sqlengine.KSubquery) == nil {
			return t
		}
	}
	return name
}

func (s *script) update(e *sqlengine.Expr, under []string, maybe bool) {
	s.output(e, under, maybe)
	table := aliased(e.ArgE("from_"), e.This())
	if !onlyArgs(e, "this", "expressions", "from_", "where", "hint", "options") || writesWithin(e) || !table.IsA(sqlengine.KTable) || (table == e.This() && e.This().ArgB("joins")) {
		s.other(e, under, maybe)
		return
	}
	sets, ok := s.assignments(e.Expressions(), e.This())
	if !ok {
		s.other(e, under, maybe)
		return
	}
	step := s.newStep(stepUpdate, e, nil, under, maybe)
	step.sets = sets
	if step.reads[tableName(e.This())] == 0 && tableName(table) != tableName(e.This()) {
		delete(step.reads, tableName(e.This())) // it is an alias
		delete(s.read, tableName(e.This()))
	}
	s.write(table, step)
}

// assignments returns what each of the given column = value sets.
func (s *script) assignments(items []*sqlengine.Expr, table *sqlengine.Expr) (sets []scriptSet, ok bool) {
	for _, item := range items {
		if !item.IsA(sqlengine.KEQ) {
			return nil, false
		}
		item = sqlengine.NormalizeIdentifiers(item.Copy(), s.d)
		if item.This().IsA(sqlengine.KTuple) { // (a, b) = (SELECT ...)
			for _, column := range item.This().Expressions() {
				if !column.IsA(sqlengine.KColumn) {
					return nil, false
				}
				sets = append(sets, scriptSet{column: column.Name(), text: treeText(item), names: namesIn(item.Expression())})
			}
			continue
		}
		if !item.This().IsA(sqlengine.KColumn) {
			return nil, false
		}
		column, value := item.This(), item.Expression()
		parts := column.Parts()
		// In x.y = 1, x can also be a struct, which then changes.
		if len(parts) > 1 && !strings.EqualFold(parts[len(parts)-2].Name(), table.Name()) && !strings.EqualFold(parts[len(parts)-2].Name(), table.Alias()) {
			for _, part := range parts[:len(parts)-1] {
				sets = append(sets, scriptSet{column: part.Name(), text: treeText(value), names: namesIn(value)})
			}
		}
		sets = append(sets, scriptSet{column: column.Name(), text: treeText(value), names: namesIn(value)})
	}
	return sets, true
}

func (s *script) delete(e *sqlengine.Expr, under []string, maybe bool) {
	s.output(e, under, maybe)
	table := e.This()
	switch named := childExprs(e.Arg("tables")); {
	case len(named) > 1:
		table = nil
	case len(named) == 1 && table == nil: // DELETE t WHERE ...
		table = named[0]
	case len(named) == 1 && strings.EqualFold(named[0].Name(), table.Name()) && table.Alias() == "" && !named[0].ArgB("alias"):
	case len(named) == 1: // DELETE x FROM t AS x
		if table = aliased(table, named[0]); table == named[0] {
			table = nil
		}
	}
	ofCTE := table.IsA(sqlengine.KTable) && readsCTE(table)
	if ofCTE {
		table = tableBehind(e, table)
	}
	if !table.IsA(sqlengine.KTable) || !onlyArgs(e, "this", "tables", "using", "where", "with_", "hint") || writesWithin(e) {
		s.other(e, under, maybe)
		return
	}
	table = table.Copy()
	if e.This() != nil {
		e.Set("tables", nil) // the name of an alias is not a table
	}
	where := e.ArgE("where")
	if e.ArgE("with_") == nil && len(childExprs(e.Arg("using"))) == 0 && !e.This().ArgB("joins") &&
		(where == nil || (where.This().IsA(sqlengine.KBoolean) && where.This().ArgB("this"))) {
		s.write(table, s.newStep(stepEmpty, nil, nil, under, maybe))
		return
	}
	step := s.newStep(stepDelete, e, nil, under, maybe)
	named := slices.DeleteFunc(e.FindAllList(sqlengine.KTable), func(t *sqlengine.Expr) bool { return tableName(t) != tableName(table) })
	step.itself = len(named) > 1 || ofCTE
	s.write(table, step)
}

// tableBehind returns the table whose rows a statement changes when it writes to a CTE, or nil if the CTE does more
// than select rows of one table.
func tableBehind(e, name *sqlengine.Expr) *sqlengine.Expr {
	for range len(e.ArgE("with_").Expressions()) + 1 {
		if !readsCTE(name) {
			return name
		}
		var query *sqlengine.Expr
		for _, cte := range e.ArgE("with_").Expressions() {
			if strings.EqualFold(cte.Alias(), name.Name()) {
				query = cte.This()
			}
		}
		if !query.IsA(sqlengine.KSelect) || query.ArgE("from_") == nil || query.ArgB("joins") || !query.ArgE("from_").This().IsA(sqlengine.KTable) {
			return nil
		}
		name = query.ArgE("from_").This()
	}
	return nil
}

// writesWithin reports whether a part of e, such as a CTE, writes a table itself.
func writesWithin(e *sqlengine.Expr) bool {
	return slices.ContainsFunc(e.FindAllList(sqlengine.KInsert, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KMerge), func(w *sqlengine.Expr) bool {
		return w != e && w.FindAncestor(sqlengine.KWhen) == nil
	})
}

// output takes the OUTPUT INTO or RETURNING INTO of a statement off it, and adds the step that writes there.
func (s *script) output(e *sqlengine.Expr, under []string, maybe bool) {
	returning := e.ArgE("returning")
	if returning == nil {
		return
	}
	if into := returning.ArgE("into"); into != nil {
		step := s.newStep(stepOther, e, nil, under, maybe)
		if table, columns := s.target(into); table.IsA(sqlengine.KTable) {
			if query := deletedRows(e); query != nil {
				step = s.newStep(stepInsert, nil, query, under, maybe)
				if step.columns = columns; columns == nil && len(s.steps[tableName(table)]) > 0 {
					step.columns = s.steps[tableName(table)][len(s.steps[tableName(table)])-1].has
				}
			}
			s.write(table, step)
		} else {
			for name := range namesIn(into) {
				s.setVariable(name, e, nil, under, maybe)
			}
		}
	}
	e.Set("returning", nil)
}

// deletedRows returns the query for the rows that the OUTPUT of a DELETE from one table returns, or nil if e is
// another statement.
func deletedRows(e *sqlengine.Expr) *sqlengine.Expr {
	if !e.IsA(sqlengine.KDelete) || !onlyArgs(e, "this", "where", "returning", "tables", "hint") || !e.This().IsA(sqlengine.KTable) || e.This().ArgB("joins") {
		return nil
	}
	table := e.This()
	if named := childExprs(e.Arg("tables")); len(named) > 1 || len(named) == 1 && !strings.EqualFold(named[0].Name(), table.AliasOrName()) {
		return nil
	}
	query := sqlengine.New(sqlengine.KSelect, "expressions", copies(e.ArgE("returning").Expressions()), "from_", sqlengine.New(sqlengine.KFrom, "this", table.Copy()))
	if where := e.ArgE("where"); where != nil {
		query.Set("where", where.Copy())
	}
	for _, item := range query.Selects() {
		for _, c := range item.FindAllList(sqlengine.KColumn) {
			if of := c.ArgE("table"); of == nil || !strings.EqualFold(of.Name(), "deleted") || c.ArgB("db") || c.IsStar() {
				return nil
			}
			c.Set("table", sqlengine.ToIdentifier(table.AliasOrName(), nil))
		}
	}
	return query
}

func (s *script) merge(e *sqlengine.Expr, under []string, maybe bool) {
	s.output(e, under, maybe)
	if !inlineSource(e) {
		s.other(e, under, maybe)
		return
	}
	source := e.ArgE("using")
	whens := e.ArgE("whens")
	if !e.This().IsA(sqlengine.KTable) || !onlyArgs(e, "this", "using", "on", "whens") || !source.IsA(sqlengine.KTable, sqlengine.KSubquery) || whens == nil {
		s.other(e, under, maybe)
		return
	}
	var sets []scriptSet
	keys := []*sqlengine.Expr{e.ArgE("on")}
	for i, when := range whens.Expressions() {
		if condition := when.ArgE("condition"); condition != nil {
			keys = append(keys, condition)
		}
		action := when.ArgE("then")
		var items []*sqlengine.Expr
		ok := true
		switch {
		case action.IsA(sqlengine.KUpdate):
			items = action.Expressions()
			ok = len(items) > 0
			if where := action.ArgE("where"); where != nil { // Oracle
				keys = append(keys, where)
			}
		case action.IsA(sqlengine.KInsert):
			if where := action.ArgE("where"); where != nil {
				keys = append(keys, where)
			}
			columns, values := childExprs(action.Arg("this")), childExprs(action.Arg("expression"))
			if len(columns) == 1 && columns[0].IsA(sqlengine.KTuple) {
				columns = columns[0].Expressions()
			}
			if len(values) == 1 && values[0].IsA(sqlengine.KTuple) {
				values = values[0].Expressions()
			}
			ok = len(columns) > 0 && len(columns) == len(values)
			for j := range columns {
				if ok {
					items = append(items, sqlengine.New(sqlengine.KEQ, "this", columns[j].Copy(), "expression", values[j].Copy()))
				}
			}
		}
		assigned, known := s.assignments(items, e.This())
		if !ok || !known {
			s.other(e, under, maybe)
			return
		}
		for _, set := range assigned {
			set.text = strconv.Itoa(i) + set.text
			sets = append(sets, set)
		}
	}

	shell := e.Copy()
	var query *sqlengine.Expr
	if source.IsA(sqlengine.KSubquery) {
		query = source.UnnestSubqueryOrParen()
		if !query.IsA(sqlengine.KQuery) || !onlyArgs(source, "this", "alias") {
			s.other(e, under, maybe)
			return
		}
		query = query.Copy()
		shell.ArgE("using").Set("this", sqlengine.LiteralString("query"))
	}
	step := s.newStep(stepMerge, shell, query, under, maybe)
	if query == nil {
		step.source = tableName(source)
	}
	step.sets = sets
	step.keys = map[string]bool{}
	for _, key := range keys {
		if key != nil {
			maps.Copy(step.keys, namesIn(key))
		}
	}
	// A name for a whole row of the source reads every column.
	for name := range step.names {
		if alias := source.Alias(); alias != "" && strings.EqualFold(alias, name) {
			for _, c := range shell.FindAllList(sqlengine.KColumn) {
				step.star = step.star || strings.EqualFold(c.Name(), alias)
			}
		}
	}
	// The assigned values are compared one by one.
	masked := sqlengine.NormalizeIdentifiers(shell.Copy(), s.d)
	for _, when := range masked.ArgE("whens").Expressions() {
		action := when.ArgE("then")
		where := action.ArgE("where")
		if where != nil {
			where = where.Copy()
		}
		action.Replace(sqlengine.New(sqlengine.KTuple, "expressions", []*sqlengine.Expr{sqlengine.LiteralString(action.Kind().Name() + action.Name()), where}))
	}
	step.text = treeText(masked)
	s.write(e.This(), step)
}

// inlineSource moves the CTEs of a MERGE into the query it reads. It returns false if another part uses them too.
func inlineSource(e *sqlengine.Expr) bool {
	with, source := e.ArgE("with_"), e.ArgE("using")
	if with == nil {
		return true
	}
	var query, alias *sqlengine.Expr
	switch {
	case source.IsA(sqlengine.KTable) && readsCTE(source) && onlyArgs(source, "this", "alias", "hints"):
		from := sqlengine.New(sqlengine.KFrom, "this", sqlengine.New(sqlengine.KTable, "this", source.This().Copy()))
		query = sqlengine.New(sqlengine.KSelect, "expressions", []*sqlengine.Expr{sqlengine.New(sqlengine.KStar)}, "from_", from)
		if alias = source.ArgE("alias"); alias == nil {
			alias = sqlengine.New(sqlengine.KTableAlias, "this", source.This().Copy())
		}
	case source.IsA(sqlengine.KSubquery) && onlyArgs(source, "this", "alias") && source.This().IsA(sqlengine.KQuery) && source.This().ArgE("with_") == nil:
		query, alias = source.This().Copy(), source.ArgE("alias")
	default:
		return false
	}
	rest := e.Copy()
	rest.Set("using", nil)
	rest.Set("with_", nil)
	names := map[string]bool{}
	for _, cte := range with.Expressions() {
		names[strings.ToLower(cte.Alias())] = true
	}
	for _, t := range rest.FindAllList(sqlengine.KTable) {
		if !t.ArgB("db") && names[strings.ToLower(t.Name())] {
			return false
		}
	}
	query.Set("with_", with.Copy())
	e.Set("with_", nil)
	e.Set("using", sqlengine.New(sqlengine.KSubquery, "this", query, "alias", alias.Copy()))
	return true
}

func (s *script) query(e *sqlengine.Expr, under []string, maybe bool) {
	into := e.ArgE("into")
	assigns := slices.DeleteFunc(slices.Clone(e.Selects()), func(item *sqlengine.Expr) bool {
		return !item.IsA(sqlengine.KEQ, sqlengine.KPropertyEQ) || !item.This().IsA(sqlengine.KParameter)
	})
	calls := e.IsA(sqlengine.KSelect) && e.ArgE("from_") == nil && slices.ContainsFunc(e.Selects(), func(item *sqlengine.Expr) bool {
		return item.IsA(sqlengine.KAnonymous) || (item.IsA(sqlengine.KDot) && item.Find(sqlengine.KAnonymous) != nil)
	})
	if writesWithin(e) {
		s.other(e, under, maybe)
		s.add(resultCell, s.newStep(stepOther, e, nil, under, maybe))
		return
	}
	switch {
	case into != nil && into.This().IsA(sqlengine.KTable):
		e.Set("into", nil)
		step := s.newStep(stepReplace, nil, e.Copy(), under, maybe)
		step.has = selectedNames(e, s.d)
		if into.ArgB("temporary") {
			s.makeTemporary(into.This())
		}
		s.write(into.This(), step)
	case into != nil:
		maybe = maybe || slices.Contains([]string{"mysql", "doris", "starrocks"}, s.d.Name) // without a row, the variable keeps its value
		if targets := into.Expressions(); len(targets) > 1 && len(targets) == len(e.Selects()) && !readsStar(e) {
			e.Set("into", nil)
			steps := map[string]*scriptStep{}
			for i, target := range targets {
				query := e.Copy()
				query.Set("expressions", []*sqlengine.Expr{sqlengine.AliasExpr(e.Selects()[i].Unalias().Copy(), sqlengine.ToIdentifier("value", nil), nil, false)})
				for name := range namesIn(target) {
					steps[name] = s.newStep(stepOther, nil, query, under, maybe)
				}
			}
			for _, name := range slices.Sorted(maps.Keys(steps)) {
				s.add(variableCell+name, steps[name])
			}
			return
		}
		names := slices.Sorted(maps.Keys(namesIn(into)))
		var query *sqlengine.Expr
		if len(names) == 1 && len(e.Selects()) == 1 {
			query = e.Copy()
			query.Set("into", nil)
			e = nil
		}
		for _, name := range names {
			s.setVariable(name, e, query, under, maybe)
		}
		if len(names) == 0 {
			s.hide("SELECT INTO")
		}
	case len(assigns) > 0:
		for i, item := range assigns {
			if len(assigns) > 1 && len(assigns) != len(e.Selects()) {
				s.setVariable(parameterName(item.This()), e, nil, under, maybe)
				continue
			}
			query := e.Copy()
			value := query.Selects()[i].Expression().Copy()
			query.Set("expressions", []*sqlengine.Expr{sqlengine.AliasExpr(value, sqlengine.ToIdentifier("value", nil), nil, false)})
			s.setVariable(parameterName(item.This()), nil, query, under, true) // it keeps its value when there is no row
		}
	case calls && slices.Contains([]string{"postgres", "redshift", "vertica"}, s.d.Name) && callsUnknownFunction(e):
		s.hide("SELECT " + e.Selects()[0].Name() + "()")
	default:
		s.add(resultCell, s.newStep(stepReplace, nil, e.Copy(), under, maybe))
	}
}

// other handles a statement that is only compared as a whole. It is taken to write every table it names.
func (s *script) other(e *sqlengine.Expr, under []string, maybe bool) {
	for _, command := range e.FindAllList(sqlengine.KCommand, sqlengine.KExecute) {
		if word := strings.ToUpper(command.Name()); !slices.Contains(harmlessCommands, word) && !slices.Contains(stopCommands, word) {
			s.hide((&rowExplainer{d: s.d}).text(command))
		}
	}
	if e.IsA(sqlengine.KWhileBlock, sqlengine.KLoopBlock, sqlengine.KRepeatBlock, sqlengine.KForIn, sqlengine.KCaseStatement) &&
		(e.Find(sqlengine.KTemporaryProperty, sqlengine.KRollback) != nil) {
		s.hide("a loop or CASE that creates temporary tables or rolls back")
	}
	// The targets of the statements within it. A target may be an alias, which is not a table.
	targets := map[*sqlengine.Expr][]*sqlengine.Expr{}
	aliases := map[*sqlengine.Expr]bool{}
	for _, w := range e.FindAllList(sqlengine.KInsert, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KMerge, sqlengine.KCreate, sqlengine.KAlter, sqlengine.KDrop) {
		from := w.This()
		if w.IsA(sqlengine.KUpdate) {
			from = w.ArgE("from_")
		}
		for _, target := range append([]*sqlengine.Expr{w.This()}, childExprs(w.Arg("tables"))...) {
			if t := target; w.IsA(sqlengine.KUpdate, sqlengine.KDelete) && t.IsA(sqlengine.KTable) {
				target = aliased(from, t)
				aliases[t] = tableName(target) != tableName(t)
			}
			targets[w] = append(targets[w], target)
		}
		// UPDATE a JOIN b SET b.x = 1, or DELETE FROM (SELECT ... FROM a)
		if w.IsA(sqlengine.KUpdate) && w.This() != nil || w.This().IsA(sqlengine.KSubquery) {
			for _, t := range w.This().FindAllList(sqlengine.KTable) {
				if !aliases[t] {
					targets[w] = append(targets[w], t)
				}
			}
		}
		if returning := w.ArgE("returning"); returning != nil {
			targets[w] = append(targets[w], returning.ArgE("into"))
		}
	}
	var tables []*sqlengine.Expr
	seen := map[string]bool{}
	for _, t := range e.FindAllList(sqlengine.KTable) {
		if !aliases[t] && t.This().IsA(sqlengine.KIdentifier) && !readsCTE(t) && !seen[tableName(t)] {
			seen[tableName(t)] = true
			tables = append(tables, t)
		}
	}
	step := s.newStep(stepOther, e, nil, under, maybe)
	for t, is := range aliases {
		if name := tableName(t); is && !seen[name] && step.reads[name] == 0 {
			delete(step.reads, name)
			delete(s.read, name)
		}
	}
	// It may have read any of the tables before or after writing it.
	written := map[string]bool{}
	for w, targets := range targets {
		for _, target := range targets {
			t, _ := s.target(target)
			if !t.IsA(sqlengine.KTable) {
				continue
			}
			written[tableName(t)] = true
			if with := w.ArgE("with_"); with != nil && readsCTE(t) { // the rows of the tables that the CTE reads
				for _, behind := range with.FindAllList(sqlengine.KTable) {
					written[tableName(behind)] = true
				}
			}
		}
	}
	for _, w := range e.FindAllList(sqlengine.KTruncateTable, sqlengine.KInto, sqlengine.KAlterRename, sqlengine.KSwapTable) {
		for _, t := range w.FindAllList(sqlengine.KTable) {
			written[tableName(t)] = true
		}
	}
	for _, t := range tables {
		if e.IsA(sqlengine.KUpdate) || written[tableName(t)] {
			s.write(t, step.clone())
		}
	}
	variables := map[string]bool{}
	for _, set := range e.FindAllList(sqlengine.KSetItem, sqlengine.KPropertyEQ, sqlengine.KDeclareItem, sqlengine.KInto, sqlengine.KEQ) {
		maps.Copy(variables, namesIn(set))
		for _, id := range set.FindAllList(sqlengine.KIdentifier) {
			variables[strings.ToLower(id.Name())] = true
		}
	}
	for name := range variables {
		if len(s.steps[variableCell+name]) > 0 {
			set := step.clone()
			set.maybe = true
			s.add(variableCell+name, set)
		}
	}
	stops := e.Find(sqlengine.KReturn) != nil || slices.ContainsFunc(e.FindAllList(sqlengine.KCommand), func(c *sqlengine.Expr) bool {
		return slices.Contains(stopCommands, strings.ToUpper(c.Name()))
	})
	if stops && !slices.Contains(under, inHandler) {
		wrote := step.clone()
		wrote.maybe = true
		s.add(settingsCell, wrote)
		s.stops = true
	}
}

func (st *scriptStep) clone() *scriptStep {
	out := *st
	return &out
}
