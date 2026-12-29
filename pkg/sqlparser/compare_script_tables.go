package sqlparser

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// scriptComparer compares the versions that two scripts make of each cell.
type scriptComparer struct {
	old, new  *script
	d         *sqlengine.Dialect
	tables    KnownTables
	upstreams map[string]*QueryComparison
	done      map[string]*QueryComparison
}

// maxScriptPasses bounds how often a script is compared again because a table it reads is one that it writes.
const maxScriptPasses = 5

func compareScripts(before, after *script, d *sqlengine.Dialect, tables KnownTables, upstreams map[string]*QueryComparison) *ScriptComparison {
	names := map[string]string{}
	for _, s := range []*script{before, after} {
		for _, name := range s.outliving() {
			names[strings.ToLower(name)] = name
		}
	}
	out := &ScriptComparison{Tables: map[string]*QueryComparison{}}
	for _, s := range []*script{before, after} {
		if s.blocked != "" {
			unknown := unknownBecause("%s", s.blocked)
			for _, name := range names {
				out.Tables[name] = unknown
			}
			if len(before.steps[resultCell])+len(after.steps[resultCell]) > 0 || len(names) == 0 {
				out.Result = unknown
			}
			return out
		}
	}

	// What an earlier run left in a table was written by the same statements.
	upstreams = maps.Clone(upstreams)
	if upstreams == nil {
		upstreams = map[string]*QueryComparison{}
	}
	left := map[string]*QueryComparison{}
	for pass := 0; ; pass++ {
		c := &scriptComparer{old: before, new: after, d: d, tables: tables, upstreams: maps.Clone(upstreams), done: map[string]*QueryComparison{}}
		for name, change := range left {
			c.upstreams[name] = change
		}
		settled := true
		for cell, name := range names {
			result := c.table(cell)
			if pass >= maxScriptPasses {
				result = unknownBecause("it keeps changing with its own earlier contents")
			}
			out.Tables[name] = result
			if result.Verdict != QueryEquivalent && !reflect.DeepEqual(left[name], result) {
				left[name], settled = result, false
			}
		}
		for _, s := range []*script{before, after} {
			for cell := range s.shared {
				if c.at(cell, len(before.steps[cell]), len(after.steps[cell])).Verdict != QueryEquivalent {
					// Another routine may read it before or after it changes.
					before.block("the package variable " + strings.TrimPrefix(cell, variableCell) + " changed")
					return compareScripts(before, after, d, tables, upstreams)
				}
			}
		}
		if len(names) == 0 && len(before.steps[resultCell])+len(after.steps[resultCell]) == 0 && !c.sameDefinitions() {
			out.Result = unknownBecause("it only defines something, which changed")
		}
		if i, j := len(before.steps[resultCell]), len(after.steps[resultCell]); i > 0 && j > 0 {
			out.Result = c.at(resultCell, i, j)
		} else if i+j > 0 {
			out.Result = unknownBecause("only one version ends with a query")
		}
		if settled || pass >= maxScriptPasses {
			return out
		}
	}
}

// sameDefinitions reports whether the functions, variables and settings of scripts that write no table are the same.
func (c *scriptComparer) sameDefinitions() bool {
	for _, s := range []*script{c.old, c.new} {
		for cell := range s.steps {
			if c.at(cell, len(c.old.steps[cell]), len(c.new.steps[cell])).Verdict != QueryEquivalent {
				return false
			}
		}
	}
	return true
}

// table compares what the scripts leave in a table.
func (c *scriptComparer) table(cell string) *QueryComparison {
	i, j := len(c.old.steps[cell]), len(c.new.steps[cell])
	if i == 0 || j == 0 {
		return unknownBecause("only one version writes it")
	}
	if c.old.isTemp[cell] || c.new.isTemp[cell] {
		return unknownBecause("it is a temporary table in one version")
	}
	parts := strings.Split(cell, ".")
	for i, part := range parts {
		key := spellingKey(part, len(parts)-i)
		if before, after := c.old.spelled[key], c.new.spelled[key]; before != after && before != "" && after != "" {
			return unknownBecause("its name changed from %s to %s, which can be another table", before, after)
		}
	}
	if c.old.dropped[cell] != c.new.dropped[cell] {
		return unknownBecause("only one version leaves it dropped")
	}
	out := c.at(cell, i, j)
	if out.RowsOnly != "" && (!c.old.steps[cell][i-1].fresh || !c.new.steps[cell][j-1].fresh) {
		// The rows that earlier runs wrote stay, whatever is written now.
		copied := *out
		copied.RowsOnly, copied.Changed = "", nil
		return &copied
	}
	return out
}

// at compares version i of a cell in the old script with version j in the new one. Version 0 is what the cell
// holds before the script.
func (c *scriptComparer) at(cell string, i, j int) *QueryComparison {
	i, j = c.old.restored(cell, i), c.new.restored(cell, j)
	key := fmt.Sprint(i, " ", j, " ", cell)
	if out := c.done[key]; out != nil {
		return out
	}
	out := c.compare(cell, i, j)
	c.done[key] = out
	return out
}

// restored returns the version that holds the same as version n of a cell.
func (s *script) restored(cell string, n int) int {
	for n > 0 && n <= len(s.steps[cell]) && s.steps[cell][n-1].kind == stepRestore {
		n = s.steps[cell][n-1].version
	}
	return n
}

func (c *scriptComparer) compare(cell string, i, j int) *QueryComparison {
	oldSteps, newSteps := c.old.steps[cell], c.new.steps[cell]
	switch {
	case i > len(oldSteps) || j > len(newSteps):
		return unknownBecause("only one version writes it")
	case i == 0 && j == 0:
		if isTableCell(cell) {
			_, change := c.before(cell)
			return change
		}
		return &QueryComparison{Verdict: QueryEquivalent}
	}
	out := unknownBecause("another number of statements writes it")
	if i > 0 && j > 0 {
		out = c.pair(cell, i, j)
	}
	if i == j || !isTableCell(cell) {
		return out
	}
	// One version may have a statement more than the other.
	if i > 0 && i >= j {
		if extra := c.extra(cell, oldSteps[i-1], i-1, j, RowsOnlyRemoved); extra != nil && betterThan(extra, out) {
			out = extra
		}
	}
	if j > 0 && j >= i {
		if extra := c.extra(cell, newSteps[j-1], i, j-1, RowsOnlyAdded); extra != nil && betterThan(extra, out) {
			out = extra
		}
	}
	return out
}

func betterThan(a, b *QueryComparison) bool {
	if a.Verdict == QueryUnknown || b.Verdict == QueryUnknown {
		return b.Verdict == QueryUnknown && a.Verdict != QueryUnknown
	}
	if b.Verdict == QueryEquivalent || a.Verdict == QueryEquivalent {
		return b.Verdict != QueryEquivalent
	}
	return a.tellsMoreThan(b) || (!b.tellsMoreThan(a) && a.RowsExplained && (!b.RowsExplained || len(a.RowChanges) < len(b.RowChanges)))
}

// extra compares versions i and j of a table when one side then runs step as well.
func (c *scriptComparer) extra(cell string, step *scriptStep, i, j int, direction RowDirection) *QueryComparison {
	verb := "added"
	if direction == RowsOnlyRemoved {
		verb = "removed"
	}
	var effect *QueryComparison
	switch step.kind { //nolint:exhaustive // the rest can do more
	case stepInsert:
		effect = &QueryComparison{
			Verdict: QueryChanged, RowsChanged: true, RowsOnly: direction, RowsExplained: true,
			RowChanges: []RowChange{{Kind: "source", Detail: verb + " an INSERT into " + c.shown(cell)}},
		}
	case stepUpdate:
		effect = &QueryComparison{Verdict: QueryChanged}
		for _, set := range step.sets {
			effect.Changed = append(effect.Changed, set.column)
		}
	default:
		return nil
	}
	prior := c.at(cell, i, j)
	if prior.Verdict == QueryUnknown {
		return nil
	}
	return c.together(cell, prior, effect, step, step)
}

func (c *scriptComparer) shown(cell string) string {
	if name := c.new.shown[cell]; name != "" {
		return name
	}
	return c.old.shown[cell]
}

// before returns what differs in a table before the script runs, and the name it is known under.
func (c *scriptComparer) before(cell string) (string, *QueryComparison) {
	var out *QueryComparison
	name := c.shown(cell)
	for _, upstream := range slices.Sorted(maps.Keys(c.upstreams)) {
		change := c.upstreams[upstream]
		if !SameTable(cell, upstream) || c.new.isTemp[cell] || c.old.isTemp[cell] || change.Verdict == QueryEquivalent {
			continue
		}
		if out != nil {
			return c.shown(cell), rowsBecause("several assets that write %s changed", c.shown(cell))
		}
		name, out = upstream, change
	}
	if out == nil {
		out = &QueryComparison{Verdict: QueryEquivalent}
	}
	return name, out
}

// namesCell reports whether a step uses the variable or function of a cell that its script does not write.
func (st *scriptStep) namesCell(cell string) bool {
	for _, kind := range []string{variableCell, functionCell} {
		name, ok := strings.CutPrefix(cell, kind)
		if !ok {
			continue
		}
		if st.names[name] || namesIn(st.query)[name] {
			return true
		}
		return st.query != nil && slices.ContainsFunc(st.query.FindAllList(sqlengine.KAnonymous), func(call *sqlengine.Expr) bool {
			return strings.EqualFold(call.Name(), name)
		})
	}
	return false
}

// changes returns what differs in the tables, variables and functions that both steps read. The first is by the name
// the queries read it under.
func (c *scriptComparer) changes(before, after *scriptStep, except string) (tables map[string]*QueryComparison, names []string, settings bool) {
	tables = map[string]*QueryComparison{}
	reads := maps.Clone(after.reads)
	maps.Copy(reads, before.reads)
	for cell := range reads {
		i, inOld := before.reads[cell]
		j, inNew := after.reads[cell]
		if cell == except || (!inOld && !before.namesCell(cell)) || (!inNew && !after.namesCell(cell)) {
			continue
		}
		change := c.at(cell, i, j)
		if change.Verdict == QueryEquivalent {
			continue
		}
		switch {
		case isTableCell(cell):
			name := c.shown(cell)
			if i == 0 && j == 0 {
				name, _ = c.before(cell)
			}
			tables[name] = change
		case strings.HasPrefix(cell, variableCell):
			names = append(names, strings.TrimPrefix(cell, variableCell))
		default:
			settings = true
		}
	}
	slices.Sort(names)
	return tables, names, settings
}

// sameConditions reports whether both steps run in the same cases.
func (c *scriptComparer) sameConditions(before, after *scriptStep) bool {
	if !slices.Equal(before.under, after.under) {
		return false
	}
	for _, key := range before.under {
		if strings.HasPrefix(key, inHandler) {
			continue
		}
		parts := strings.Split(strings.TrimPrefix(key, conditionCell), "\x00")
		n, err := strconv.Atoi(parts[len(parts)-2])
		if err != nil || c.at(conditionCell+strings.Join(parts[:len(parts)-2], "\x00"), n, n).Verdict != QueryEquivalent {
			return false
		}
	}
	return true
}

// pair compares the cell after step i of the old script and step j of the new one, taking them for the same write.
func (c *scriptComparer) pair(cell string, i, j int) *QueryComparison {
	before, after := c.old.steps[cell][i-1], c.new.steps[cell][j-1]
	if !c.sameConditions(before, after) {
		return unknownBecause("it is written under a condition that may change")
	}
	if cell != settingsCell && c.at(settingsCell, before.reads[settingsCell], after.reads[settingsCell]).Verdict != QueryEquivalent {
		return unknownBecause("a setting changed, or a condition that can end the script before it is written")
	}
	if before.kind != after.kind {
		return unknownBecause("it is written by %s in one version, and by %s in the other", before.kind, after.kind)
	}
	if before.kind == stepCount {
		if !c.sameCount(before, after) {
			return unknownBecause("it changed")
		}
		if !before.maybe && !after.maybe {
			return &QueryComparison{Verdict: QueryEquivalent}
		}
		return c.at(cell, i-1, j-1)
	}
	if !isTableCell(cell) && before.kind == stepOther {
		tables, names, settings := c.changes(before, after, cell)
		same := before.text == after.text && before.maybe == after.maybe && !settings && (before.query == nil) == (after.query == nil)
		if same && before.query != nil {
			// The order of the rows decides which one the variable gets.
			same = treeText(before.query.ArgE("order")) == treeText(after.query.ArgE("order")) && c.query(before, after).Verdict == QueryEquivalent
		} else if len(tables)+len(names) > 0 {
			same = false
		}
		if !same || before.typed != after.typed {
			return unknownBecause("it changed")
		}
		if before.typed == inferredType && (before.typedAt < i || after.typedAt < j) && c.at(cell, before.typedAt, after.typedAt).Verdict != QueryEquivalent {
			return unknownBecause("its first value, which decides its type, changed")
		}
		if !before.maybe && cell != settingsCell {
			return &QueryComparison{Verdict: QueryEquivalent}
		}
		return c.at(cell, i-1, j-1) // it can still hold what it held before
	}

	var out *QueryComparison
	switch before.kind {
	case stepReplace:
		out = c.query(before, after)
		if before.text != after.text {
			out = unknownBecause("the statement around its query changed")
		} else if before.columns != nil || after.columns != nil {
			out = c.mapColumns(out, before, after)
		}
	case stepDefine:
		out = defined(before, after)
	case stepEmpty:
		out = &QueryComparison{Verdict: QueryEquivalent}
		if prior := c.at(cell, i-1, j-1); prior.Verdict == QueryUnknown || len(prior.Added)+len(prior.Removed) > 0 || (prior.Verdict != QueryEquivalent && after.fresh && c.new.isTemp[cell]) {
			return prior // its columns may differ
		}
	case stepInsert, stepUpdate, stepDelete, stepMerge, stepOther, stepCount, stepRestore:
	}
	if out != nil && !before.maybe && !after.maybe {
		return withColumns(out, before, after, cell)
	}
	prior := c.at(cell, i-1, j-1)
	if prior.Verdict == QueryUnknown {
		return prior
	}
	if out = c.effect(before, after, prior, cell, out); out.Verdict == QueryUnknown || before.kind == stepOther {
		return out
	}
	if prior.RowsOnly != "" && (before.kind == stepMerge || after.itself) {
		// A row that is missing can make a MERGE insert one, or a DELETE keep one.
		copied := *prior
		copied.RowsOnly, copied.Changed = "", nil
		prior = &copied
	}
	return c.together(cell, prior, out, before, after)
}

// effect returns what a write does differently in the two versions, given what already differs in the table. out is
// the answer for the writes that do not depend on that.
func (c *scriptComparer) effect(before, after *scriptStep, prior *QueryComparison, cell string, out *QueryComparison) *QueryComparison {
	switch before.kind {
	case stepInsert:
		out = c.inserted(before, after, cell)
	case stepUpdate:
		out = &QueryComparison{Verdict: QueryEquivalent}
		tables, names, settings := c.changes(before, after, cell)
		if before.text != after.text || len(tables)+len(names) > 0 || settings || touches(prior, after.names, after.star) || prior.RowsChanged {
			out.Verdict = QueryChanged
			for _, set := range slices.Concat(before.sets, after.sets) {
				if !slices.Contains(out.Changed, set.column) {
					out.Changed = append(out.Changed, set.column)
				}
			}
		}
	case stepDelete:
		tables, names, settings := c.changes(before, after, cell)
		out = &QueryComparison{Verdict: QueryEquivalent}
		switch {
		case before.text != after.text:
			out = rowsBecause("another DELETE decides which rows it keeps")
		case len(tables) > 0 && c.deleteReads(after, tables) || len(names) > 0 || settings:
			out = rowsBecause("a DELETE from it uses %s, which changed", strings.Join(append(slices.Sorted(maps.Keys(tables)), names...), ", "))
		case touches(prior, after.names, after.star):
			out = rowsBecause("a DELETE from it uses a column that changes")
		}
	case stepMerge:
		out = c.merged(before, after, prior, cell)
	case stepOther:
		tables, names, settings := c.changes(before, after, cell)
		if before.text != after.text || len(tables)+len(names) > 0 || settings || prior.Verdict != QueryEquivalent {
			return unknownBecause("it is written by a statement that is only compared as a whole, and which may do something else now")
		}
		return &QueryComparison{Verdict: QueryEquivalent}
	case stepReplace, stepDefine, stepEmpty, stepCount, stepRestore:
	}
	return out
}

// sameCount reports whether the statements that the steps stand for wrote the same number of rows.
func (c *scriptComparer) sameCount(before, after *scriptStep) bool {
	if before.of != after.of || before.text != after.text {
		return false
	}
	if c.at(before.of, before.version, after.version).Verdict == QueryUnknown {
		return false
	}
	if !isTableCell(before.of) || before.version == 0 || after.version == 0 {
		change := c.at(before.of, before.version, after.version)
		return change.Verdict == QueryEquivalent || (before.of == resultCell && !change.RowsChanged)
	}
	oldWrite, newWrite := c.old.steps[before.of][before.version-1], c.new.steps[before.of][after.version-1]
	if oldWrite.kind != newWrite.kind || !c.sameConditions(oldWrite, newWrite) {
		return false
	}
	if oldWrite.kind == stepReplace {
		change := c.query(oldWrite, newWrite)
		return !change.RowsChanged && change.Verdict != QueryUnknown
	}
	prior := c.at(before.of, before.version-1, after.version-1)
	if prior.Verdict == QueryUnknown {
		return false
	}
	change := c.effect(oldWrite, newWrite, prior, before.of, &QueryComparison{Verdict: QueryEquivalent})
	if oldWrite.kind == stepInsert {
		return change.Verdict != QueryUnknown && !change.RowsChanged
	}
	return change.Verdict == QueryEquivalent && !prior.RowsChanged
}

// deleteReads reports whether a DELETE depends on what changed in the tables it reads.
func (c *scriptComparer) deleteReads(step *scriptStep, tables map[string]*QueryComparison) bool {
	for _, change := range tables {
		if change.RowsChanged || change.Verdict == QueryUnknown || touches(change, step.names, step.star) {
			return true
		}
	}
	return false
}

// touches reports whether any column that changes is among names.
func touches(change *QueryComparison, names map[string]bool, star bool) bool {
	columns := slices.Concat(change.Changed, change.Added, change.Removed)
	return (star && len(columns) > 0) || slices.ContainsFunc(columns, func(n string) bool {
		return names[strings.ToLower(n)] || strings.HasPrefix(n, otherColumnsPrefix)
	})
}

// query compares the queries of two steps.
func (c *scriptComparer) query(before, after *scriptStep) *QueryComparison {
	if before.query.IsA(sqlengine.KSelect) && len(before.query.Selects()) == 1 && before.query.Selects()[0].Alias() == "value" && before.query.ArgE("from_") == nil {
		// Most values read no table.
		if tables, names, settings := c.changes(before, after, ""); len(tables)+len(names) == 0 && !settings && treeText(before.query) == treeText(after.query) {
			return &QueryComparison{Verdict: QueryEquivalent}
		}
	}
	tables, names, settings := c.changes(before, after, "")
	if settings {
		return unknownBecause("a setting, a function or a condition that it depends on changed")
	}
	oldQuery, newQuery := before.query.Copy(), after.query.Copy()
	if !markVariables(oldQuery, names, valueBefore) || !markVariables(newQuery, names, valueAfter) {
		return rowsBecause("it uses %s, which changed", strings.Join(names, ", "))
	}
	known := KnownTables{Declared: c.tables.Declared}
	for _, t := range c.tables.Complete {
		if !slices.ContainsFunc(slices.Collect(maps.Keys(after.reads)), func(cell string) bool {
			return isTableCell(cell) && after.reads[cell]+before.reads[cell] > 0 && SameTable(cell, t.Name)
		}) {
			known.Complete = append(known.Complete, t)
		}
	}
	for cell, n := range after.reads {
		i, both := before.reads[cell]
		if !isTableCell(cell) || n == 0 || !both || i == 0 {
			continue
		}
		a, b := c.old.steps[cell][i-1].has, c.new.steps[cell][n-1].has
		if len(a) > 0 && slices.Equal(a, b) {
			known.Complete = append(known.Complete, TableColumns{Name: cell, Columns: a})
		}
	}
	out := compareParsed(oldQuery, newQuery, c.d, known, tables)
	if out.Verdict == QueryEquivalent || out.ordered {
		return out
	}
	// A name that is no column of any table can be a variable that stays the same. As a column, it would keep
	// a * from being listed.
	var unchanged []string
	for cell := range after.reads {
		if _, both := before.reads[cell]; both && strings.HasPrefix(cell, variableCell) && !slices.Contains(names, strings.TrimPrefix(cell, variableCell)) {
			unchanged = append(unchanged, strings.TrimPrefix(cell, variableCell))
		}
	}
	if len(unchanged) == 0 {
		return out
	}
	oldQuery, newQuery = before.query.Copy(), after.query.Copy()
	for _, query := range []struct {
		tree    *sqlengine.Expr
		version string
	}{{oldQuery, valueBefore}, {newQuery, valueAfter}} {
		if !markVariables(query.tree, names, query.version) || !markVariables(query.tree, unchanged, unchangedValue) {
			return out
		}
	}
	if again := compareParsed(oldQuery, newQuery, c.d, known, tables); again.ordered || (out.Verdict == QueryUnknown && again.Verdict != QueryUnknown) {
		return again
	}
	return out
}

// markVariables makes every use of the given variables differ between the versions.
func markVariables(query *sqlengine.Expr, names []string, version string) bool {
	if len(names) == 0 {
		return true
	}
	values := map[string]string{}
	for _, name := range names {
		values[name] = version
	}
	for _, p := range query.FindAllList(sqlengine.KParameter, sqlengine.KPlaceholder) {
		if slices.Contains(names, parameterName(p)) {
			p.Replace(newCall(variable, p.Copy(), sqlengine.LiteralString(version)))
		}
	}
	for _, call := range query.FindAllList(sqlengine.KAnonymous) {
		if slices.Contains(names, strings.ToLower(call.Name())) {
			call.Replace(newCall(variable, call.Copy(), sqlengine.LiteralString(version)))
		}
	}
	return attachVariables(query, values)
}

func (c *scriptComparer) inserted(before, after *scriptStep, cell string) *QueryComparison {
	if before.query == nil || after.query == nil {
		tables, names, settings := c.changes(before, after, "")
		if before.text == after.text && slices.Equal(before.columns, after.columns) && len(tables)+len(names) == 0 && !settings && before.query == after.query {
			return &QueryComparison{Verdict: QueryEquivalent}
		}
		return rowsBecause("an INSERT into it has other values")
	}
	if before.columns == nil || after.columns == nil {
		for _, t := range c.tables.Complete {
			if SameTable(cell, t.Name) && !c.old.isTemp[cell] && !c.new.isTemp[cell] {
				before, after = before.clone(), after.clone()
				for _, step := range []*scriptStep{before, after} {
					if step.columns == nil {
						step.columns = t.Columns
					}
				}
				break
			}
		}
	}
	return c.mapColumns(c.query(before, after), before, after)
}

// mapColumns turns what changed in a query's columns into what changes in the columns they are written to.
func (c *scriptComparer) mapColumns(change *QueryComparison, beforeStep, afterStep *scriptStep) *QueryComparison {
	before, after := beforeStep.columns, afterStep.columns
	if change.Verdict == QueryUnknown || (change.Verdict == QueryEquivalent && slices.Equal(before, after)) {
		return change
	}
	out := *change
	out.Changed, out.Added, out.Removed, out.Reordered = nil, nil, nil, false
	oldColumns, newColumns := selectedNames(beforeStep.query, c.d), selectedNames(afterStep.query, c.d)
	if change.ordered && (oldColumns == nil || newColumns == nil) {
		oldColumns, newColumns = change.oldColumns, change.newColumns
	}
	if change.Verdict == QueryEquivalent && len(before) == len(after) && len(before) > 0 {
		oldColumns = nil
		for i := range before {
			oldColumns = append(oldColumns, strconv.Itoa(i))
		}
		newColumns = oldColumns
	} else if len(before) == 0 || len(after) == 0 || len(oldColumns) != len(before) || len(newColumns) != len(after) {
		out.Verdict, out.RowsOnly, out.RowsChanged = QueryChanged, "", true
		if !change.RowsChanged {
			out.Reason = "the SQL does not say which columns an INSERT writes to"
			out.RowsExplained = false
		}
		return &out
	}
	source := func(target string, targets, columns []string) string {
		if i := slices.Index(targets, target); i >= 0 {
			return columns[i]
		}
		return ""
	}
	for _, target := range slices.Concat(before, after) {
		a, b := source(target, before, oldColumns), source(target, after, newColumns)
		if (a != b || slices.Contains(change.Changed, a) || slices.Contains(change.Removed, a)) && !slices.Contains(out.Changed, target) {
			out.Changed = append(out.Changed, target)
		}
	}
	if out.RowsChanged && out.RowsOnly == "" {
		out.Changed = nil
	}
	out.Verdict = QueryChanged
	if !out.RowsChanged && len(out.Changed) == 0 {
		out.Verdict = QueryEquivalent
	}
	return &out
}

func defined(before, after *scriptStep) *QueryComparison {
	if before.text != after.text {
		return unknownBecause("it is created with other settings")
	}
	out := &QueryComparison{Verdict: QueryEquivalent}
	for _, name := range before.has {
		if text, ok := after.defined[name]; !ok {
			out.Removed = append(out.Removed, name)
		} else if text != before.defined[name] {
			out.Changed = append(out.Changed, name)
		}
	}
	for _, name := range after.has {
		if _, ok := before.defined[name]; !ok {
			out.Added = append(out.Added, name)
		}
	}
	if len(out.Changed)+len(out.Added)+len(out.Removed) > 0 {
		out.Verdict = QueryChanged
	} else if !slices.Equal(before.has, after.has) {
		out.Verdict, out.Reordered = QueryChanged, true
	}
	return out
}

func (c *scriptComparer) merged(before, after *scriptStep, prior *QueryComparison, cell string) *QueryComparison {
	source := &QueryComparison{Verdict: QueryEquivalent}
	switch {
	case before.query != nil && after.query != nil:
		source = c.query(before, after)
	case before.query != nil || after.query != nil || before.source != after.source:
		return rowsBecause("a MERGE into it reads something else")
	default:
		tables, _, settings := c.changes(before, after, cell)
		if settings {
			return unknownBecause("a setting, a function or a condition that it depends on changed")
		}
		for name, change := range tables {
			if SameTable(name, before.source) || SameTable(before.source, name) {
				source = change
			} else {
				return rowsBecause("a MERGE into it uses %s, which changed", name)
			}
		}
	}
	switch {
	case source.Verdict == QueryUnknown:
		return source
	case source.RowsChanged:
		out := *source
		out.RowsOnly, out.Changed, out.Added, out.Removed = "", nil, nil, nil
		if out.Reason == "" && len(out.RowChanges) == 0 {
			out.Reason = "a MERGE into it reads other rows"
		}
		return &out
	case before.text != after.text:
		return rowsBecause("another MERGE decides which rows it changes")
	}
	// Tables that the conditions read are not part of the source.
	_, variables, _ := c.changes(before, after, cell)
	changed := &QueryComparison{Changed: slices.Concat(source.Changed, source.Added, source.Removed, prior.Changed, prior.Added, prior.Removed, variables)}
	if touches(changed, after.keys, after.star) {
		return rowsBecause("a MERGE into it uses a column that changes to decide which rows to write")
	}
	out := &QueryComparison{Verdict: QueryEquivalent}
	value := func(sets []scriptSet, column string) (text []string) {
		for _, set := range sets {
			if set.column == column {
				text = append(text, set.text)
			}
		}
		return text
	}
	for _, set := range slices.Concat(before.sets, after.sets) {
		if !slices.Contains(out.Changed, set.column) && (touches(changed, set.names, false) || !slices.Equal(value(before.sets, set.column), value(after.sets, set.column))) {
			out.Changed = append(out.Changed, set.column)
			out.Verdict = QueryChanged
		}
	}
	return out
}

// together adds what a step changes to what was already different in the table.
func (c *scriptComparer) together(cell string, prior, change *QueryComparison, before, after *scriptStep) *QueryComparison {
	if change.Verdict == QueryUnknown {
		return change
	}
	if prior.Verdict == QueryEquivalent && change.Verdict == QueryEquivalent {
		return prior
	}
	union := func(lists ...[]string) (out []string) {
		for _, name := range slices.Concat(lists...) {
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
		return out
	}
	out := &QueryComparison{
		Verdict: QueryChanged, RowsChanged: prior.RowsChanged || change.RowsChanged, Reordered: prior.Reordered || change.Reordered,
		Added: union(prior.Added, change.Added), Removed: union(prior.Removed, change.Removed), Reason: prior.Reason,
		RowChanges: slices.Clone(prior.RowChanges),
	}
	if out.Reason == "" {
		out.Reason = change.Reason
	}
	for _, r := range change.RowChanges {
		if !slices.Contains(out.RowChanges, r) {
			out.RowChanges = append(out.RowChanges, r)
		}
	}
	out.RowsExplained = out.RowsChanged && (!prior.RowsChanged || prior.RowsExplained) && (!change.RowsChanged || change.RowsExplained)
	for _, pair := range [][2]*QueryComparison{{prior, change}, {change, prior}} {
		if pair[0].RowsChanged && (!pair[1].RowsChanged || pair[1].RowsOnly == pair[0].RowsOnly) {
			out.RowsOnly = pair[0].RowsOnly
		}
	}
	// An UPDATE of a table with other rows changes the ones that both versions have too.
	if !out.RowsChanged || out.RowsOnly != "" {
		out.Changed = slices.DeleteFunc(union(prior.Changed, change.Changed), func(n string) bool { return slices.Contains(out.Added, n) || slices.Contains(out.Removed, n) })
	}
	return withColumns(out, before, after, cell)
}

// withColumns fills in the columns that the table has in both versions, so that what reads it can tell which changed.
func withColumns(change *QueryComparison, before, after *scriptStep, cell string) *QueryComparison {
	if change.Verdict == QueryEquivalent || change.Verdict == QueryUnknown {
		return change
	}
	if change.oldColumns != nil && before.kind == stepReplace && before.columns == nil && after.columns == nil && !before.maybe {
		return change // the query's own
	}
	out := *change
	out.oldColumns, out.newColumns, out.ordered = before.has, after.has, true
	if len(before.has) == 0 || len(after.has) == 0 {
		// Only the columns that were named are known, so nothing can be said about a * over the table.
		rest := []string{otherColumnsPrefix + cell}
		out.oldColumns, out.newColumns, out.ordered = rest, rest, false
		out.openColumns = true
	}
	return &out
}
