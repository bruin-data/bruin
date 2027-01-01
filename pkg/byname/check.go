package byname

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Check runs before a positional insert into an existing table (4d): it reads the destination's columns and the
// query's column names. With schema_evolution enabled a failure fails the asset; otherwise it is only a warning.
// It returns the names to insert by (step 5) when schema_evolution is enabled and the check passes.
// With schema_evolution on it also runs for merge and SCD2, and keeps the query's new columns in the cache.
// query returns the asset's query as the run executes it; it is called only when the check runs.
func Check(ctx context.Context, w io.Writer, up Upstreams, connection string, a *pipeline.Asset, query func(context.Context) (string, error)) (names []string, err error) {
	c := CacheFromContext(ctx)
	switching := Switching(ctx, a)
	if c == nil || !types[a.Type] || !isSQL(a) || !switching && !Evolving(ctx, a) {
		return nil, nil
	}
	if a.Materialization.SchemaEvolution.IsEnabled() {
		// only this check's result is kept, never an earlier one's
		c.setNewColumns(connection, a.Name, nil, nil)
		c.setRelaxColumns(connection, a.Name, nil)
		c.setTypeChanges(connection, a.Name, nil)
	}
	dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
	fail := func(p *ProblemError) error {
		if a.Materialization.SchemaEvolution.IsEnabled() {
			return p
		}
		if w != nil {
			fmt.Fprintf(w, "warning: %s\n", p.Warning())
		}
		return nil
	}
	// a panic in the check (parser included) must not crash the run: it is one more failure
	defer func() {
		if r := recover(); r != nil {
			names, err = nil, fail(&ProblemError{What: fmt.Sprintf("Bruin couldn't check this asset (%v)", r)})
		}
	}()

	widening := a.Materialization.SchemaEvolution.Widening()
	switch widening {
	case pipeline.TypeChangesSafe, pipeline.TypeChangesAll, pipeline.TypeChangesOff:
	default: // checked before the table is read, so a first run reports it too
		return nil, fail(&ProblemError{What: fmt.Sprintf("schema_evolution.type_changes is %q", widening), Todo: "Set it to safe, all or off."})
	}
	readDest := c.Columns
	if a.Materialization.SchemaEvolution.IsEnabled() {
		readDest = c.fullColumns
	}
	dest, err := readDest(ctx, connection, a.Name)
	if err != nil {
		return nil, fail(&ProblemError{What: "Bruin couldn't read the table's columns to check this asset: " + err.Error(), Err: err})
	}
	if len(dest) == 0 {
		return nil, nil // first run: the strategy creates the table from the query
	}
	if up.ReadTable == nil {
		up.ReadTable = func(ctx context.Context, table string) ([]string, error) { return c.Columns(ctx, connection, table) }
	}
	if up.Prefetch == nil {
		up.Prefetch = func(ctx context.Context, tables []string) { c.Prefetch(ctx, connection, tables) }
	}
	if up.ReadSchema == nil {
		up.ReadSchema = func(ctx context.Context, table string) ([]sqlparser.Column, error) {
			return c.Schema(ctx, connection, table)
		}
	}
	q, err := query(ctx)
	if err != nil {
		return nil, fail(Explain(err))
	}
	if q, up.Namespace, err = splitUse(q, dialect); err != nil {
		return nil, fail(&ProblemError{What: "Bruin couldn't read the query's USE statement: " + err.Error(), Err: err})
	}
	names, err = up.Columns(ctx, a, q, dialect)
	var notBuilt *NotBuiltError
	if c.Validating && errors.As(err, &notBuilt) {
		return nil, nil // left to the run, which builds that table first
	}
	if err != nil {
		return nil, fail(Explain(err))
	}
	m := Compare(names, dest, exactNamesFor(dialect))
	if a.Materialization.SchemaEvolution.IsEnabled() {
		if dropped := droppedBySCD2(a, names, dest, exactNamesFor(dialect)); len(dropped) > 0 {
			return nil, fail(&ProblemError{
				What: fmt.Sprintf("the query leaves out the table's column %s, and this SCD2 rebuilds the table from the query's columns, so the column and its history would be dropped",
					quoteList(dropped)),
				Todo: fmt.Sprintf("Keep it in the query, for example CAST(NULL AS <its type>) AS %s.", dropped[0]),
			})
		}
		var added, compared []string
		if m != nil {
			added = m.NotInTable
		}
		if widening != pipeline.TypeChangesOff && c.widener(connection) != nil {
			compared = inBoth(names, dest, exactNamesFor(dialect))
		}
		var types map[string]string
		if want := append(append([]string{}, added...), compared...); len(want) > 0 {
			types = up.Types(ctx, a, q, dialect, want)
		}
		var newCols []sqlparser.Column
		for _, n := range added {
			newCols = append(newCols, sqlparser.Column{Name: n, Type: types[n]})
		}
		untyped := describeUntyped(ctx, c, connection, q, dialect, newCols)
		c.setNewColumns(connection, a.Name, newCols, untyped)
		if p := relaxLeftOut(ctx, c, connection, a, names, exactNamesFor(dialect)); p != nil {
			return nil, fail(p)
		}
		// the platform's own limits first, so a change it can't make never asks for type_changes: all
		changes, p := typeChanges(ctx, c, connection, a.Name, q, dialect, compared, types)
		if p != nil {
			return nil, fail(p)
		}
		if p := notYetMade(changes, dialect); p != nil {
			return nil, fail(p)
		}
		if p := lossyChange(changes, widening, dialect); p != nil {
			return nil, fail(p)
		}
		c.setTypeChanges(connection, a.Name, changes)
		if !switching {
			if c.AddsColumns(connection) {
				return names, nil // merge and SCD2 write the query's columns, new ones included (WriteColumns)
			}
			return nil, nil // merge and SCD2 match columns by name themselves
		}
		if len(added) > 0 && !c.AddsColumns(connection) {
			// by name, the order doesn't matter and missing columns get NULL; new columns need ALTER, not here yet
			return nil, fail(&ProblemError{What: "the table has no column named " + quoteList(added), Todo: "Add the column to the table, or rename it in the query."})
		}
		return names, nil // new columns are added (AddColumns) before the insert
	}
	// a different number of columns already fails the positional insert with the database's own error
	if m != nil && w != nil && len(names) == len(dest) {
		fmt.Fprintf(w, "warning: %s\n", m.Warning())
	}
	return nil, nil
}

// relaxLeftOut keeps the table's NOT NULL columns the query leaves out, whose NOT NULL is dropped before the insert
// so they can get NULL, and checks the platform can drop it.
func relaxLeftOut(ctx context.Context, c *Cache, connection string, a *pipeline.Asset, names []string, exact bool) *ProblemError {
	r := c.relaxer(connection)
	if r == nil {
		return nil
	}
	cols, err := c.FullSchema(ctx, connection, a.Name)
	if err != nil {
		return nil //nolint:nilerr // read just before; a failure here already failed the check
	}
	byName := map[string]sqlparser.Column{}
	tableNames := make([]string, len(cols))
	for i, col := range cols {
		tableNames[i] = col.Name
		byName[col.Name] = col
	}
	var own []string // SCD2 writes its own columns
	if s := a.Materialization.Strategy; s == pipeline.MaterializationStrategySCD2ByColumn || s == pipeline.MaterializationStrategySCD2ByTime {
		own = scd2Columns(a)
	}
	leftOut := notInQuery(names, tableNames, exact, own...)
	if len(leftOut) == 0 {
		return nil
	}
	var keys []string
	var relax []sqlparser.Column
	for _, n := range leftOut {
		switch col := byName[n]; {
		case col.Required && col.PrimaryKey:
			keys = append(keys, n)
		case col.Required:
			relax = append(relax, col)
		}
	}
	if len(keys) > 0 {
		return &ProblemError{
			What: fmt.Sprintf("the query leaves out the table's primary key column %s, which would get NULL", quoteList(keys)),
			Todo: "Keep it in the query.",
		}
	}
	if len(relax) == 0 {
		return nil
	}
	if _, err := r.DropNotNullSQL(a, relax); err != nil {
		return &ProblemError{
			What: fmt.Sprintf("the query leaves out the table's NOT NULL column %s, which would get NULL: %s", quoteList(columnNames(relax)), err),
			Todo: fmt.Sprintf("Keep it in the query with a value, for example COALESCE(<value>, <default>) AS %s.", relax[0].Name),
			Err:  err,
		}
	}
	c.setRelaxColumns(connection, a.Name, relax)
	return nil
}

func columnNames(cols []sqlparser.Column) []string {
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = col.Name
	}
	return names
}

// rebuildsForSCD2 are the platforms whose incremental SCD2 rebuilds the table from the query's columns.
var rebuildsForSCD2 = map[pipeline.AssetType]bool{pipeline.AssetTypeDuckDBQuery: true, pipeline.AssetTypeAthenaQuery: true}

// droppedBySCD2 are the table's columns an SCD2 rebuild would drop: the ones the query leaves out.
func droppedBySCD2(a *pipeline.Asset, names, dest []string, exact bool) []string {
	switch a.Materialization.Strategy {
	case pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime:
	default:
		return nil
	}
	if !rebuildsForSCD2[a.Type] {
		return nil
	}
	return notInQuery(names, dest, exact, scd2Columns(a)...)
}

// describeUntyped asks the database for the types of the new columns the SQL couldn't type, filling them in. It
// returns the problem for the ones still untyped, with the reason, or nil.
func describeUntyped(ctx context.Context, c *Cache, connection, q, dialect string, cols []sqlparser.Column) *ProblemError {
	missing := func() []string {
		var names []string
		for _, col := range cols {
			if col.Type == "" {
				names = append(names, col.Name)
			}
		}
		return names
	}
	if len(missing()) == 0 {
		return nil
	}
	reason := "Bruin can't ask the database for a query's column types here"
	if c.Describe != nil {
		// a trailing ";" doesn't fit in DESCRIBE (...)
		body, err := withoutTerminator(q, dialect)
		if err != nil {
			body = q
		}
		if described, err := c.Describe(ctx, connection, body); err != nil {
			reason = "asking the database for the query's column types failed: " + err.Error()
		} else {
			reason = "the database didn't return its type"
			for i := range cols {
				if cols[i].Type == "" {
					cols[i].Type = typeOf(described, cols[i].Name, exactNamesFor(dialect))
				}
			}
		}
	}
	names := missing()
	if len(names) == 0 {
		return nil
	}
	return &ProblemError{
		What: fmt.Sprintf("Bruin couldn't find the type of the new column %s: the query's SQL and its sources don't tell it, and %s",
			quoteList(names), reason),
		Todo: fmt.Sprintf("Define its type in the query: CAST(%s AS <type>) AS %s.", names[0], names[0]),
	}
}

// splitUse takes the USE statements a session runs before the query (Spark keeps them): it returns the query and
// the last USE's namespace. A query without a leading USE comes back as it is.
func splitUse(q, dialect string) (string, string, error) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil || !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "USE") {
		return q, "", nil //nolint:nilerr // no dialect: nothing to split
	}
	parsed, err := d.Parse(q, nil)
	if err != nil {
		return "", "", err
	}
	namespace := ""
	for i, stmt := range parsed {
		switch {
		case stmt == nil:
			continue
		case !stmt.IsA(sqlengine.KUse):
			if i != len(parsed)-1 {
				return q, "", nil // a script: left to the query's own check
			}
			main, err := stmt.SQL(dialect, nil)
			return main, namespace, err
		case stmt.This() == nil || useKind(stmt) == "CATALOG":
			return "", "", errors.New("only USE <schema> or USE <catalog>.<schema> is supported")
		default:
			namespace = sqlparser.TableName(stmt.This(), d)
		}
	}
	return "", "", errors.New("no query after USE")
}

func useKind(stmt *sqlengine.Expr) string {
	if k, ok := stmt.Arg("kind").(*sqlengine.Expr); ok && k != nil {
		return strings.ToUpper(k.Name())
	}
	return ""
}

// inBoth are the query's columns the table has too.
func inBoth(names, dest []string, exact bool) []string {
	var out []string
	for _, n := range names {
		for _, d := range dest {
			if sameName(n, d, exact) {
				out = append(out, n)
				break
			}
		}
	}
	return out
}

// typeChanges finds the existing columns whose type differs from the query's and asks the platform how each takes
// it. A change isn't undone, so where the database can describe the query, its types decide over the SQL's. A column
// whose type isn't known is left to the insert, which the database checks as it does today.
func typeChanges(ctx context.Context, c *Cache, connection, table, q, dialect string, compared []string, types map[string]string) ([]TypeChange, *ProblemError) {
	if len(compared) == 0 {
		return nil, nil
	}
	cols, err := c.FullSchema(ctx, connection, table) // the read Check just made
	if err != nil {
		return nil, &ProblemError{What: "Bruin couldn't read the table's column types: " + err.Error(), Err: err}
	}
	exact := exactNamesFor(dialect)
	differ := func() (pairs []TypeChange, unknown bool) {
		for _, n := range compared {
			if types[n] == "" {
				unknown = true
				continue
			}
			for _, col := range cols {
				if !sameName(col.Name, n, exact) {
					continue
				}
				if col.Type != "" && !sameType(col.Type, types[n]) {
					pairs = append(pairs, TypeChange{Column: col.Name, From: col.Type, Query: types[n]})
				}
				break
			}
		}
		return pairs, unknown
	}
	pairs, unknown := differ()
	if (len(pairs) > 0 || unknown) && c.Describe != nil {
		body, err := withoutTerminator(q, dialect)
		if err != nil {
			body = q
		}
		described, err := c.Describe(ctx, connection, body)
		if err != nil {
			if len(pairs) == 0 {
				return nil, nil //nolint:nilerr // only unknown types: left to the insert, as above
			}
			return nil, &ProblemError{What: "asking the database for the query's column types, to compare " + pairs[0].Column + ", failed: " + err.Error(), Err: err}
		}
		for _, n := range compared {
			if t := typeOf(described, n, exact); t != "" {
				types[n] = t
			}
		}
		pairs, _ = differ()
	}
	if len(pairs) == 0 {
		return nil, nil
	}
	changes, err := c.widener(connection).PlanTypeChanges(ctx, table, pairs)
	if err != nil {
		return nil, &ProblemError{What: err.Error(), Err: err}
	}
	return changes, nil
}

// notYetMade fails on the changes Bruin doesn't make yet: a conversion the platform gives no expression for, a
// struct's new fields and a rebuild of the table.
func notYetMade(changes []TypeChange, dialect string) *ProblemError {
	for _, ch := range changes {
		what := ""
		switch {
		case (ch.Action == ChangeCast || ch.Action == ChangeAlter && ch.Convert) && ch.Value == "":
			what = "converting the query's value to " + ch.To
		case ch.Action == ChangeAddFields:
			what = "adding the query's new struct fields to it"
		case ch.Action == ChangeRebuild:
			what = "rebuilding the table with it as " + ch.To
		}
		if what != "" {
			return &ProblemError{
				What: fmt.Sprintf("the query's column %s (%s) doesn't fit the table's type %s, and taking it needs %s, which Bruin doesn't do yet", ch.Column, ch.Query, ch.From, what),
				Todo: "CAST it in the query: " + ConvertHint(ch.Column, ch.From, dialect) + ", or run a full refresh.",
			}
		}
	}
	return nil
}

// lossyChange is the type_changes: safe failure for a change that can alter values.
func lossyChange(changes []TypeChange, widening, dialect string) *ProblemError {
	if widening == pipeline.TypeChangesAll {
		return nil
	}
	for _, ch := range changes {
		if ch.Lossy || ch.Action == ChangeRebuild {
			how := "can change its values"
			if ch.Action == ChangeRebuild {
				how = "means rebuilding the table"
			}
			return &ProblemError{
				What: fmt.Sprintf("the query's column %s doesn't fit the table's type %s, and changing it to %s %s", ch.Column, ch.From, ch.To, how),
				Todo: "Set materialization.schema_evolution.type_changes: all to allow it, or CAST it in the query: " + ConvertHint(ch.Column, ch.From, dialect) + ".",
			}
		}
	}
	return nil
}
