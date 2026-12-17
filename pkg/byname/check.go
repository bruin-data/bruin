package byname

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Check runs before a positional insert into an existing table (4d): it reads the destination's columns and the
// query's column names. With schema_evolution enabled a failure fails the asset; otherwise it is only a warning.
// It returns the names to insert by (step 5) when schema_evolution is enabled and the check passes.
// query returns the asset's query as the run executes it; it is called only when the check runs.
func Check(ctx context.Context, w io.Writer, up Upstreams, connection string, a *pipeline.Asset, query func(context.Context) (string, error)) (names []string, err error) {
	c := CacheFromContext(ctx)
	if c == nil || !types[a.Type] || !isSQL(a) || !Switching(ctx, a) {
		return nil, nil
	}
	dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
	fail := func(p *ProblemError) error {
		if a.SchemaEvolution.IsEnabled() {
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

	dest, err := c.Columns(ctx, connection, a.Name)
	if err != nil {
		return nil, fail(&ProblemError{What: "Bruin couldn't read the table's columns to check this asset: " + err.Error(), Err: err})
	}
	if len(dest) == 0 {
		return nil, nil // first run: the strategy creates the table from the query
	}
	if up.ReadTable == nil {
		up.ReadTable = func(ctx context.Context, table string) ([]string, error) { return c.Columns(ctx, connection, table) }
	}
	q, err := query(ctx)
	if err != nil {
		return nil, fail(Explain(err))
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
	if a.SchemaEvolution.IsEnabled() {
		if m != nil && len(m.NotInTable) > 0 {
			// by name, the order doesn't matter and missing columns get NULL; new columns need ALTER, not supported yet
			return nil, fail(&ProblemError{What: "the table has no column named " + quoteList(m.NotInTable), Todo: "Add the column to the table, or rename it in the query."})
		}
		return names, nil
	}
	if f := PositionalColumns[a.Type]; f != nil {
		if cols := f(a); len(cols) > 0 {
			dest = cols
			m = Compare(names, dest, exactNamesFor(dialect))
		}
	}
	// a different number of columns already fails the positional insert with the database's own error
	if m != nil && w != nil && len(names) == len(dest) {
		fmt.Fprintf(w, "warning: %s\n", m.Warning())
	}
	return nil, nil
}

// PositionalColumns gives the columns a platform's positional insert names itself, when it does (a StarRocks table
// built from declared columns): the order check compares the query with those instead of the table's order.
var PositionalColumns = map[pipeline.AssetType]func(*pipeline.Asset) []string{}

// CreatedColumns gives the columns, in table order, of a table a platform builds from the declared columns rather
// than from the query (StarRocks and Doris typed tables; views are always from the query); a `*` over that table
// reads these, not the query's names.
var CreatedColumns = map[pipeline.AssetType]func(*pipeline.Asset) []string{}
