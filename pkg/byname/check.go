package byname

import (
	"context"
	"fmt"
	"io"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Check runs before a positional insert into an existing table (4d): it reads the destination's columns and the
// query's column names. With schema_evolution enabled a failure fails the asset; otherwise it is only a warning.
// It returns the names to insert by (step 5) when schema_evolution is enabled and the check passes.
// query returns the asset's query as the run executes it; it is called only when the check runs.
func Check(ctx context.Context, w io.Writer, up Upstreams, connection string, a *pipeline.Asset, query func(context.Context) (string, error)) ([]string, error) {
	c := CacheFromContext(ctx)
	if c == nil || !types[a.Type] || !isSQL(a) || !Switching(ctx, a) {
		return nil, nil
	}
	dialect, _ := sqlparser.AssetTypeToDialect(a.Type)
	fail := func(err error) ([]string, error) {
		if a.SchemaEvolution.IsEnabled() {
			return nil, fmt.Errorf("cannot insert into '%s' by column name: %w", a.Name, err)
		}
		if w != nil {
			fmt.Fprintf(w, "warning: '%s' still inserts by position; once Bruin inserts by column name it will fail: %v\n", a.Name, err)
		}
		return nil, nil
	}

	dest, err := c.Columns(ctx, connection, a.Name)
	if err != nil {
		return fail(fmt.Errorf("cannot read the columns of '%s': %w", a.Name, err))
	}
	if len(dest) == 0 {
		return nil, nil // first run: the strategy creates the table from the query
	}
	if up.ReadTable == nil {
		up.ReadTable = func(ctx context.Context, table string) ([]string, error) { return c.Columns(ctx, connection, table) }
	}
	q, err := query(ctx)
	if err != nil {
		return fail(err)
	}
	names, err := up.Columns(ctx, a, q, dialect)
	if err != nil {
		return fail(err)
	}
	m := Compare(names, dest)
	if a.SchemaEvolution.IsEnabled() {
		if m != nil && len(m.NotInTable) > 0 {
			// by name, the order doesn't matter and missing columns get NULL; new columns need ALTER, not supported yet
			return fail(fmt.Errorf("the table has no column named %s (adding columns is not supported yet)", quoteList(m.NotInTable)))
		}
		return names, nil
	}
	if m != nil && w != nil {
		fmt.Fprintf(w, "warning: %s\n", m.Warning(a.Name))
	}
	return nil, nil
}
