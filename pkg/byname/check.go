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
// query returns the asset's query as the run executes it; it is called only when the check runs.
func Check(ctx context.Context, w io.Writer, up Upstreams, connection string, a *pipeline.Asset, query func(context.Context) (string, error)) error {
	c := CacheFromContext(ctx)
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if c == nil || err != nil || !Switching(ctx, a) {
		return nil
	}
	fail := func(err error) error {
		if a.SchemaEvolution.IsEnabled() {
			return fmt.Errorf("cannot insert into '%s' by column name: %w", a.Name, err)
		}
		if w != nil {
			fmt.Fprintf(w, "warning: '%s' still inserts by position; once Bruin inserts by column name it will fail: %v\n", a.Name, err)
		}
		return nil
	}

	dest, err := c.Columns(ctx, connection, a.Name)
	if err != nil {
		return fail(fmt.Errorf("cannot read the columns of '%s': %w", a.Name, err))
	}
	if len(dest) == 0 {
		return nil // first run: the strategy creates the table from the query
	}
	if up.ReadTable == nil {
		up.ReadTable = func(ctx context.Context, table string) ([]string, error) { return c.Columns(ctx, connection, table) }
	}
	q, err := query(ctx)
	if err != nil {
		return fail(err)
	}
	if _, err := up.Columns(ctx, a, q, dialect); err != nil {
		return fail(err)
	}
	return nil
}
