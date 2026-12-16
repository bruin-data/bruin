package cmd

import (
	"context"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/pkg/errors"
)

// tableColumnNamer reads a table's column names in table order, by the name the INSERT uses. It returns no
// names only when the table does not exist (first run); a table it can't read is an error, never a silent first run.
type tableColumnNamer interface {
	TableColumnNames(ctx context.Context, table string) ([]string, error)
}

// tableColumnsFetcher reads a table's column names through the run's own client for the connection.
func tableColumnsFetcher(conns config.ConnectionGetter) byname.Fetcher {
	return func(ctx context.Context, connection, table string) ([]string, error) {
		namer, ok := conns.GetConnection(connection).(tableColumnNamer)
		if !ok {
			return nil, errors.Errorf("connection '%s' cannot read table columns", connection)
		}
		return namer.TableColumnNames(ctx, table)
	}
}
