package cmd

import (
	"context"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

// tableColumnNamer reads a table's column names in table order, by the name the INSERT uses. It returns no
// names only when the table does not exist (first run); a table it can't read is an error, never a silent first run.
type tableColumnNamer interface {
	TableColumnNames(ctx context.Context, table string) ([]string, error)
}

// tableColumnReader is a tableColumnNamer that also gives each column's type, from the same request.
type tableColumnReader interface {
	TableColumns(ctx context.Context, table string) ([]sqlparser.Column, error)
}

// tableColumnsFetcher reads a table's columns through the run's own client for the connection, with their
// types where the client reads them (BigQuery, DuckDB), else names only.
func tableColumnsFetcher(conns config.ConnectionGetter) byname.TypedFetcher {
	return func(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
		conn := conns.GetConnection(connection)
		if reader, ok := conn.(tableColumnReader); ok {
			return reader.TableColumns(ctx, table)
		}
		namer, ok := conn.(tableColumnNamer)
		if !ok {
			return nil, errors.Errorf("connection '%s' cannot read table columns", connection)
		}
		names, err := namer.TableColumnNames(ctx, table)
		if err != nil {
			return nil, err
		}
		cols := make([]sqlparser.Column, len(names))
		for i, n := range names {
			cols[i] = sqlparser.Column{Name: n}
		}
		return cols, nil
	}
}
