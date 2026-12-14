package cmd

import (
	"context"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/pkg/errors"
)

// columnGetter is the GetColumns the database clients already have (`bruin internal` uses it too).
type columnGetter interface {
	GetColumns(ctx context.Context, databaseName, tableName string) ([]*ansisql.DBColumn, error)
}

// tableColumnsFetcher reads a table's column names through the run's own client for the connection.
func tableColumnsFetcher(conns config.ConnectionGetter) byname.Fetcher {
	return func(ctx context.Context, connection, table string) ([]string, error) {
		getter, ok := conns.GetConnection(connection).(columnGetter)
		if !ok {
			return nil, errors.Errorf("connection '%s' cannot read table columns", connection)
		}
		parts := strings.Split(table, ".")
		if len(parts) < 2 {
			return nil, nil
		}
		cols, err := getter.GetColumns(ctx, parts[len(parts)-2], parts[len(parts)-1])
		if err != nil {
			return nil, err
		}
		names := make([]string, len(cols))
		for i, c := range cols {
			names[i] = c.Name
		}
		return names, nil
	}
}
