package cmd

import (
	"context"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/snowflake"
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

// tableSchemaReader reads a table with what schema evolution needs (types, NOT NULL without a default) in one
// request, for clients whose tableColumnNamer read gives names only.
type tableSchemaReader interface {
	TableSchema(ctx context.Context, table string) ([]sqlparser.Column, error)
}

// tableSchemaFetcher is tableColumnsFetcher with the client's full read where it has one.
func tableSchemaFetcher(conns config.ConnectionGetter) byname.TypedFetcher {
	columns := tableColumnsFetcher(conns)
	return func(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
		if reader, ok := conns.GetConnection(connection).(tableSchemaReader); ok {
			return reader.TableSchema(ctx, table)
		}
		return columns(ctx, connection, table)
	}
}

// snowflakeAssetContext tags the prefetched read of a Snowflake asset's table with the asset's QUERY_TAG.
func snowflakeAssetContext(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset) context.Context {
	if a.Type != pipeline.AssetTypeSnowflakeQuery {
		return ctx
	}
	tagged, err := snowflake.WithAssetQueryTag(ctx, p, a)
	if err != nil {
		return ctx // the asset's own run reports the invalid annotations
	}
	return tagged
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

// queryColumnReader describes a query's output columns without running it (BigQuery dry run, DuckDB DESCRIBE).
type queryColumnReader interface {
	QueryColumns(ctx context.Context, query string) ([]sqlparser.Column, error)
}

// queryColumnsDescriber describes a query through the run's own client for the connection.
func queryColumnsDescriber(conns config.ConnectionGetter) func(ctx context.Context, connection, query string) ([]sqlparser.Column, error) {
	return func(ctx context.Context, connection, query string) ([]sqlparser.Column, error) {
		reader, ok := conns.GetConnection(connection).(queryColumnReader)
		if !ok {
			return nil, errors.Errorf("Bruin can't ask connection '%s' for a query's column types yet", connection)
		}
		return reader.QueryColumns(ctx, query)
	}
}

// columnAdder finds the connection's byname.ColumnAdder: the platforms whose client writes ADD COLUMN.
func columnAdder(conns config.ConnectionGetter) func(connection string) byname.ColumnAdder {
	return func(connection string) byname.ColumnAdder {
		adder, _ := conns.GetConnection(connection).(byname.ColumnAdder)
		return adder
	}
}
