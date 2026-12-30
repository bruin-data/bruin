package spark

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; LIMIT 0 resolves the name as the INSERT does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + quoteIdentifier(tableName) + " LIMIT 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns describes the query's output columns and their types without running it.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return query.DescribeQueryColumns(ctx, c.Select, q)
}

// TableSchema reads the table's columns and which are NOT NULL from the schema of the same SELECT the names come from,
// for schema evolution: Spark reports each column's nullability there, as typed fields.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	conn, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx, "SELECT * FROM "+quoteIdentifier(tableName)+" LIMIT 0")
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	cols := make([]sqlparser.Column, len(types))
	for i, t := range types {
		nullable, known := t.Nullable()
		if !known {
			return nil, fmt.Errorf("failed to read the columns of table '%s': nullability of %s isn't reported", tableName, t.Name())
		}
		cols[i] = sqlparser.Column{Name: t.Name(), Required: !nullable}
	}
	return cols, rows.Err()
}
