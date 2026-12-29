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

// TableSchema reads the table's columns, types, NOT NULL without a default and primary key in one SHOW CREATE TABLE,
// for schema evolution: DESCRIBE doesn't say, and DESCRIBE ... AS JSON doesn't take Iceberg (v2) tables. A table that
// refuses SHOW CREATE TABLE is read by name only, without NOT NULL.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	rows, err := c.Select(ctx, &query.Query{Query: "SHOW CREATE TABLE " + quoteIdentifier(tableName)})
	if err != nil {
		return nil, nil //nolint:nilerr // some tables refuse SHOW CREATE TABLE (Hive serde): read by name only
	}
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil, nil
	}
	create, _ := rows[0][0].(string)
	return byname.CreateTableColumns(create), nil
}
