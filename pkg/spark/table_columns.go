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

// RequiredColumns reads the table's NOT NULL columns without a default from SHOW CREATE TABLE, only when the query
// leaves out columns: DESCRIBE doesn't say, and DESCRIBE ... AS JSON doesn't take Iceberg (v2) tables.
func (c *Client) RequiredColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	rows, err := c.Select(ctx, &query.Query{Query: "SHOW CREATE TABLE " + quoteIdentifier(tableName)})
	if err != nil {
		return nil, fmt.Errorf("failed to read the definition of table '%s': %w", tableName, err)
	}
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil, fmt.Errorf("failed to read the definition of table '%s': SHOW CREATE TABLE returned nothing", tableName)
	}
	create, _ := rows[0][0].(string)
	return byname.CreateTableRequired(create), nil
}
