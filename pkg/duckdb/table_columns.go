//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; DESCRIBE reads the name as the INSERT does, database part included.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	cols, err := c.TableColumns(ctx, tableName)
	if err != nil || cols == nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = col.Name
	}
	return names, nil
}

// TableColumns is TableColumnNames with each column's type, from the same DESCRIBE.
func (c *Client) TableColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumns, c.RelationExists)
}

func (c *Client) readColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return c.describe(ctx, tableName, "table '"+tableName+"'")
}

// QueryColumns returns a query's output columns with their types, without running it: DESCRIBE (<query>).
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return c.describe(ctx, "("+q+")", "the query")
}

// describe reads DESCRIBE <target>'s column names and types; what names the target in errors.
func (c *Client) describe(ctx context.Context, target, what string) ([]sqlparser.Column, error) {
	rows, err := c.connection.QueryContext(ctx, "DESCRIBE "+target)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of %s: %w", what, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of %s: %w", what, err)
	}
	names := []sqlparser.Column{}
	for rows.Next() {
		// the first DESCRIBE columns are column_name and column_type
		dest := make([]any, len(cols))
		values := make([]any, len(cols))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("failed to read the columns of %s: %w", what, err)
		}
		name, ok := values[0].(string)
		if !ok {
			return nil, fmt.Errorf("failed to read the columns of %s: unexpected column name %v", what, values[0])
		}
		typ := ""
		if len(values) > 1 {
			typ, _ = values[1].(string)
		}
		col := sqlparser.Column{Name: name, Type: typ}
		if len(values) > 4 { // DESCRIBE's null (YES or NO), key (PRI for the primary key) and default
			null, _ := values[2].(string)
			key, _ := values[3].(string)
			col.Required, col.PrimaryKey = null == "NO" && values[4] == nil, key == "PRI"
		}
		names = append(names, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of %s: %w", what, err)
	}
	return names, nil
}
