//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; DESCRIBE reads the name as the INSERT does, database part included.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	rows, err := c.connection.QueryContext(ctx, "DESCRIBE "+tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	names := []string{}
	for rows.Next() {
		// the first DESCRIBE column is column_name
		dest := make([]any, len(cols))
		values := make([]any, len(cols))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		name, ok := values[0].(string)
		if !ok {
			return nil, fmt.Errorf("failed to read the columns of table '%s': unexpected column name %v", tableName, values[0])
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return names, nil
}
