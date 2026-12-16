package clickhouse

import (
	"context"
	"fmt"
	"strings"
)

// TableColumnNames returns a table's column names in table order; a missing table has none (first run).
// A one-part name is looked up in the current database, like RelationExists.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return nil, fmt.Errorf("table name must be in format database.table or table, '%s' given", tableName)
	}
	database, table := parts[0], parts[len(parts)-1]
	if len(parts) == 1 {
		current, err := c.currentDatabase(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to read the columns of '%s': %w", tableName, err)
		}
		database = current
	}

	rows, err := c.connection.Query(ctx, "SELECT name FROM system.columns WHERE database = ? AND table = ? ORDER BY position", database, table)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of '%s': %w", tableName, err)
	}
	defer rows.Close()

	names := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("failed to read the columns of '%s': %w", tableName, err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of '%s': %w", tableName, err)
	}
	return names, nil
}
