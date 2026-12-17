package clickhouse

import (
	"context"
	"fmt"
)

// TableColumnNames reads the column names SELECT * returns, in table order, for the by-name insert. A table is missing (first
// run) only when RelationExists says so; DESCRIBE TABLE reads the name as the INSERT does.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := c.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	rows, err := c.connection.Query(ctx, "DESCRIBE TABLE "+tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()

	names := []string{}
	for rows.Next() {
		// every DESCRIBE TABLE column is a String: name, type, default_type, ...
		dest := make([]any, len(rows.Columns()))
		values := make([]string, len(dest))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		// MATERIALIZED, ALIAS and EPHEMERAL columns are left out of SELECT * and of a positional INSERT
		if kind := values[2]; kind == "MATERIALIZED" || kind == "ALIAS" || kind == "EPHEMERAL" {
			continue
		}
		names = append(names, values[0])
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return names, nil
}
