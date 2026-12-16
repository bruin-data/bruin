package oracle

import (
	"context"
	"fmt"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so; the SELECT resolves the name as the INSERT does, synonyms included.
func (db *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := db.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	// RelationExists accepted only an unquoted table or schema.table name
	rows, err := db.conn.QueryContext(ctx, "SELECT * FROM "+tableName+" WHERE 1 = 0") //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return names, nil
}
