package oracle

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/query"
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
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + tableName + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(res.Columns) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return res.Columns, nil
}
