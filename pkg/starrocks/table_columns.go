package starrocks

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so; the SELECT reads the name as the INSERT writes it and returns no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := c.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	// RelationExists accepted only plain parts, which quoteIdentifier quotes as the builders do
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + quoteIdentifier(tableName) + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(res.Columns) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return res.Columns, nil
}
