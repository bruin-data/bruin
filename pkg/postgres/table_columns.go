package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so; the SELECT quotes the name as the materializer does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	if !c.inOtherRedshiftDatabase(tableName) {
		exists, err := c.RelationExists(ctx, tableName)
		if err != nil {
			return nil, err
		}
		if !exists {
			return []string{}, nil
		}
	}
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + QuoteIdentifier(tableName) + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(res.Columns) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return res.Columns, nil
}

// inOtherRedshiftDatabase: a source read across databases, which RelationExists can't see. Only a source can be
// there (Redshift can't write to another database), so it is read directly and a missing table is an error.
func (c *Client) inOtherRedshiftDatabase(tableName string) bool {
	_, redshift := c.config.(RedShiftConfig)
	parts := strings.Split(tableName, ".")
	return redshift && len(parts) == 3 && !strings.Contains(tableName, `"`) && !strings.EqualFold(parts[0], c.config.GetDatabase())
}
