package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT quotes the name as the materializer does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.relationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + QuoteIdentifier(tableName) + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// relationExists counts a table in another Redshift database as there, so a failed read of it is an error.
func (c *Client) relationExists(ctx context.Context, tableName string) (bool, error) {
	if c.inOtherRedshiftDatabase(tableName) {
		return true, nil
	}
	return c.RelationExists(ctx, tableName)
}

// inOtherRedshiftDatabase: a source read across databases, which RelationExists can't see. Only a source can be
// there (Redshift can't write to another database), so it is read directly and a missing table is an error.
func (c *Client) inOtherRedshiftDatabase(tableName string) bool {
	_, redshift := c.config.(RedShiftConfig)
	parts := strings.Split(tableName, ".")
	return redshift && len(parts) == 3 && !strings.Contains(tableName, `"`) && !strings.EqualFold(parts[0], c.config.GetDatabase())
}
