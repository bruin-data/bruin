package postgres

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's Postgres and Redshift dialects do: one ALTER per column, the table
// quoted per part, as the insert writes it.
func (c *Client) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	// IF NOT EXISTS keeps a concurrent run that found the same column from failing; Redshift doesn't have it
	dialect, add := "postgres", "ADD COLUMN IF NOT EXISTS"
	if _, redshift := c.config.(RedShiftConfig); redshift {
		dialect, add = "redshift", "ADD COLUMN"
	}
	name, err := byname.QuoteColumn(col.Name, dialect)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE %s %s %s %s", QuoteIdentifier(table), add, name, col.Type), nil
}
