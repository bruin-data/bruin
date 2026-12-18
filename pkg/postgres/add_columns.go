package postgres

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's Postgres and Redshift dialects do: the table quoted per part, as the
// insert writes it.
func (c *Client) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	dialect := "postgres"
	if _, redshift := c.config.(RedShiftConfig); redshift {
		dialect = "redshift"
	}
	name, err := byname.QuoteColumn(col.Name, dialect)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", QuoteIdentifier(table), name, col.Type), nil
}
