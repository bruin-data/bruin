package bigquery

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's BigQuery dialect does.
func (d *Client) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	return d.BatchAddColumnsSQL(table, []sqlparser.Column{col})
}

// BatchAddColumnsSQL adds all the new columns in one ALTER, as ingestr does: BigQuery allows few metadata updates
// per table at a time.
func (d *Client) BatchAddColumnsSQL(table string, cols []sqlparser.Column) (string, error) {
	clauses := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "bigquery")
		if err != nil {
			return "", err
		}
		clauses[i] = fmt.Sprintf("ADD COLUMN IF NOT EXISTS %s %s", name, col.Type)
	}
	return fmt.Sprintf("ALTER TABLE %s %s", table, strings.Join(clauses, ", ")), nil
}
