//go:build !bruin_no_duckdb

package duck

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's DuckDB dialect does: one change per ALTER, the table quoted per part.
func (c *Client) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	name, err := byname.QuoteColumn(col.Name, "duckdb")
	if err != nil {
		return "", err
	}
	parts := strings.Split(table, ".")
	for i, p := range parts {
		parts[i] = `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
	}
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", strings.Join(parts, "."), name, col.Type), nil
}
