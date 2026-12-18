package snowflake

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's Snowflake dialect does. The name keeps the query's case: the parser
// already folds unquoted names to upper case. IF NOT EXISTS keeps a concurrent run from failing.
func (db *DB) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	name, err := byname.QuoteColumn(col.Name, "snowflake")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", table, name, col.Type), nil
}
