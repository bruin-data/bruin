package snowflake

import (
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// AddColumnSQL adds one column, as ingestr's Snowflake dialect does. The name keeps the query's case: the parser
// already folds unquoted names to upper case, as Snowflake does.
func (db *DB) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	name, err := byname.QuoteColumn(col.Name, "snowflake")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, name, col.Type), nil
}
