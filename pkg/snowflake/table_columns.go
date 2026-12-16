package snowflake

import (
	"context"
	"strings"
)

// TableColumnNames reads a table's column names in table order, as Snowflake stores them, for the by-name
// insert. It takes table, schema.table or database.schema.table; a missing table gives no names.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	database, name := db.config.Database, tableName
	if parts := strings.Split(tableName, "."); len(parts) == 3 {
		database, name = parts[0], parts[1]+"."+parts[2]
	}
	cols, err := db.GetColumns(ctx, database, name)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names, nil
}
