package snowflake

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; DESCRIBE reads the name as the INSERT does.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "DESCRIBE TABLE " + tableName})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	col := slices.IndexFunc(res.Columns, func(c string) bool { return strings.EqualFold(c, "name") })
	names := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		if col >= 0 && col < len(row) {
			if name, ok := row[col].(string); ok {
				names = append(names, name)
			}
		}
	}
	return names, nil
}
