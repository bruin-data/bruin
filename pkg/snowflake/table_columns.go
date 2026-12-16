package snowflake

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so, as when the materialization creates it; DESCRIBE reads the name as the INSERT does.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := db.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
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
	if len(names) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return names, nil
}
