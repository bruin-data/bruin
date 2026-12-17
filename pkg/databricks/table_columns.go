package databricks

import (
	"context"
	"fmt"
	"strings"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so; GetColumns runs DESCRIBE TABLE on the name as the INSERT writes it.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	if !strings.Contains(tableName, ".") && db.config.Schema != "" {
		tableName = quoteIdentifier(db.config.Schema) + "." + tableName // a source in the connection's schema
	}
	exists, err := db.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	// RelationExists accepted schema.table or catalog.schema.table
	dot := strings.LastIndex(tableName, ".")
	columns, err := db.GetColumns(ctx, tableName[:dot], tableName[dot+1:])
	if err != nil {
		return nil, err
	}
	names := []string{}
	seen := map[string]bool{}
	for _, c := range columns {
		// DESCRIBE lists partition and clustering columns a second time, under "# Partition Information"
		if !seen[c.Name] {
			seen[c.Name] = true
			names = append(names, c.Name)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return names, nil
}
