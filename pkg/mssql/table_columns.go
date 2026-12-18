package mssql

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for the by-name insert, for SQL Server and
// Synapse. A table is missing (first run) only when RelationExists says so; TOP 0 reads the name quoted, as lineage
// gives a bracketed name such as [Order Details] without its brackets.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := db.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT TOP 0 * FROM " + QuoteIdentifier(tableName)})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(res.Columns) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	return res.Columns, nil
}
