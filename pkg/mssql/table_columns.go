package mssql

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
)

// TableColumnNames reads a table's column names in table order for SQL Server and Synapse. Only a failed read asks
// RelationExists; TOP 0 quotes the name, as lineage gives [Order Details] without its brackets.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT TOP 0 * FROM " + QuoteIdentifier(tableName)})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}
