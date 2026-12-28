package mssql

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jmoiron/sqlx"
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

// QueryColumns describes the query's output columns and their types without running it, for SQL Server and Synapse.
func (db *DB) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return DescribeQuery(ctx, db.conn, q)
}

// DescribeQuery asks sp_describe_first_result_set for a T-SQL query's columns and their types; it doesn't run it.
func DescribeQuery(ctx context.Context, conn *sqlx.DB, q string) ([]sqlparser.Column, error) {
	// inlined, not a parameter: the client's mssql driver name doesn't take @p1
	rows, err := conn.QueryContext(ctx, "EXEC sp_describe_first_result_set @tsql = N'"+strings.ReplaceAll(q, "'", "''")+"'")
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer rows.Close()
	cols := []sqlparser.Column{}
	for rows.Next() {
		row := map[string]any{}
		if err := sqlx.MapScan(rows, row); err != nil {
			return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
		}
		if hidden, _ := row["is_hidden"].(bool); hidden {
			continue
		}
		name, _ := row["name"].(string)
		typ, _ := row["system_type_name"].(string)
		cols = append(cols, sqlparser.Column{Name: name, Type: typ})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	return cols, nil
}
