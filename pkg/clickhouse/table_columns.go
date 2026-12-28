package clickhouse

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads the column names SELECT * returns, in table order, for the by-name insert. Only a failed
// read asks RelationExists; DESCRIBE TABLE reads the name as the INSERT does.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	rows, err := c.connection.Query(ctx, "DESCRIBE TABLE "+tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()

	names := []string{}
	for rows.Next() {
		// every DESCRIBE TABLE column is a String: name, type, default_type, ...
		dest := make([]any, len(rows.Columns()))
		values := make([]string, len(dest))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		// MATERIALIZED, ALIAS and EPHEMERAL columns are left out of SELECT * and of a positional INSERT
		if kind := values[2]; kind == "MATERIALIZED" || kind == "ALIAS" || kind == "EPHEMERAL" {
			continue
		}
		names = append(names, values[0])
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return names, nil
}

// QueryColumns describes the query's output columns and their types without running it.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	rows, err := c.connection.Query(ctx, "DESCRIBE TABLE (\n"+strings.TrimSuffix(strings.TrimSpace(q), ";")+"\n)")
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer rows.Close()
	cols := []sqlparser.Column{}
	for rows.Next() {
		dest := make([]any, len(rows.Columns()))
		values := make([]string, len(dest))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
		}
		cols = append(cols, sqlparser.Column{Name: values[0], Type: values[1]})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	return cols, nil
}
