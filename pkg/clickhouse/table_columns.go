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
	described, err := c.describe(ctx, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	names := []string{}
	for _, col := range described {
		// MATERIALIZED, ALIAS and EPHEMERAL columns are left out of SELECT * and of a positional INSERT
		if col.kind == "MATERIALIZED" || col.kind == "ALIAS" || col.kind == "EPHEMERAL" {
			continue
		}
		names = append(names, col.name)
	}
	return names, nil
}

// QueryColumns describes the query's output columns and their types without running it.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	described, err := c.describe(ctx, "(\n"+strings.TrimSuffix(strings.TrimSpace(q), ";")+"\n)")
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	cols := make([]sqlparser.Column, len(described))
	for i, col := range described {
		cols[i] = sqlparser.Column{Name: col.name, Type: col.typ}
	}
	return cols, nil
}

type describedColumn struct{ name, typ, kind string }

// describe runs DESCRIBE TABLE on a table or a parenthesized query: every column it returns is a String (name,
// type, default_type, ...).
func (c *Client) describe(ctx context.Context, target string) ([]describedColumn, error) {
	rows, err := c.connection.Query(ctx, "DESCRIBE TABLE "+target)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := []describedColumn{}
	for rows.Next() {
		dest := make([]any, len(rows.Columns()))
		values := make([]string, len(dest))
		for i := range dest {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		cols = append(cols, describedColumn{name: values[0], typ: values[1], kind: values[2]})
	}
	return cols, rows.Err()
}
