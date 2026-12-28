package mysql

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT resolves the name as the INSERT does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + tableName + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns describes the query's output columns and their types without reading rows: MySQL can't describe a
// query, so an empty temporary table is created from it (LIMIT 0 isn't executed), read and dropped, on one connection.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	if err := c.initializeDB(ctx); err != nil {
		return nil, err
	}
	conn, err := c.conn.Connx(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tmp := "__bruin_describe_" + helpers.PrefixGenerator()
	create := "CREATE TEMPORARY TABLE " + tmp + " AS SELECT * FROM (\n" + strings.TrimSuffix(strings.TrimSpace(q), ";") + "\n) AS q LIMIT 0"
	if _, err := conn.ExecContext(ctx, create); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer conn.ExecContext(context.WithoutCancel(ctx), "DROP TEMPORARY TABLE IF EXISTS "+tmp) //nolint:errcheck // a temporary table dies with its session
	rows, err := conn.QueryxContext(ctx, "SHOW COLUMNS FROM "+tmp)
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer rows.Close()
	cols := []sqlparser.Column{}
	for rows.Next() {
		row, err := rows.SliceScan() // Field, Type, Null, Key, Default, Extra
		if err != nil {
			return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
		}
		cols = append(cols, sqlparser.Column{Name: asString(row[0]), Type: asString(row[1])})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	return cols, nil
}

func asString(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}
