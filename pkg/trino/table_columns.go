package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/tablename"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT names the table as the INSERT does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + quoteIdentifier(tableName) + " LIMIT 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns describes the query's output columns and their types without running it: the plan's Output node from
// EXPLAIN (TYPE LOGICAL, FORMAT JSON) lists the column names and, in the same order, their types.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	rows, err := c.Select(ctx, &query.Query{Query: "EXPLAIN (TYPE LOGICAL, FORMAT JSON) " + strings.TrimSuffix(strings.TrimSpace(q), ";")})
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		return nil, fmt.Errorf("failed to describe the query's columns: got %d rows from EXPLAIN, want one plan", len(rows))
	}
	plan, _ := rows[0][0].(string)
	return outputColumns(plan)
}

type planNode struct {
	Name       string            `json:"name"`
	Descriptor map[string]string `json:"descriptor"`
	Outputs    []struct {
		Type string `json:"type"`
	} `json:"outputs"`
}

// outputColumns reads the names and types of a JSON plan's Output node, at its root or under its first fragment.
func outputColumns(plan string) ([]sqlparser.Column, error) {
	var root planNode
	if err := json.Unmarshal([]byte(plan), &root); err != nil {
		return nil, fmt.Errorf("failed to read the query's plan: %w", err)
	}
	if root.Name == "" {
		var fragments map[string]planNode
		if err := json.Unmarshal([]byte(plan), &fragments); err != nil {
			return nil, fmt.Errorf("failed to read the query's plan: %w", err)
		}
		root = fragments["0"]
	}
	if root.Name != "Output" {
		return nil, fmt.Errorf("failed to read the query's plan: its root is %q, not Output", root.Name)
	}
	names := strings.Split(strings.TrimSuffix(strings.TrimPrefix(root.Descriptor["columnNames"], "["), "]"), ", ")
	if len(names) != len(root.Outputs) {
		return nil, fmt.Errorf("failed to read the query's plan: %d column names for %d columns", len(names), len(root.Outputs))
	}
	cols := make([]sqlparser.Column, len(names))
	for i, name := range names {
		cols[i] = sqlparser.Column{Name: name, Type: root.Outputs[i].Type}
	}
	return cols, nil
}

// TableSchema reads the table's columns with their types and NOT NULL in one information_schema query, for schema
// evolution, finding the table as RelationExists does. A quoted name, or one without a catalog and schema, is read by
// name only. Trino has no primary keys.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	capability, ok := tablename.For("trino")
	if !ok {
		return nil, errors.New("trino table-name capability not found")
	}
	name, err := capability.Parse(tableName, tablename.Defaults{Catalog: c.config.Catalog, Schema: c.config.Schema})
	if err != nil || strings.ContainsAny(tableName, "\"`") || name.Catalog == "" || name.Schema == "" {
		return nil, nil //nolint:nilerr // read by name only
	}
	q := fmt.Sprintf("SELECT column_name, data_type, is_nullable = 'NO' AND COALESCE(column_default, '') = '' "+
		"FROM %s.information_schema.columns WHERE table_schema IN (?, ?) AND table_name IN (?, ?) "+
		"ORDER BY ordinal_position", quoteTrinoIdentifier(name.Catalog))
	rows, err := c.connection.QueryContext(ctx, q, name.Schema, strings.ToLower(name.Schema), name.Table, strings.ToLower(name.Table))
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var col sqlparser.Column
		if err := rows.Scan(&col.Name, &col.Type, &col.Required); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		cols = append(cols, col)
	}
	return cols, rows.Err()
}
