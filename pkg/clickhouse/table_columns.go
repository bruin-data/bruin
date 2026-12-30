package clickhouse

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/sqlengine"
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

// TableSchema reads the table's insertable columns from system.columns, for schema evolution. Like ingestr, a NOT
// NULL column the query leaves out becomes Nullable, so it gets NULL rather than its type's default, except key
// columns (ClickHouse refuses to change them), ones with a default, and ones another column's expression uses.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	parts := strings.Split(tableName, ".")
	for _, part := range parts {
		if len(parts) > 2 || !isUnquotedIdentifier(part) {
			return nil, fmt.Errorf("cannot read the columns of table '%s': only database.table or table, unquoted, is supported", tableName)
		}
	}
	database, args := "currentDatabase()", []any{parts[len(parts)-1]}
	if len(parts) == 2 {
		database, args = "?", []any{parts[0], parts[1]}
	}
	rows, err := c.connection.Query(ctx, `SELECT name, type, default_kind, default_expression,
  is_in_sorting_key OR is_in_primary_key OR is_in_partition_key OR is_in_sampling_key
FROM system.columns WHERE database = `+database+` AND table = ? ORDER BY position`, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	used := map[string]bool{}
	usedAll := false
	for rows.Next() {
		var name, typ, kind, expression string
		var key bool
		if err := rows.Scan(&name, &typ, &kind, &expression, &key); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		if expression != "" {
			refs, ok := expressionColumns(expression)
			usedAll = usedAll || !ok
			for _, r := range refs {
				used[r] = true
			}
		}
		if kind == "MATERIALIZED" || kind == "ALIAS" || kind == "EPHEMERAL" {
			continue // not in SELECT * or a positional INSERT
		}
		col := sqlparser.Column{Name: name, Type: typ, PrimaryKey: key}
		if nullable := nullableType(typ); kind == "" && !key && nullable != "" && nullable != typ {
			col.Required = true
			quoted, err := byname.QuoteColumn(name, "clickhouse")
			if err != nil {
				return nil, err
			}
			col.Definition = quoted + " " + nullable
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(cols) == 0 {
		return nil, nil
	}
	for i := range cols {
		if usedAll || used[cols[i].Name] {
			cols[i].Required, cols[i].Definition = false, "" // a NULL would break the expression that uses it
		}
	}
	return cols, nil
}

// expressionColumns are the columns a DEFAULT, MATERIALIZED or ALIAS expression uses, read with main's parser.
func expressionColumns(expression string) ([]string, bool) {
	d, err := sqlengine.GetDialect("clickhouse")
	if err != nil {
		return nil, false
	}
	parsed, err := d.ParseOne("SELECT "+expression, nil)
	if err != nil {
		return nil, false
	}
	var names []string
	for col := range parsed.FindAll(sqlengine.KColumn) {
		names = append(names, col.Name())
	}
	return names, true
}
