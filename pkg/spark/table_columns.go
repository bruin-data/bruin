package spark

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; LIMIT 0 resolves the name as the INSERT does and reads no rows.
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

// QueryColumns describes the query's output columns and their types without running it.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return query.DescribeQueryColumns(ctx, c.Select, q)
}

// TableSchema reads the table's columns, which are NOT NULL and the primary key from SHOW CREATE TABLE, for schema
// evolution: over Thrift a query's schema reports every column as nullable.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	conn, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx, "SHOW CREATE TABLE "+quoteIdentifier(tableName))
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var create string
	if rows.Next() {
		err = rows.Scan(&create)
	} else if err = rows.Err(); err == nil {
		err = errors.New("SHOW CREATE TABLE returned no rows")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	// Over Thrift the driver's strings point into buffers it reuses once the rows close.
	cols, err := createTableColumns(strings.Clone(create))
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return cols, nil
}

// createTableColumns reads a CREATE TABLE's columns in table order. Required is a top-level NOT NULL without a
// default, generation or identity, which the table fills in.
func createTableColumns(create string) ([]sqlparser.Column, error) {
	dialect, err := sqlengine.GetDialect("spark")
	if err != nil {
		return nil, err
	}
	parsed, err := dialect.ParseOne(create, nil)
	if err != nil {
		return nil, err
	}
	schema := parsed.This()
	if !parsed.IsA(sqlengine.KCreate) || !strings.EqualFold(parsed.ArgS("kind"), "TABLE") || schema == nil || !schema.IsA(sqlengine.KSchema) {
		return nil, errors.New("SHOW CREATE TABLE didn't return a table's columns")
	}
	keys := map[string]bool{}
	for _, item := range schema.Expressions() {
		if pk := item.Find(sqlengine.KPrimaryKey); pk != nil && !item.IsA(sqlengine.KColumnDef) {
			for _, k := range pk.Expressions() {
				keys[k.Name()] = true
			}
		}
	}
	var cols []sqlparser.Column
	for _, item := range schema.Expressions() {
		if !item.IsA(sqlengine.KColumnDef) {
			continue
		}
		col := sqlparser.Column{Name: item.Name(), PrimaryKey: keys[item.Name()]}
		if kind := item.ArgE("kind"); kind != nil {
			col.Type, _ = kind.SQL("spark", nil)
		}
		notNull, filled := false, false
		for _, constraint := range item.ArgL("constraints") {
			switch constraint.ArgE("kind").Kind() {
			case sqlengine.KNotNullColumnConstraint:
				notNull = !constraint.ArgE("kind").ArgB("allow_null")
			case sqlengine.KPrimaryKeyColumnConstraint:
				col.PrimaryKey = true
			case sqlengine.KDefaultColumnConstraint, sqlengine.KComputedColumnConstraint, sqlengine.KGeneratedAsIdentityColumnConstraint:
				filled = true
			default:
			}
		}
		col.Required = notNull && !filled
		cols = append(cols, col)
	}
	return cols, nil
}
