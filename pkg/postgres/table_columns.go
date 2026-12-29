package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT quotes the name as the materializer does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.relationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + QuoteIdentifier(tableName) + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns returns a query's output columns with their types: a no-row read gives each column's type id, and
// format_type writes it as DDL does (numeric(10,2), text[]).
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	rows, err := c.connection.Query(ctx, "SELECT * FROM (\n"+q+"\n) AS q WHERE 1 = 0")
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query: %w", err)
	}
	fields := rows.FieldDescriptions()
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query: %w", err)
	}
	if len(fields) == 0 {
		return nil, nil
	}
	// copied first: the fields live in the connection's buffer, which the next query reuses
	cols := make([]sqlparser.Column, len(fields))
	types := make([]string, len(fields))
	for i, f := range fields {
		cols[i].Name = f.Name
		types[i] = fmt.Sprintf("format_type(%d, %d)", f.DataTypeOID, f.TypeModifier)
	}
	res, err := c.Select(ctx, &query.Query{Query: "SELECT " + strings.Join(types, ", ")})
	if err != nil {
		return nil, fmt.Errorf("failed to read the query's column types: %w", err)
	}
	if len(res) != 1 || len(res[0]) != len(cols) {
		return nil, fmt.Errorf("failed to read the query's column types: got %d rows for %d columns", len(res), len(cols))
	}
	for i := range cols {
		cols[i].Type, _ = res[0][i].(string)
	}
	return cols, nil
}

// relationExists counts a table in another Redshift database as there, so a failed read of it is an error.
func (c *Client) relationExists(ctx context.Context, tableName string) (bool, error) {
	if c.inOtherRedshiftDatabase(tableName) {
		return true, nil
	}
	return c.RelationExists(ctx, tableName)
}

// inOtherRedshiftDatabase: a source read across databases, which RelationExists can't see. Only a source can be
// there (Redshift can't write to another database), so it is read directly and a missing table is an error.
func (c *Client) inOtherRedshiftDatabase(tableName string) bool {
	_, redshift := c.config.(RedShiftConfig)
	parts := strings.Split(tableName, ".")
	return redshift && len(parts) == 3 && !strings.Contains(tableName, `"`) && !strings.EqualFold(parts[0], c.config.GetDatabase())
}

// tableSchemaQuery lists a table's columns with their types and whether each is NOT NULL without a default (identity
// and generated columns have one); to_regclass finds the table as the insert does, through the search path.
const tableSchemaQuery = `SELECT a.attname, format_type(a.atttypid, a.atttypmod),
  a.attnotnull AND NOT a.atthasdef AND a.attidentity = '' AND a.attgenerated = ''
FROM pg_attribute a
WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum`

// TableSchema reads the table's columns with their types and NOT NULL in one catalog query, for schema evolution.
// Redshift reads names only. A primary key column comes back required: Postgres refuses to drop its NOT NULL.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	if _, redshift := c.config.(RedShiftConfig); redshift {
		return nil, nil
	}
	rows, err := c.connection.Query(ctx, tableSchemaQuery, QuoteIdentifier(tableName))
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
