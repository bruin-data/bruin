package vertica

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT resolves the name as the INSERT does and reads no rows.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + tableName + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// tableSchemaQuery lists a table's columns with their types, whether each is NOT NULL without a default, whether it
// is in the primary key, and its schema. The catalog writes ” for no default (NULL for an identity column, left out
// apart). Names compare case-insensitively, as RelationExists finds the table.
const tableSchemaQuery = `SELECT c.column_name, c.data_type,
  NOT c.is_nullable AND COALESCE(c.column_default, '') = '' AND NOT c.is_identity,
  pk.column_name IS NOT NULL,
  c.table_schema
FROM v_catalog.columns c
LEFT JOIN v_catalog.primary_keys pk
  ON pk.table_schema = c.table_schema AND pk.table_name = c.table_name AND pk.column_name = c.column_name
WHERE LOWER(c.table_name) = LOWER(?)%s
ORDER BY c.ordinal_position`

// TableSchema reads the table's columns with their types, NOT NULL and primary key in one catalog query, for schema
// evolution. A
// name without its schema has to be in one schema only: Bruin can't follow the session's search path here.
func (db *DB) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, db.readTableSchema, db.TableColumnNames)
}

func (db *DB) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	parts := strings.Split(tableName, ".")
	q, args := fmt.Sprintf(tableSchemaQuery, ""), []any{parts[len(parts)-1]}
	if len(parts) == 2 {
		q, args = fmt.Sprintf(tableSchemaQuery, " AND LOWER(c.table_schema) = LOWER(?)"), []any{parts[1], parts[0]}
	}
	rows, err := db.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	schemas := map[string]bool{}
	for rows.Next() {
		var schema string
		var col sqlparser.Column
		if err := rows.Scan(&col.Name, &col.Type, &col.Required, &col.PrimaryKey, &schema); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		schemas[strings.ToLower(schema)] = true
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	if len(schemas) > 1 {
		return nil, fmt.Errorf("table '%s' is in more than one schema; name it with its schema", tableName)
	}
	return cols, nil
}
