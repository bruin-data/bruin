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

// requiredColumnsQuery lists a table's NOT NULL columns without a default (identity columns have one), with whether
// each is in the primary key; names compare case-insensitively, as RelationExists finds the table.
const requiredColumnsQuery = `SELECT c.column_name,
  EXISTS (SELECT 1 FROM v_catalog.primary_keys k WHERE k.table_id = c.table_id AND k.column_name = c.column_name)
FROM v_catalog.columns c
WHERE NOT c.is_nullable AND c.column_default IS NULL AND NOT c.is_identity
  AND LOWER(c.table_name) = LOWER(?) AND LOWER(c.table_schema) = LOWER(%s)
ORDER BY c.ordinal_position`

// RequiredColumns reads the table's NOT NULL columns without a default from v_catalog, only when the query leaves out
// columns.
func (db *DB) RequiredColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	parts := strings.Split(tableName, ".")
	q, args := fmt.Sprintf(requiredColumnsQuery, "CURRENT_SCHEMA()"), []any{parts[len(parts)-1]}
	if len(parts) == 2 {
		q, args = fmt.Sprintf(requiredColumnsQuery, "?"), []any{parts[1], parts[0]}
	}
	rows, err := db.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		col := sqlparser.Column{Required: true}
		if err := rows.Scan(&col.Name, &col.PrimaryKey); err != nil {
			return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
		}
		cols = append(cols, col)
	}
	return cols, rows.Err()
}
