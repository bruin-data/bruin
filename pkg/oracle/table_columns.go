package oracle

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT resolves the name as the INSERT does, synonyms included.
func (db *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + tableName + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// requiredColumnsQuery lists a table's NOT NULL columns without a default (identity columns have one), with whether
// each is in the primary key. The owner is the current schema, or the given one, as RelationExists finds the table.
const requiredColumnsQuery = `SELECT c.column_name,
  CASE WHEN EXISTS (SELECT 1 FROM all_constraints k JOIN all_cons_columns kc ON kc.owner = k.owner AND kc.constraint_name = k.constraint_name
    WHERE k.constraint_type = 'P' AND k.owner = c.owner AND k.table_name = c.table_name AND kc.column_name = c.column_name) THEN 1 ELSE 0 END
FROM all_tab_columns c
WHERE c.nullable = 'N' AND c.data_default IS NULL AND c.identity_column = 'NO'
  AND c.table_name = UPPER(:1) AND c.owner = %s
ORDER BY c.column_id`

// RequiredColumns reads the table's NOT NULL columns without a default from all_tab_columns, only when the query
// leaves out columns.
func (db *Client) RequiredColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	q, args := fmt.Sprintf(requiredColumnsQuery, "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"), []any{tableName}
	if schema, table, qualified := strings.Cut(tableName, "."); qualified {
		q, args = fmt.Sprintf(requiredColumnsQuery, "UPPER(:2)"), []any{table, schema}
	}
	rows, err := db.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var key int
		col := sqlparser.Column{Required: true}
		if err := rows.Scan(&col.Name, &key); err != nil {
			return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
		}
		col.PrimaryKey = key == 1
		cols = append(cols, col)
	}
	return cols, rows.Err()
}
