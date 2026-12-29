package oracle

import (
	"context"
	"database/sql"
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

// tableSchemaQuery lists a table's columns with their type parts and whether each is NOT NULL without a default
// (identity columns have one), for the current schema or the one the name gives.
const tableSchemaQuery = `SELECT c.column_name, c.data_type, c.data_precision, c.data_scale, c.char_length, c.char_used,
  CASE WHEN c.nullable = 'N' AND c.data_default IS NULL AND c.identity_column = 'NO' THEN 1 ELSE 0 END
FROM all_tab_columns c
WHERE c.table_name = UPPER(:1) AND c.owner = %s
ORDER BY c.column_id`

// TableSchema reads the table's columns with their types and NOT NULL in one catalog query, for schema evolution. A
// primary key column comes back required: Oracle refuses to make it nullable (ORA-01451).
func (db *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, db.readTableSchema, db.TableColumnNames)
}

func (db *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	q, args := fmt.Sprintf(tableSchemaQuery, "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"), []any{tableName}
	if schema, table, qualified := strings.Cut(tableName, "."); qualified {
		q, args = fmt.Sprintf(tableSchemaQuery, "UPPER(:2)"), []any{table, schema}
	}
	rows, err := db.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var name, dataType string
		var precision, scale, charLength sql.NullInt64
		var charUsed sql.NullString
		var required int
		if err := rows.Scan(&name, &dataType, &precision, &scale, &charLength, &charUsed, &required); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		cols = append(cols, sqlparser.Column{Name: name, Type: oracleType(dataType, precision, scale, charLength, charUsed), Required: required == 1})
	}
	return cols, rows.Err()
}

// oracleType writes a column's type as Oracle's DDL does: NUMBER(10,2), VARCHAR2(20 CHAR), DATE.
func oracleType(dataType string, precision, scale, charLength sql.NullInt64, charUsed sql.NullString) string {
	switch {
	case dataType == "NUMBER" && precision.Valid:
		return fmt.Sprintf("NUMBER(%d,%d)", precision.Int64, scale.Int64)
	case strings.Contains(dataType, "CHAR") && charLength.Valid && charLength.Int64 > 0:
		unit := " BYTE"
		if charUsed.String == "C" {
			unit = " CHAR"
		}
		if strings.HasPrefix(dataType, "N") {
			unit = "" // NCHAR and NVARCHAR2 lengths are always in characters
		}
		return fmt.Sprintf("%s(%d%s)", dataType, charLength.Int64, unit)
	}
	return dataType
}
