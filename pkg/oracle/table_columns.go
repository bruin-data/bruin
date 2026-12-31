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

// tableSchemaQuery lists a table's columns with their type parts, whether each is NOT NULL without a default
// (identity columns have one), whether it is in the primary key and whether it is INVISIBLE (no column_id), for the
// current schema or the one the name gives.
const tableSchemaQuery = `WITH t AS (SELECT UPPER(:1) AS name, %s AS owner FROM dual)
SELECT c.column_name, c.data_type, c.data_precision, c.data_scale, c.char_length, c.char_used,
  CASE WHEN c.nullable = 'N' AND c.data_default IS NULL AND c.identity_column = 'NO' THEN 1 ELSE 0 END,
  CASE WHEN pk.column_name IS NULL THEN 0 ELSE 1 END, CASE WHEN c.column_id IS NULL THEN 1 ELSE 0 END
FROM t JOIN all_tab_columns c ON c.table_name = t.name AND c.owner = t.owner
LEFT JOIN (SELECT kc.column_name FROM t
    JOIN all_constraints k ON k.owner = t.owner AND k.table_name = t.name AND k.constraint_type = 'P'
    JOIN all_cons_columns kc ON kc.owner = k.owner AND kc.constraint_name = k.constraint_name) pk
  ON pk.column_name = c.column_name
ORDER BY c.column_id`

// TableSchema reads the table's columns with their types, NOT NULL and primary key in one catalog query, for schema
// evolution.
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
		var required, primaryKey, hidden int
		if err := rows.Scan(&name, &dataType, &precision, &scale, &charLength, &charUsed, &required, &primaryKey, &hidden); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		cols = append(cols, sqlparser.Column{Name: name, Type: oracleType(dataType, precision, scale, charLength, charUsed), Required: required == 1, PrimaryKey: primaryKey == 1, Hidden: hidden == 1})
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
