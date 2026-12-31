package mssql

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jmoiron/sqlx"
)

// TableColumnNames reads a table's column names in table order for SQL Server and Synapse. Only a failed read asks
// RelationExists; TOP 0 quotes the name, as lineage gives [Order Details] without its brackets.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumnNames, db.RelationExists)
}

func (db *DB) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "SELECT TOP 0 * FROM " + QuoteIdentifier(tableName)})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns describes the query's output columns and their types without running it, for SQL Server and Synapse.
func (db *DB) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	return DescribeQuery(ctx, db.conn, q)
}

// DescribeQuery asks sp_describe_first_result_set for a T-SQL query's columns and their types; it doesn't run it.
func DescribeQuery(ctx context.Context, conn *sqlx.DB, q string) ([]sqlparser.Column, error) {
	// inlined, not a parameter: the client's mssql driver name doesn't take @p1
	rows, err := conn.QueryContext(ctx, "EXEC sp_describe_first_result_set @tsql = N'"+strings.ReplaceAll(q, "'", "''")+"'")
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer rows.Close()
	cols := []sqlparser.Column{}
	for rows.Next() {
		row := map[string]any{}
		if err := sqlx.MapScan(rows, row); err != nil {
			return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
		}
		if hidden, _ := row["is_hidden"].(bool); hidden {
			continue
		}
		name, _ := row["name"].(string)
		typ, _ := row["system_type_name"].(string)
		cols = append(cols, sqlparser.Column{Name: name, Type: typ})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	return cols, nil
}

// tableSchemaQuery lists a table's columns with type parts, collation, NOT NULL without a default (server-filled
// columns have one), primary key and whether SELECT * leaves it out (HIDDEN, or sparse behind a column set); {db} is a
// three-part name's database, the table found as ObjectExists finds it.
const tableSchemaQuery = `SELECT c.name, t.name, c.max_length, c.precision, c.scale, COALESCE(c.collation_name, ''),
  CASE WHEN c.is_nullable = 0 AND c.default_object_id = 0 AND c.is_identity = 0 AND c.is_computed = 0
    AND c.system_type_id <> 189{generated} THEN 1 ELSE 0 END,
  CASE WHEN pk.column_id IS NULL THEN 0 ELSE 1 END, {hidden}
FROM {db}sys.columns c JOIN {db}sys.types t ON t.user_type_id = c.user_type_id
LEFT JOIN (SELECT ic.object_id, ic.column_id FROM {db}sys.indexes i
    JOIN {db}sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
    WHERE i.is_primary_key = 1) pk ON pk.object_id = c.object_id AND pk.column_id = c.column_id
WHERE c.object_id = COALESCE(OBJECT_ID({name}), OBJECT_ID({quoted}))
ORDER BY c.column_id`

// TableSchema reads the table's columns with their types, NOT NULL and primary key in one catalog query, for schema
// evolution. Each column's Definition is its type with its collation, as ALTER COLUMN restates it.
func (db *DB) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, db.readTableSchema, db.TableColumnNames)
}

func (db *DB) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	quoted := QuoteIdentifier(tableName)
	catalog := ""
	if parts := strings.Split(quoted, "."); len(parts) == 3 {
		catalog = parts[0] + "."
	}
	generated := " AND c.generated_always_type = 0" // read from the table's own database, as {db}sys.columns is
	hidden := "CASE WHEN c.is_hidden = 1 OR c.is_sparse = 1 AND EXISTS (SELECT 1 FROM " + catalog +
		"sys.columns s WHERE s.object_id = c.object_id AND s.is_column_set = 1) THEN 1 ELSE 0 END"
	if db.config != nil && db.config.Synapse {
		generated, hidden = "", "0" // a dedicated SQL pool has no GENERATED ALWAYS, hidden or sparse columns
	}
	q := strings.NewReplacer("{db}", catalog, "{name}", sqlStringLiteral(tableName), "{quoted}", sqlStringLiteral(quoted),
		"{generated}", generated, "{hidden}", hidden).Replace(tableSchemaQuery)
	rows, err := db.conn.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var required, primaryKey, hidden, length, precision, scale int
		var name, typ, collation string
		if err := rows.Scan(&name, &typ, &length, &precision, &scale, &collation, &required, &primaryKey, &hidden); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		col := sqlparser.Column{Name: name, Type: tsqlType(typ, length, precision, scale), Required: required == 1, PrimaryKey: primaryKey == 1, Hidden: hidden == 1}
		col.Definition = col.Type
		if collation != "" {
			col.Definition += " COLLATE " + collation
		}
		cols = append(cols, col)
	}
	return cols, rows.Err()
}

// tsqlType writes a column's type from sys.columns as a definition takes it: a length in characters (MAX for -1),
// precision and scale, or the fractional seconds.
func tsqlType(typ string, length, precision, scale int) string {
	switch strings.ToLower(typ) {
	case "varchar", "char", "varbinary", "binary":
		if length < 0 {
			return typ + "(MAX)"
		}
		return fmt.Sprintf("%s(%d)", typ, length)
	case "nvarchar", "nchar":
		if length < 0 {
			return typ + "(MAX)"
		}
		return fmt.Sprintf("%s(%d)", typ, length/2)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d, %d)", typ, precision, scale)
	case "datetime2", "datetimeoffset", "time":
		return fmt.Sprintf("%s(%d)", typ, scale)
	}
	return typ
}
