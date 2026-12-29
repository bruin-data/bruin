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

// requiredColumnsQuery lists a table's NOT NULL columns without a default, with whether each is in the primary key, and
// the type and collation ALTER COLUMN restates. Identity, computed, rowversion and GENERATED ALWAYS columns are filled
// by the server, so they aren't required. The table is found as ObjectExists finds it (the name as written, else with
// every part quoted), and {db} reads the catalog of a three-part name's database.
const requiredColumnsQuery = `SELECT c.name,
  CASE WHEN EXISTS (SELECT 1 FROM {db}sys.index_columns ic JOIN {db}sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
    WHERE i.is_primary_key = 1 AND ic.object_id = c.object_id AND ic.column_id = c.column_id) THEN 1 ELSE 0 END,
  t.name, c.max_length, c.precision, c.scale, COALESCE(c.collation_name, '')
FROM {db}sys.columns c JOIN {db}sys.types t ON t.user_type_id = c.user_type_id
WHERE c.object_id = COALESCE(OBJECT_ID({name}), OBJECT_ID({quoted}))
  AND c.is_nullable = 0 AND c.default_object_id = 0 AND c.is_identity = 0 AND c.is_computed = 0
  AND c.system_type_id <> 189{generated}
ORDER BY c.column_id`

// synapseEdition is SERVERPROPERTY('EngineEdition') on a Synapse dedicated SQL pool, which has no COLUMNPROPERTY and
// no GENERATED ALWAYS columns.
const synapseEdition = 6

// RequiredColumns reads the table's NOT NULL columns without a default from sys.columns, only when the query leaves out
// columns. Each column's Type is its type as ALTER COLUMN takes it, with its collation.
func (db *DB) RequiredColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	quoted := QuoteIdentifier(tableName)
	catalog := ""
	if parts := strings.Split(quoted, "."); len(parts) == 3 {
		catalog = parts[0] + "."
	}
	var edition int
	if err := db.conn.QueryRowContext(ctx, "SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT)").Scan(&edition); err != nil {
		return nil, fmt.Errorf("failed to read the server's edition: %w", err)
	}
	generated := " AND COALESCE(COLUMNPROPERTY(c.object_id, c.name, 'GeneratedAlwaysType'), 0) = 0"
	if edition == synapseEdition {
		generated = ""
	}
	q := strings.NewReplacer("{db}", catalog, "{name}", sqlStringLiteral(tableName), "{quoted}", sqlStringLiteral(quoted),
		"{generated}", generated).Replace(requiredColumnsQuery)
	rows, err := db.conn.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var key, length, precision, scale int
		var typ, collation string
		col := sqlparser.Column{Required: true}
		if err := rows.Scan(&col.Name, &key, &typ, &length, &precision, &scale, &collation); err != nil {
			return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
		}
		col.PrimaryKey = key == 1
		col.Type = tsqlType(typ, length, precision, scale)
		if collation != "" {
			col.Type += " COLLATE " + collation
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
