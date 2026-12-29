package snowflake

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/snowflakedb/gosnowflake/v2"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; DESCRIBE reads the name as the INSERT does.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	cols, err := db.TableColumns(ctx, tableName)
	if err != nil || cols == nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names, nil
}

// TableColumns is TableColumnNames with each column's type, from the same DESCRIBE TABLE.
func (db *DB) TableColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadColumns(ctx, tableName, db.readColumns, db.RelationExists)
}

func (db *DB) readColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	res, err := db.SelectWithSchema(ctx, &query.Query{Query: "DESCRIBE TABLE " + tableName})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	col := slices.IndexFunc(res.Columns, func(c string) bool { return strings.EqualFold(c, "name") })
	typ := slices.IndexFunc(res.Columns, func(c string) bool { return strings.EqualFold(c, "type") })
	field := func(name string) func(row []any) string {
		i := slices.IndexFunc(res.Columns, func(c string) bool { return strings.EqualFold(c, name) })
		return func(row []any) string {
			if i < 0 || i >= len(row) {
				return ""
			}
			v, _ := row[i].(string)
			return v
		}
	}
	null, def, key := field("null?"), field("default"), field("primary key")
	cols := make([]sqlparser.Column, 0, len(res.Rows))
	for _, row := range res.Rows {
		if col >= 0 && col < len(row) {
			if name, ok := row[col].(string); ok {
				c := sqlparser.Column{Name: name}
				if typ >= 0 && typ < len(row) {
					c.Type, _ = row[typ].(string)
				}
				c.Required = null(row) == "N" && def(row) == "" // NOT NULL without a default
				c.PrimaryKey = key(row) == "Y"
				cols = append(cols, c)
			}
		}
	}
	return cols, nil
}

// QueryColumns returns a query's output columns with their types without running it: Snowflake only compiles a
// describe-only request, so no warehouse is used.
func (db *DB) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	if err := db.initializeDB(ctx); err != nil {
		return nil, err
	}
	rows, err := db.conn.QueryContext(gosnowflake.WithDescribeOnly(ctx), q)
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query: %w", err)
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query: %w", err)
	}
	cols := make([]sqlparser.Column, len(types))
	for i, t := range types {
		cols[i] = sqlparser.Column{Name: t.Name(), Type: snowflakeType(t)}
	}
	return cols, nil
}

// snowflakeType is the SQL type for a column the driver describes: it reports FIXED, TEXT and REAL for NUMBER,
// VARCHAR and FLOAT.
func snowflakeType(t *sql.ColumnType) string {
	name := strings.ToUpper(t.DatabaseTypeName())
	switch name {
	case "FIXED":
		if p, s, ok := t.DecimalSize(); ok {
			return fmt.Sprintf("NUMBER(%d,%d)", p, s)
		}
		return "NUMBER"
	case "TEXT":
		if n, ok := t.Length(); ok && n > 0 {
			return fmt.Sprintf("VARCHAR(%d)", n)
		}
		return "VARCHAR"
	case "REAL":
		return "FLOAT"
	case "BINARY":
		if n, ok := t.Length(); ok && n > 0 {
			return fmt.Sprintf("BINARY(%d)", n)
		}
		return name
	case "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ", "TIME":
		if _, s, ok := t.DecimalSize(); ok {
			return fmt.Sprintf("%s(%d)", name, s)
		}
		return name
	default:
		return name
	}
}
