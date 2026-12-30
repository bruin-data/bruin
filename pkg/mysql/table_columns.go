package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. Only a failed read asks
// RelationExists; the SELECT resolves the name as the INSERT does and reads no rows.
func (c *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	return byname.ReadColumns(ctx, tableName, c.readColumnNames, c.RelationExists)
}

func (c *Client) readColumnNames(ctx context.Context, tableName string) ([]string, error) {
	res, err := c.SelectWithSchema(ctx, &query.Query{Query: "SELECT * FROM " + tableName + " WHERE 1 = 0"})
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return res.Columns, nil
}

// QueryColumns describes the query's output columns and their types without reading rows: MySQL can't describe a
// query, so an empty temporary table is created from it (LIMIT 0 isn't executed), read and dropped, on one connection.
func (c *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	if err := c.initializeDB(ctx); err != nil {
		return nil, err
	}
	conn, err := c.conn.Connx(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tmp := "__bruin_describe_" + helpers.PrefixGenerator()
	create := "CREATE TEMPORARY TABLE " + tmp + " AS SELECT * FROM (\n" + strings.TrimSuffix(strings.TrimSpace(q), ";") + "\n) AS q LIMIT 0"
	if _, err := conn.ExecContext(ctx, create); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer conn.ExecContext(context.WithoutCancel(ctx), "DROP TEMPORARY TABLE IF EXISTS "+tmp) //nolint:errcheck // a temporary table dies with its session
	rows, err := conn.QueryContext(ctx, "SHOW COLUMNS FROM "+tmp)
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	defer rows.Close()
	cols := []sqlparser.Column{}
	for rows.Next() {
		var name, typ, null, key, extra string
		var def sql.NullString
		if err := rows.Scan(&name, &typ, &null, &key, &def, &extra); err != nil { // SHOW COLUMNS' six columns
			return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
		}
		cols = append(cols, sqlparser.Column{Name: name, Type: typ})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	return cols, nil
}

// TableSchema reads the table's columns from information_schema in one query, for schema evolution: each column's
// type, whether it's NOT NULL without a default, whether it's in the primary key, and the definition MODIFY COLUMN
// makes it nullable with. A view, or Vitess and PlanetScale (whose catalog RelationExists doesn't trust either), read
// names only.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

// tableSchemaQuery reads the base table's columns in table order, with the primary key from STATISTICS' PRIMARY index
// (COLUMN_KEY also says PRI for a UNIQUE NOT NULL index when there's no primary key; KEY_COLUMN_USAGE is slow to join).
const tableSchemaQuery = `SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE, c.IS_NULLABLE = 'YES', c.COLUMN_DEFAULT IS NOT NULL,
  c.EXTRA, c.CHARACTER_SET_NAME, c.COLLATION_NAME, c.COLUMN_COMMENT, k.COLUMN_NAME IS NOT NULL, @@SESSION.sql_mode
FROM information_schema.COLUMNS c
JOIN information_schema.TABLES t
  ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME AND t.TABLE_TYPE = 'BASE TABLE'
LEFT JOIN information_schema.STATISTICS k
  ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME AND k.COLUMN_NAME = c.COLUMN_NAME
  AND k.INDEX_NAME = 'PRIMARY'
WHERE c.TABLE_SCHEMA = %s AND c.TABLE_NAME = ?
ORDER BY c.ORDINAL_POSITION`

func (c *Client) readTableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	switch c.config.(type) {
	case Config, *Config:
	default:
		return nil, nil
	}
	if err := c.initializeDB(ctx); err != nil {
		return nil, err
	}
	conn, done, err := c.queryConnection(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	q, args := fmt.Sprintf(tableSchemaQuery, "DATABASE()"), []any{tableName}
	if schema, table, qualified := strings.Cut(tableName, "."); qualified {
		q, args = fmt.Sprintf(tableSchemaQuery, "?"), []any{schema, table}
	}
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	var cols []sqlparser.Column
	for rows.Next() {
		var f columnFields
		var charset, collation sql.NullString
		var sqlMode string
		if err := rows.Scan(&f.name, &f.dataType, &f.columnType, &f.nullable, &f.hasDefault, &f.extra, &charset, &collation,
			&f.comment, &f.primaryKey, &sqlMode); err != nil {
			return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
		}
		f.charset, f.collation = charset.String, collation.String
		f.backslashEscapes = !strings.Contains(strings.ToUpper(sqlMode), "NO_BACKSLASH_ESCAPES")
		cols = append(cols, f.column())
	}
	return cols, rows.Err()
}

// columnFields is one information_schema.COLUMNS row.
type columnFields struct {
	name, dataType, columnType, extra, charset, collation, comment string
	nullable, hasDefault, primaryKey, backslashEscapes             bool
}

// onUpdate reads EXTRA for a column without a default, auto-increment or generation: "", "on update
// CURRENT_TIMESTAMP(3)", "INVISIBLE", or both.
var onUpdate = regexp.MustCompile(`(?i)^(?:on update (\S+))?\s*(INVISIBLE)?$`)

var spatialTypes = []string{"geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection", "geomcollection"}

func (f columnFields) column() sqlparser.Column {
	extra := strings.ToLower(f.extra)
	generated := strings.Contains(extra, "auto_increment") || strings.Contains(extra, "generated")
	col := sqlparser.Column{
		Name: f.name, Type: f.columnType, PrimaryKey: f.primaryKey,
		Required: !f.nullable && !f.hasDefault && !generated,
	}
	if col.Required {
		col.Definition = f.nullableDefinition()
	}
	return col
}

// nullableDefinition restates the column for MODIFY COLUMN with NULL: type, character set and collation, NULL, ON
// UPDATE, INVISIBLE and comment. It's empty for what it can't restate: a spatial type (its SRID isn't listed) or
// anything else in EXTRA.
func (f columnFields) nullableDefinition() string {
	m := onUpdate.FindStringSubmatch(strings.TrimSpace(f.extra))
	if m == nil || slices.Contains(spatialTypes, strings.ToLower(f.dataType)) {
		return ""
	}
	def := f.columnType
	if f.charset != "" {
		def += " CHARACTER SET " + f.charset
	}
	if f.collation != "" {
		def += " COLLATE " + f.collation
	}
	def += " NULL"
	if m[1] != "" {
		def += " ON UPDATE " + m[1]
	}
	if m[2] != "" {
		def += " INVISIBLE"
	}
	if f.comment != "" {
		comment := f.comment
		if f.backslashEscapes {
			comment = strings.ReplaceAll(comment, `\`, `\\`)
		}
		def += " COMMENT '" + strings.ReplaceAll(comment, "'", "''") + "'"
	}
	return def
}
