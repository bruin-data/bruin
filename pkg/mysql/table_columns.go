package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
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

// requiredColumnsQuery lists a table's NOT NULL columns without a default (auto-increment and generated ones have
// one), with whether each is in the primary key.
const requiredColumnsQuery = `SELECT COLUMN_NAME, COLUMN_KEY = 'PRI'
FROM information_schema.COLUMNS
WHERE TABLE_NAME = ? AND TABLE_SCHEMA = %s AND IS_NULLABLE = 'NO' AND COLUMN_DEFAULT IS NULL
  AND EXTRA NOT LIKE '%%auto_increment%%' AND EXTRA NOT LIKE '%%GENERATED%%'
ORDER BY ORDINAL_POSITION`

// RequiredColumns reads the table's NOT NULL columns without a default from information_schema, only when the query
// leaves out columns. Each column's Type is its whole definition from SHOW CREATE TABLE, made nullable, as MODIFY
// COLUMN takes it: MySQL writes it with every attribute (ON UPDATE, SRID, comment) and escapes it for the session.
// Vitess and PlanetScale, whose information_schema RelationExists doesn't trust either, read none: their insert fails
// as today.
func (c *Client) RequiredColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	switch c.config.(type) {
	case Config, *Config:
	default:
		return nil, nil
	}
	parts := strings.Split(tableName, ".")
	q, args := fmt.Sprintf(requiredColumnsQuery, "DATABASE()"), []any{parts[len(parts)-1]}
	if len(parts) == 2 {
		q, args = fmt.Sprintf(requiredColumnsQuery, "?"), []any{parts[1], parts[0]}
	}
	var cols []sqlparser.Column
	rows, err := c.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	for rows.Next() {
		col := sqlparser.Column{Required: true}
		if err := rows.Scan(&col.Name, &col.PrimaryKey); err != nil {
			return nil, fmt.Errorf("failed to read the NOT NULL columns of table '%s': %w", tableName, err)
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil || len(cols) == 0 {
		return cols, err
	}

	var name, create string
	if err := c.conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+tableName).Scan(&name, &create); err != nil {
		return nil, fmt.Errorf("failed to read the definition of table '%s': %w", tableName, err)
	}
	defs := columnDefinitions(create)
	for i := range cols {
		def, ok := defs[cols[i].Name]
		if !ok {
			return nil, fmt.Errorf("failed to find the column %s in the definition of table '%s'", cols[i].Name, tableName)
		}
		cols[i].Type = def
	}
	return cols, nil
}

// columnDefinitions reads each column's definition from SHOW CREATE TABLE, with its NOT NULL made NULL and MySQL's
// versioned comments (/*!80003 SRID 4326 */) written out, as this server runs them. A column line is "  name
// definition,", the name in backticks, double quotes (ANSI_QUOTES) or bare (sql_quote_show_create=0); quoted text
// (ENUM values, a comment, a default) is skipped when finding NOT NULL.
func columnDefinitions(create string) map[string]string {
	defs := map[string]string{}
	for _, line := range strings.Split(create, "\n") {
		line = strings.TrimSuffix(strings.TrimSpace(line), ",")
		name, def, ok := splitColumnLine(line)
		if !ok {
			continue
		}
		def = versionedComment.ReplaceAllString(def, "$1")
		if at := unquotedIndex(def, " NOT NULL"); at >= 0 {
			def = def[:at] + " NULL" + def[at+len(" NOT NULL"):]
		}
		defs[name] = def
	}
	return defs
}

// versionedComment is a MySQL comment that a server of that version or later runs: /*!80003 SRID 4326 */.
var versionedComment = regexp.MustCompile(`/\*!\d{5}\s*(.*?)\s*\*/`)

// tableLineKeywords start SHOW CREATE TABLE lines that aren't columns, when names are written bare.
var tableLineKeywords = []string{"PRIMARY KEY", "KEY ", "UNIQUE ", "INDEX ", "CONSTRAINT ", "FOREIGN KEY", "FULLTEXT ", "SPATIAL ", "CHECK "}

// splitColumnLine splits a SHOW CREATE TABLE column line into its name and definition.
func splitColumnLine(line string) (string, string, bool) {
	if line == "" {
		return "", "", false
	}
	if q := line[0]; q == '`' || q == '"' {
		for i := 1; i < len(line); i++ {
			if line[i] != q {
				continue
			}
			if i+1 < len(line) && line[i+1] == q {
				i++
				continue
			}
			name := strings.ReplaceAll(line[1:i], string([]byte{q, q}), string(q))
			return name, strings.TrimSpace(line[i+1:]), i+1 < len(line) && line[i+1] == ' '
		}
		return "", "", false
	}
	if line[0] == ')' || strings.HasPrefix(line, "CREATE ") {
		return "", "", false
	}
	for _, k := range tableLineKeywords {
		if strings.HasPrefix(strings.ToUpper(line), k) {
			return "", "", false
		}
	}
	name, def, ok := strings.Cut(line, " ")
	return name, def, ok
}

// unquotedIndex is strings.Index for text outside '...' and "..." literals (with doubled or backslash-escaped quotes).
func unquotedIndex(s, sub string) int {
	var quote byte
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case quote != 0 && c == '\\':
			i++
		case quote != 0 && c == quote:
			if i+1 < len(s) && s[i+1] == quote {
				i++
			} else {
				quote = 0
			}
		case quote == 0 && (c == '\'' || c == '"'):
			quote = c
		case quote == 0 && strings.HasPrefix(s[i:], sub):
			return i
		}
	}
	return -1
}
