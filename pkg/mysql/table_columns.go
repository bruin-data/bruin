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

// TableSchema reads the table's columns in one SHOW CREATE TABLE, for schema evolution: each column's definition as
// MODIFY COLUMN restates it (MySQL escapes it for the session), its type, whether it's NOT NULL without a default, and
// the primary key. Vitess and PlanetScale, whose catalog RelationExists doesn't trust either, read names only.
func (c *Client) TableSchema(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	return byname.ReadSchema(ctx, tableName, c.readTableSchema, c.TableColumnNames)
}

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
	rows, err := conn.QueryContext(ctx, "SHOW CREATE TABLE "+tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the definition of table '%s': %w", tableName, err)
	}
	defer rows.Close()
	if fields, err := rows.Columns(); err != nil || len(fields) != 2 {
		return nil, nil //nolint:nilerr // a view (four fields): read by name only
	}
	var name, create string
	if rows.Next() {
		if err := rows.Scan(&name, &create); err != nil {
			return nil, fmt.Errorf("failed to read the definition of table '%s': %w", tableName, err)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the definition of table '%s': %w", tableName, err)
	}
	return createTableColumns(create), nil
}

// createTableColumns reads SHOW CREATE TABLE's columns in table order, with MySQL's versioned comments
// (/*!80003 SRID 4326 */) written out, as this server runs them. A column line is "  name definition,", the name in
// backticks, double quotes (ANSI_QUOTES) or bare (sql_quote_show_create=0); quoted text (ENUM values, a comment, a
// default) is skipped when reading NOT NULL and DEFAULT.
func createTableColumns(create string) []sqlparser.Column {
	var cols []sqlparser.Column
	keys := map[string]bool{}
	for _, line := range strings.Split(create, "\n") {
		line = strings.TrimSuffix(strings.TrimSpace(line), ",")
		if rest, ok := strings.CutPrefix(line, "PRIMARY KEY ("); ok {
			for _, k := range keyColumns(rest) {
				keys[k] = true
			}
			continue
		}
		name, def, ok := splitColumnLine(line)
		if !ok {
			continue
		}
		def = unwrapVersioned(def)
		padded := def + " "
		required := unquotedIndex(padded, " NOT NULL") >= 0 && unquotedIndex(padded, " DEFAULT ") < 0 &&
			unquotedIndex(padded, " AUTO_INCREMENT") < 0 && unquotedIndex(padded, " GENERATED ALWAYS ") < 0
		cols = append(cols, sqlparser.Column{Name: name, Type: definitionType(def), Definition: def, Required: required})
	}
	for i := range cols {
		cols[i].PrimaryKey = keys[cols[i].Name]
	}
	return cols
}

// keyColumns reads the names in a PRIMARY KEY's list, up to the ")" that closes it: "`a`,`b`(10)) USING BTREE".
func keyColumns(list string) []string {
	var names []string
	depth := 0
	for i := 0; i < len(list); i++ {
		switch c := list[i]; {
		case c == '`' || c == '"':
			var name strings.Builder
			for i++; i < len(list); i++ {
				if list[i] == c {
					if i+1 < len(list) && list[i+1] == c {
						i++
					} else {
						break
					}
				}
				name.WriteByte(list[i])
			}
			if depth == 0 {
				names = append(names, name.String())
			}
		case c == '(':
			depth++
		case c == ')' && depth > 0:
			depth--
		case c == ')':
			return names
		case depth == 0 && c != ',' && c != ' ' && (i == 0 || list[i-1] == ',' || list[i-1] == ' '):
			end := strings.IndexAny(list[i:], ",() ")
			if end < 0 {
				end = len(list) - i
			}
			names = append(names, list[i:i+end])
			i += end - 1
		}
	}
	return names
}

// definitionAttributes start the part of a column definition after its type.
var definitionAttributes = []string{
	"CHARACTER SET", "COLLATE", "NOT NULL", "NULL", "DEFAULT", "AUTO_INCREMENT", "COMMENT",
	"GENERATED", "ON UPDATE", "SRID", "INVISIBLE", "VISIBLE", "STORAGE", "COLUMN_FORMAT", "ENGINE_ATTRIBUTE", "SECONDARY_ENGINE_ATTRIBUTE",
}

// definitionType is the type a column definition starts with: "int unsigned", "enum('a','b')", "varchar(20)".
func definitionType(def string) string {
	padded := def + " "
	end := len(def)
	for _, a := range definitionAttributes {
		if i := unquotedIndex(padded, " "+a+" "); i >= 0 && i < end {
			end = i
		}
	}
	return strings.TrimSpace(def[:end])
}

// nullableDefinition is a column definition with its NOT NULL, outside quoted text, made NULL.
func nullableDefinition(def string) string {
	if at := unquotedIndex(def, " NOT NULL"); at >= 0 {
		return def[:at] + " NULL" + def[at+len(" NOT NULL"):]
	}
	return def
}

// unwrapVersioned writes out the versioned comments outside quoted text: /*!80003 SRID 4326 */ is SRID 4326.
func unwrapVersioned(def string) string {
	var b strings.Builder
	for {
		at := unquotedIndex(def, "/*!")
		if at < 0 {
			b.WriteString(def)
			return b.String()
		}
		loc := versionedComment.FindStringSubmatchIndex(def[at:])
		if loc == nil || loc[0] != 0 {
			b.WriteString(def)
			return b.String()
		}
		b.WriteString(def[:at])
		b.WriteString(def[at+loc[2] : at+loc[3]])
		def = def[at+loc[1]:]
	}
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

// unquotedIndex is a case-insensitive strings.Index for text outside '...' and "..." literals (with doubled or backslash-escaped quotes).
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
		case quote == 0 && len(s)-i >= len(sub) && strings.EqualFold(s[i:i+len(sub)], sub):
			return i
		}
	}
	return -1
}
