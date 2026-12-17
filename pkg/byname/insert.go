package byname

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// InsertInto is "INSERT INTO <asset> <source>", or by column name when the asset carries its query's names (step 5).
func InsertInto(a *pipeline.Asset, source string) (string, error) {
	return buildInsert(a, a.Name, "", source)
}

// InsertIntoTable is InsertInto with the table written as the platform writes it (Postgres quotes each part).
func InsertIntoTable(a *pipeline.Asset, table, source string) (string, error) {
	return buildInsert(a, table, "", source)
}

// InsertIntoWithSettings is InsertInto with a ClickHouse SETTINGS clause, which goes after the column list.
func InsertIntoWithSettings(a *pipeline.Asset, settings, source string) (string, error) {
	if settings != "" {
		settings = "SETTINGS " + settings
	}
	return buildInsert(a, a.Name, settings, source)
}

// InsertIntoWithClause is InsertInto with a clause that goes after the column list, such as Databricks' REPLACE WHERE.
func InsertIntoWithClause(a *pipeline.Asset, clause, source string) (string, error) {
	return buildInsert(a, a.Name, clause, source)
}

func buildInsert(a *pipeline.Asset, target, clause, source string) (string, error) {
	cols := a.InsertColumns()
	if len(cols) == 0 || !a.SchemaEvolution.IsEnabled() || !types[a.Type] {
		if clause != "" {
			target += " " + clause
		}
		return fmt.Sprintf("INSERT INTO %s %s", target, source), nil
	}
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if err != nil {
		return "", err
	}
	quoted := make([]string, len(cols))
	quote := true
	for i, c := range cols {
		// one identifier each, never split on dots: "event.name" stays one column
		if quoted[i], err = sqlengine.ToIdentifier(c, &quote).SQL(dialect, nil); err != nil {
			return "", fmt.Errorf("quoting the column %q: %w", c, err)
		}
	}
	list := strings.Join(quoted, ", ")
	// The ")" goes on its own line so a trailing "--" comment in the query can't hide it.
	target += " (" + list + ")"
	if clause != "" {
		target += " " + clause
	}
	body, err := withoutTerminator(source, dialect)
	if err != nil {
		return "", err
	}
	// Known gap: a query with both a sequence and a * stays wrapped, so Oracle rejects it (ORA-02287).
	if unwrapped[a.Type] && namesInOrder(body, dialect, cols) {
		return fmt.Sprintf("INSERT INTO %s\n%s", target, body), nil
	}
	alias := "AS q"
	if a.Type == pipeline.AssetTypeOracleQuery {
		alias = "q" // Oracle rejects AS before a table alias
	}
	return fmt.Sprintf("INSERT INTO %s SELECT %s FROM (\n%s\n) %s", target, list, body, alias), nil
}

// unwrapped are the platforms whose subqueries reject valid queries (Oracle: a sequence's NEXTVAL; Postgres: a
// string literal typed as text instead of the column's type), so a query whose own SELECT list gives the names in
// order is inserted as it is, after the column list.
var unwrapped = map[pipeline.AssetType]bool{
	pipeline.AssetTypeOracleQuery:   true,
	pipeline.AssetTypePostgresQuery: true,
	pipeline.AssetTypeRedshiftQuery: true,
}

// namesInOrder reports whether the query names its columns itself (no *), exactly cols in that order.
func namesInOrder(query, dialect string, cols []string) bool {
	names, err := QueryColumns(query, dialect)
	if err != nil || len(names) != len(cols) {
		return false
	}
	for i := range names {
		if names[i] != cols[i] {
			return false
		}
	}
	return true
}

// withoutTerminator cuts the query at its trailing ";" tokens, so a comment after them goes too and it fits in
// "FROM (...)"; a ";" in a string, a quoted name or a comment is not a token.
func withoutTerminator(source, dialect string) (string, error) {
	d, err := sqlengine.GetDialect(dialect)
	if err != nil {
		return "", err
	}
	tokens, err := d.Tokenize(source)
	if err != nil {
		return "", fmt.Errorf("reading the query's end: %w", err)
	}
	runes := []rune(source) // token offsets count characters, not bytes
	cut := len(runes)
	for i := len(tokens) - 1; i >= 0 && tokens[i].Type == sqlengine.TK_SEMICOLON; i-- {
		cut = int(tokens[i].Start)
	}
	return strings.TrimSpace(string(runes[:cut])), nil
}
