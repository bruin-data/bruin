package byname

import (
	"fmt"
	"slices"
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
	list, selected, wrapped, ok, err := byName(a, source)
	if err != nil {
		return "", err
	}
	if !ok {
		if clause != "" {
			target += " " + clause
		}
		return fmt.Sprintf("INSERT INTO %s %s", target, source), nil
	}
	target += " " + list
	if clause != "" {
		target += " " + clause
	}
	if !wrapped {
		return fmt.Sprintf("INSERT INTO %s\n%s", target, selected), nil
	}
	return fmt.Sprintf("INSERT INTO %s %s", target, selected), nil
}

// ByName returns the insert's column list "(a, b)" and its source by name, for builders that write their own INSERT;
// ok is false when the asset inserts by position.
func ByName(a *pipeline.Asset, source string) (list, selected string, ok bool, err error) {
	list, selected, _, ok, err = byName(a, source)
	return list, selected, ok, err
}

// WritesQueryColumns reports whether a merge or SCD2 writes the query's columns (schema evolution on) rather than
// the declared ones: the check names them only when the platform adds columns.
func WritesQueryColumns(a *pipeline.Asset) bool {
	return len(a.InsertColumns()) > 0 && a.Materialization.SchemaEvolution.IsEnabled()
}

// SCD2Columns are the history columns SCD2 writes itself, left out of the query's columns.
var SCD2Columns = []string{"_valid_from", "_valid_until", "_is_current"}

// SCD2InsertColumns gives the columns an SCD2 insert writes and their values: with schema evolution on, the query's
// columns (the platform's history columns left out) read from source; otherwise cols and values as given.
func SCD2InsertColumns(a *pipeline.Asset, cols, values []string, source string) ([]string, []string, error) {
	if !WritesQueryColumns(a) {
		return cols, values, nil
	}
	written, err := WriteColumns(a, scd2Columns(a)...)
	if err != nil {
		return nil, nil, err
	}
	vals := make([]string, len(written))
	for i, c := range written {
		vals[i] = source + "." + c
	}
	return written, vals, nil
}

// WriteColumns are the columns a merge or SCD2 writes: with schema evolution on, the query's, quoted as the by-name
// insert quotes them, so its new columns are written too; otherwise the declared columns, as before. The query's
// columns named in except (case ignored) are left out, such as SCD2's own history columns, which it writes itself.
func WriteColumns(a *pipeline.Asset, except ...string) ([]string, error) {
	if !WritesQueryColumns(a) {
		return a.ColumnNames(), nil
	}
	cols := a.InsertColumns()
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if err != nil {
		return nil, err
	}
	quoted := make([]string, 0, len(cols))
	for _, c := range cols {
		if slices.ContainsFunc(except, func(e string) bool { return strings.EqualFold(e, c) }) {
			continue
		}
		q, err := quoteColumn(c, dialect)
		if err != nil {
			return nil, err
		}
		quoted = append(quoted, q)
	}
	return quoted, nil
}

func byName(a *pipeline.Asset, source string) (list, selected string, wrapped, ok bool, err error) {
	cols := a.InsertColumns()
	if len(cols) == 0 || !a.Materialization.SchemaEvolution.IsEnabled() || !types[a.Type] {
		return "", "", false, false, nil
	}
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if err != nil {
		return "", "", false, false, err
	}
	quoted := make([]string, len(cols))
	for i, c := range cols {
		if quoted[i], err = quoteColumn(c, dialect); err != nil {
			return "", "", false, false, err
		}
	}
	joined := strings.Join(quoted, ", ")
	body, err := withoutTerminator(source, dialect)
	if err != nil {
		return "", "", false, false, err
	}
	// Known gap: a query with both a sequence and a * stays wrapped, so Oracle rejects it (ORA-02287).
	if unwrapped[a.Type] && namesInOrder(body, dialect, cols) {
		return "(" + joined + ")", body, false, true, nil
	}
	// The ")" goes on its own line so a trailing "--" comment in the query can't hide it.
	return "(" + joined + ")", fmt.Sprintf("SELECT %s FROM (\n%s\n%s", joined, body, wrapEnd(a)), true, true, nil
}

// wrapEnd closes the by-name subquery; Oracle rejects AS before a table alias.
func wrapEnd(a *pipeline.Asset) string {
	if a.Type == pipeline.AssetTypeOracleQuery {
		return ") q"
	}
	return ") AS q"
}

// unwrapped are the platforms whose subqueries reject valid queries (Oracle: a sequence's NEXTVAL; Postgres: a
// string literal typed as text instead of the column's type; T-SQL: ORDER BY without TOP), so a query whose own
// SELECT list gives the names in order is inserted as it is, after the column list.
var unwrapped = map[pipeline.AssetType]bool{
	pipeline.AssetTypeOracleQuery:       true,
	pipeline.AssetTypePostgresQuery:     true,
	pipeline.AssetTypeRedshiftQuery:     true,
	pipeline.AssetTypeMsSQLQuery:        true,
	pipeline.AssetTypeSynapseQuery:      true,
	pipeline.AssetTypeFabricQuery:       true,
	pipeline.AssetTypeFabricQueryLegacy: true,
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
