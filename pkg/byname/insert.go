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
	return InsertIntoWithSettings(a, "", source)
}

// InsertIntoWithSettings is InsertInto with a ClickHouse SETTINGS clause, which goes after the column list.
func InsertIntoWithSettings(a *pipeline.Asset, settings, source string) (string, error) {
	target := a.Name
	list, selected, ok, err := ByName(a, source)
	if err != nil {
		return "", err
	}
	if !ok {
		if settings != "" {
			target += " SETTINGS " + settings
		}
		return fmt.Sprintf("INSERT INTO %s %s", target, source), nil
	}
	target += " " + list
	if settings != "" {
		target += " SETTINGS " + settings
	}
	return fmt.Sprintf("INSERT INTO %s %s", target, selected), nil
}

// ByName returns the insert's column list "(a, b)" and "SELECT a, b FROM (<source>) AS q", for builders that
// write their own INSERT; ok is false when the asset inserts by position.
func ByName(a *pipeline.Asset, source string) (list, selected string, ok bool, err error) {
	cols := a.InsertColumns()
	if len(cols) == 0 || !a.SchemaEvolution.IsEnabled() || !types[a.Type] {
		return "", "", false, nil
	}
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if err != nil {
		return "", "", false, err
	}
	quoted := make([]string, len(cols))
	quote := true
	for i, c := range cols {
		// one identifier each, never split on dots: "event.name" stays one column
		if quoted[i], err = sqlengine.ToIdentifier(c, &quote).SQL(dialect, nil); err != nil {
			return "", "", false, fmt.Errorf("quoting the column %q: %w", c, err)
		}
	}
	joined := strings.Join(quoted, ", ")
	body, err := withoutTerminator(source, dialect)
	if err != nil {
		return "", "", false, err
	}
	// The ")" goes on its own line so a trailing "--" comment in the query can't hide it.
	return "(" + joined + ")", fmt.Sprintf("SELECT %s FROM (\n%s\n) AS q", joined, body), true, nil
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
