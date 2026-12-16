package byname

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// byNameTypes are the asset types whose builders insert by column name; each platform's PR adds its own.
var byNameTypes = map[pipeline.AssetType]bool{pipeline.AssetTypeDuckDBQuery: true}

// InsertInto is "INSERT INTO <asset> <source>", or by column name when the asset carries its query's names (step 5).
func InsertInto(a *pipeline.Asset, source string) (string, error) {
	cols := a.InsertColumns()
	if len(cols) == 0 || !a.SchemaEvolution.IsEnabled() || !byNameTypes[a.Type] {
		return fmt.Sprintf("INSERT INTO %s %s", a.Name, source), nil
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
	body, err := withoutTerminator(source, dialect)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM (\n%s\n) AS q", a.Name, list, list, body), nil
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
