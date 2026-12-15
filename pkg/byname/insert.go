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
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM (\n%s\n) AS q", a.Name, list, list, strings.TrimSuffix(strings.TrimSpace(source), ";")), nil
}
