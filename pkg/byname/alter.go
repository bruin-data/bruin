package byname

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// addsColumns are the platforms whose new columns are added with ALTER (schema evolution on); elsewhere a new
// column still fails an insert.
var addsColumns = map[pipeline.AssetType]bool{
	pipeline.AssetTypeBigqueryQuery: true,
	pipeline.AssetTypeDuckDBQuery:   true,
}

// AddColumns returns the ALTER statements that add the new columns the last check found for the asset (none when
// there are none), or the reason a new column has no type.
func AddColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	if c == nil || !addsColumns[a.Type] {
		return nil, nil
	}
	cols, untyped := c.NewColumns(connection, a.Name)
	if len(cols) == 0 {
		return nil, nil
	}
	if untyped != nil {
		return nil, untyped
	}
	dialect, err := sqlparser.AssetTypeToDialect(a.Type)
	if err != nil {
		return nil, err
	}
	adds := make([]string, len(cols))
	for i, col := range cols {
		name, err := quoteColumn(col.Name, dialect)
		if err != nil {
			return nil, err
		}
		// IF NOT EXISTS: a rerun after a failed insert finds the column already there
		adds[i] = fmt.Sprintf("ADD COLUMN IF NOT EXISTS %s %s", name, col.Type)
	}
	if a.Type == pipeline.AssetTypeBigqueryQuery {
		// one statement: BigQuery allows few metadata updates per table at a time
		return []string{fmt.Sprintf("ALTER TABLE %s %s", a.Name, strings.Join(adds, ", "))}, nil
	}
	stmts := make([]string, len(adds)) // DuckDB takes one change per ALTER
	for i, add := range adds {
		stmts[i] = fmt.Sprintf("ALTER TABLE %s %s", a.Name, add)
	}
	return stmts, nil
}

// quoteColumn quotes one column name as the insert's column list does: never split on dots.
func quoteColumn(name, dialect string) (string, error) {
	quote := true
	q, err := sqlengine.ToIdentifier(name, &quote).SQL(dialect, nil)
	if err != nil {
		return "", fmt.Errorf("quoting the column %q: %w", name, err)
	}
	return q, nil
}
