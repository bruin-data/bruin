package byname

import (
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// alterStyle is how a platform's ALTER TABLE adds columns. Each column is "<add><name> <type>"; with together,
// all go in one statement after a single prefix, otherwise each gets its own statement.
type alterStyle struct {
	prefix     string // before the first column when together, e.g. Snowflake's single ADD COLUMN IF NOT EXISTS
	add        string // before each column
	together   bool
	quoteTable bool // the insert quotes each part of the table name (Postgres, Redshift)
}

// addsColumns are the platforms whose new columns are added with ALTER (schema evolution on); elsewhere a new
// column still fails an insert. IF NOT EXISTS, where the platform has it, makes a rerun after a failed insert safe.
var addsColumns = map[pipeline.AssetType]alterStyle{
	// one statement: BigQuery allows few metadata updates per table at a time
	pipeline.AssetTypeBigqueryQuery: {add: "ADD COLUMN IF NOT EXISTS ", together: true},
	pipeline.AssetTypeDuckDBQuery:   {add: "ADD COLUMN IF NOT EXISTS "}, // one change per ALTER
	// Snowflake takes one ADD COLUMN for a list of columns
	pipeline.AssetTypeSnowflakeQuery: {prefix: "ADD COLUMN IF NOT EXISTS ", together: true},
	pipeline.AssetTypePostgresQuery:  {add: "ADD COLUMN IF NOT EXISTS ", together: true, quoteTable: true},
	// Redshift adds one column per ALTER and has no IF NOT EXISTS there
	pipeline.AssetTypeRedshiftQuery: {add: "ADD COLUMN ", quoteTable: true},
}

// AddsColumns reports whether the platform adds the query's new columns with ALTER.
func AddsColumns(t pipeline.AssetType) bool {
	_, ok := addsColumns[t]
	return ok
}

// AddColumns returns the ALTER statements that add the new columns the last check found for the asset (none when
// there are none), or the reason a new column has no type.
func AddColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	style, ok := addsColumns[a.Type]
	if c == nil || !ok {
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
	table := a.Name
	if style.quoteTable {
		parts := strings.Split(a.Name, ".")
		for i, p := range parts {
			parts[i] = `"` + p + `"`
		}
		table = strings.Join(parts, ".")
	}
	adds := make([]string, len(cols))
	for i, col := range cols {
		name, err := quoteColumn(col.Name, dialect)
		if err != nil {
			return nil, err
		}
		adds[i] = fmt.Sprintf("%s%s %s", style.add, name, col.Type)
	}
	if style.together {
		return []string{fmt.Sprintf("ALTER TABLE %s %s%s", table, style.prefix, strings.Join(adds, ", "))}, nil
	}
	stmts := make([]string, len(adds))
	for i, add := range adds {
		stmts[i] = fmt.Sprintf("ALTER TABLE %s %s", table, add)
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
