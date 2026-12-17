package athena

import (
	"context"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/tablename"
	"github.com/pkg/errors"
	drv "github.com/uber/athenadriver/go"
)

// TableColumnNames reads a table's column names in table order for the by-name insert. A table is missing (first
// run) only when RelationExists says so; the columns come from GetColumns.
func (db *DB) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	exists, err := db.RelationExists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return []string{}, nil
	}
	cb, ok := tablename.For("athena")
	if !ok {
		return nil, errors.New("athena table-name capability not found")
	}
	database := db.config.Database
	if database == "" {
		database = drv.DefaultDBName
	}
	tn, err := cb.Parse(tableName, tablename.Defaults{Schema: database})
	if err != nil {
		return nil, err
	}
	if tn.Catalog != "" {
		return nil, fmt.Errorf("cannot read the columns of table '%s': tables in another catalog are not supported", tableName)
	}
	// the Glue Data Catalog stores names in lower case
	columns, err := db.GetColumns(ctx, strings.ToLower(tn.Schema), strings.ToLower(tn.Table))
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
	}
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.Name
	}
	return names, nil
}
