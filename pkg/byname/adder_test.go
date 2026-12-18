package byname

import (
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// testAdder stands in for a platform client that adds columns one ALTER each.
type testAdder struct{}

func (testAdder) AddColumnSQL(table string, col sqlparser.Column) (string, error) {
	return "ALTER TABLE " + table + " ADD COLUMN " + col.Name + " " + col.Type, nil
}

// testBatchAdder adds all columns in one ALTER, as BigQuery does.
type testBatchAdder struct{ testAdder }

func (testBatchAdder) BatchAddColumnsSQL(table string, cols []sqlparser.Column) (string, error) {
	adds := make([]string, len(cols))
	for i, c := range cols {
		adds[i] = "ADD COLUMN " + c.Name + " " + c.Type
	}
	return "ALTER TABLE " + table + " " + strings.Join(adds, ", "), nil
}

// adding gives the cache an adder unless the asset's platform can't add columns yet (MySQL in these tests).
func adding(c *Cache, a *pipeline.Asset) *Cache {
	if a.Type != pipeline.AssetTypeMySQLQuery {
		c.Adder = func(string) ColumnAdder { return testAdder{} }
	}
	return c
}
