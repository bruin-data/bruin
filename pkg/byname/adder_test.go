package byname

import (
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// testAdder stands in for a platform client that adds all columns in one ALTER.
type testAdder struct{}

func (testAdder) AddColumnsSQL(a *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	table := a.Name
	adds := make([]string, len(cols))
	for i, c := range cols {
		adds[i] = "ADD COLUMN " + c.Name + " " + c.Type
	}
	return []string{"ALTER TABLE " + table + " " + strings.Join(adds, ", ")}, nil
}

// adding gives the cache an adder unless the asset's platform can't add columns yet (Trino in these tests).
func adding(c *Cache, a *pipeline.Asset) *Cache {
	if a.Type != pipeline.AssetTypeTrinoQuery {
		c.Adder = func(string) ColumnAdder { return testAdder{} }
	}
	return c
}
