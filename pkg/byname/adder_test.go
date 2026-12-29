package byname

import (
	"context"
	"errors"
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

// testRelaxer is a testAdder that also drops NOT NULL, all in one ALTER; it can't for a column named "locked".
type testRelaxer struct{ testAdder }

func (testRelaxer) DropNotNullSQL(a *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	drops := make([]string, len(columns))
	for i, c := range columns {
		if c.Name == "locked" {
			return nil, errors.New("the platform can't drop NOT NULL from locked")
		}
		drops[i] = "ALTER COLUMN " + c.Name + " DROP NOT NULL"
	}
	return []string{"ALTER TABLE " + a.Name + " " + strings.Join(drops, ", ")}, nil
}

// testReadingRelaxer is a testRelaxer whose table read doesn't say which columns are required: it reads them apart.
type testReadingRelaxer struct {
	testRelaxer
	required []sqlparser.Column
	err      error
	reads    *int
}

func (r testReadingRelaxer) RequiredColumns(context.Context, string) ([]sqlparser.Column, error) {
	*r.reads++
	return r.required, r.err
}
