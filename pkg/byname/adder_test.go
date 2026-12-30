package byname

import (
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

// testWidener stands in for a platform client that also widens columns, all in one ALTER; it can't change a DATE.
type testWidener struct{ testAdder }

func (testWidener) WidenColumnsSQL(a *pipeline.Asset, changes []TypeChange) ([]string, error) {
	alters := make([]string, len(changes))
	for i, ch := range changes {
		if ch.From == "DATE" {
			return nil, errors.New("this platform can't change the column " + ch.Column + " from DATE")
		}
		alters[i] = "ALTER COLUMN " + ch.Column + " SET DATA TYPE " + ch.To
	}
	return []string{"ALTER TABLE " + a.Name + " " + strings.Join(alters, ", ")}, nil
}
