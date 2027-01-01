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

// testWidener stands in for a platform client that also changes column types: a number widens with ALTER (to FLOAT64
// lossy), a DATE can't change, anything else is a cast; all ALTERs in one statement.
type testWidener struct{ testAdder }

func (testWidener) PlanTypeChanges(_ context.Context, _ string, cols []TypeChange) ([]TypeChange, error) {
	var out []TypeChange
	for _, ch := range cols {
		switch {
		case ch.From == "DATE":
			return nil, errors.New("this platform can't change the column " + ch.Column + " from DATE")
		case ch.From == "INT64" && (ch.Query == "NUMERIC" || ch.Query == "FLOAT64"):
			ch.To, ch.Lossy = ch.Query, ch.Query == "FLOAT64"
		default:
			ch.To, ch.Action = ch.From, ChangeCast
		}
		out = append(out, ch)
	}
	return out, nil
}

func (testWidener) WidenColumnsSQL(a *pipeline.Asset, changes []TypeChange) ([]string, error) {
	alters := make([]string, len(changes))
	for i, ch := range changes {
		alters[i] = "ALTER COLUMN " + ch.Column + " SET DATA TYPE " + ch.To
	}
	return []string{"ALTER TABLE " + a.Name + " " + strings.Join(alters, ", ")}, nil
}
