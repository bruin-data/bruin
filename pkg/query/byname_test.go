package query

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type prefixDev struct{}

func (prefixDev) Modify(_ context.Context, _ *pipeline.Pipeline, _ *pipeline.Asset, q *Query) (*Query, error) {
	return &Query{Query: strings.ReplaceAll(q.Query, "ds.target", "dev_ds.target")}, nil
}

func TestAddNewColumns(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.target",
		Type:            pipeline.AssetTypeDuckDBQuery,
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
	}
	setup := func(t *testing.T, query string) (context.Context, *int) {
		t.Helper()
		reads := 0
		c := byname.NewTypedCache(func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
			reads++
			return []sqlparser.Column{{Name: "id", Type: "BIGINT"}}, nil
		})
		c.Adder = func(string) byname.ColumnAdder { return testAdder{} }
		ctx := byname.WithCache(context.Background(), c)
		names, err := byname.Check(ctx, nil, byname.Upstreams{}, "duck", asset, func(context.Context) (string, error) { return query, nil })
		require.NoError(t, err)
		require.NotEmpty(t, names)
		return ctx, &reads
	}

	t.Run("each statement goes through the dev rewrite, then the table is read again", func(t *testing.T) {
		t.Parallel()
		ctx, reads := setup(t, "SELECT id, DATE '2024-01-01' AS signup_date, 1.5::DECIMAL(10, 2) AS amount FROM raw.src")
		var ran []string
		err := AddNewColumns(ctx, prefixDev{}, nil, asset, "duck", func(_ context.Context, q *Query) error {
			ran = append(ran, q.Query)
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{
			`ALTER TABLE dev_ds.target ADD COLUMN "signup_date" DATE`,
			`ALTER TABLE dev_ds.target ADD COLUMN "amount" DECIMAL(10, 2)`,
		}, ran)
		before := *reads
		_, err = byname.CacheFromContext(ctx).Columns(ctx, "duck", "ds.target")
		require.NoError(t, err)
		assert.Equal(t, before+1, *reads, "the cached columns are dropped after the ALTER")
	})

	t.Run("a failed ALTER fails the asset", func(t *testing.T) {
		t.Parallel()
		ctx, _ := setup(t, "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src")
		err := AddNewColumns(ctx, nil, nil, asset, "duck", func(context.Context, *Query) error { return errors.New("permission denied") })
		require.EqualError(t, err, "adding the query's new columns to the table: permission denied")
	})

	t.Run("no new columns: nothing runs", func(t *testing.T) {
		t.Parallel()
		ctx, _ := setup(t, "SELECT id FROM raw.src")
		err := AddNewColumns(ctx, nil, nil, asset, "duck", func(context.Context, *Query) error {
			t.Fatal("nothing should run")
			return nil
		})
		require.NoError(t, err)
	})
}

// testAdder stands in for a platform client that adds columns, one ALTER each.
type testAdder struct{}

func (testAdder) AddColumnsSQL(a *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	table := a.Name
	stmts := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "duckdb")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, name, col.Type)
	}
	return stmts, nil
}
