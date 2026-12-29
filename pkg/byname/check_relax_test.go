package byname

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const relaxTarget = "ds.target"

func TestCheckRelaxesLeftOutColumns(t *testing.T) {
	t.Parallel()
	on := true
	table := []sqlparser.Column{
		{Name: "id", Type: "INT64", Required: true, PrimaryKey: true},
		{Name: "name", Type: "STRING", Required: true},
		{Name: "note", Type: "STRING"},
		{Name: "Amount", Type: "INT64", Required: true},
		{Name: "locked", Type: "INT64", Required: true},
		{Name: "_is_current", Type: "BOOL", Required: true},
		{Name: "created", Type: "TIMESTAMP"}, // NOT NULL with a default: the table read doesn't call it required
	}
	asset := func(strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name: relaxTarget, Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		}
	}
	check := func(a *pipeline.Asset, query string, relaxer bool) (*Cache, error) {
		c := NewTypedCache(func(_ context.Context, _, name string) ([]sqlparser.Column, error) {
			if name == relaxTarget {
				return table, nil
			}
			return nil, nil
		})
		c.Adder = func(string) ColumnAdder {
			if relaxer {
				return testRelaxer{}
			}
			return testAdder{}
		}
		_, err := Check(WithCache(context.Background(), c), nil, Upstreams{}, "bq", a, func(context.Context) (string, error) { return query, nil })
		return c, err
	}
	relaxed := func(c *Cache) []string { return columnNames(c.RelaxColumns("bq", relaxTarget)) }

	t.Run("required columns the query leaves out", func(t *testing.T) {
		t.Parallel()
		c, err := check(asset(pipeline.MaterializationStrategyAppend), "SELECT 1 AS id, 2 AS amount, 3 AS locked, true AS _is_current", true)
		require.NoError(t, err)
		assert.Equal(t, []string{"name"}, relaxed(c), "note is nullable, created has a default, Amount is in the query (case ignored)")
		stmts, err := RelaxColumns(c, "bq", asset(pipeline.MaterializationStrategyAppend))
		require.NoError(t, err)
		assert.Equal(t, []string{"ALTER TABLE ds.target ALTER COLUMN name DROP NOT NULL"}, stmts)
	})
	t.Run("merge too, never SCD2's own columns", func(t *testing.T) {
		t.Parallel()
		c, err := check(asset(pipeline.MaterializationStrategySCD2ByTime), "SELECT 1 AS id, 3 AS locked", true)
		require.NoError(t, err)
		assert.Equal(t, []string{"name", "Amount"}, relaxed(c), "_is_current is SCD2's")
		c, err = check(asset(pipeline.MaterializationStrategyMerge), "SELECT 1 AS id, 'a' AS name, 2 AS amount, 3 AS locked", true)
		require.NoError(t, err)
		assert.Equal(t, []string{"_is_current"}, relaxed(c), "merge's insert gives a left-out column NULL")
	})
	t.Run("a primary key column is never relaxed", func(t *testing.T) {
		t.Parallel()
		c, err := check(asset(pipeline.MaterializationStrategyAppend), "SELECT 'a' AS name, 2 AS amount, 3 AS locked, true AS _is_current", true)
		require.ErrorContains(t, err, `the query leaves out the table's primary key column "id", which would get NULL. Keep it in the query.`)
		assert.Empty(t, relaxed(c))
	})
	t.Run("the platform can't drop it", func(t *testing.T) {
		t.Parallel()
		_, err := check(asset(pipeline.MaterializationStrategyAppend), "SELECT 1 AS id, 'a' AS name, 2 AS amount, true AS _is_current", true)
		require.ErrorContains(t, err, `the query leaves out the table's NOT NULL column "locked", which would get NULL: the platform can't drop NOT NULL from locked`)
		require.ErrorContains(t, err, "Keep it in the query with a value")
	})
	t.Run("a platform without a relaxer keeps today's behaviour", func(t *testing.T) {
		t.Parallel()
		c, err := check(asset(pipeline.MaterializationStrategyAppend), "SELECT 'a' AS name", false)
		require.NoError(t, err)
		assert.Empty(t, relaxed(c))
		stmts, err := RelaxColumns(c, "bq", asset(pipeline.MaterializationStrategyAppend))
		require.NoError(t, err)
		assert.Empty(t, stmts)
	})
	t.Run("an earlier check's columns never stay", func(t *testing.T) {
		t.Parallel()
		c, err := check(asset(pipeline.MaterializationStrategyAppend), "SELECT 1 AS id, 2 AS amount, 3 AS locked", true)
		require.NoError(t, err)
		require.NotEmpty(t, relaxed(c))
		_, err = Check(WithCache(context.Background(), c), nil, Upstreams{}, "bq", asset(pipeline.MaterializationStrategyAppend),
			func(context.Context) (string, error) {
				return "SELECT 1 AS id, 'a' AS name, 2 AS amount, 3 AS locked, true AS _is_current", nil
			})
		require.NoError(t, err)
		assert.Empty(t, relaxed(c))
	})
}

func TestCheckReadsTheFullSchemaOnlyWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	for _, evolving := range []bool{true, false} {
		reads := map[string]int{}
		c := NewTypedCache(func(_ context.Context, _, name string) ([]sqlparser.Column, error) {
			reads["plain "+name]++
			return []sqlparser.Column{{Name: "id"}, {Name: "name"}}, nil
		})
		c.Full = func(_ context.Context, _, name string) ([]sqlparser.Column, error) {
			reads["full "+name]++
			return []sqlparser.Column{{Name: "id"}, {Name: "name", Required: true}}, nil
		}
		c.Adder = func(string) ColumnAdder { return testRelaxer{} }
		a := &pipeline.Asset{
			Name: relaxTarget, Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		}
		if evolving {
			a.Materialization.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: &evolving}
		}
		_, err := Check(WithCache(context.Background(), c), nil, Upstreams{}, "bq", a, func(context.Context) (string, error) { return "SELECT 1 AS id", nil })
		require.NoError(t, err)
		if evolving {
			assert.Equal(t, map[string]int{"full " + relaxTarget: 1}, reads, "one full read of the table")
			assert.Equal(t, []string{"name"}, columnNames(c.RelaxColumns("bq", relaxTarget)))
		} else {
			assert.Equal(t, map[string]int{"plain " + relaxTarget: 1}, reads, "schema evolution off keeps its own read")
		}
	}
}
