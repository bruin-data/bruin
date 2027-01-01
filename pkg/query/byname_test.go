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

func TestEvolveTable(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.target",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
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
		err := EvolveTable(ctx, prefixDev{}, nil, asset, "duck", func(_ context.Context, q *Query) error {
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

	t.Run("NOT NULL is dropped from the columns the query leaves out, after the adds", func(t *testing.T) {
		t.Parallel()
		c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
			return []sqlparser.Column{{Name: "id", Type: "BIGINT", Required: true}, {Name: "name", Type: "VARCHAR", Required: true}, {Name: "note", Type: "VARCHAR"}}, nil
		})
		c.Adder = func(string) byname.ColumnAdder { return testRelaxer{} }
		ctx := byname.WithCache(context.Background(), c)
		_, err := byname.Check(ctx, nil, byname.Upstreams{}, "duck", asset, func(context.Context) (string, error) {
			return "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src", nil
		})
		require.NoError(t, err)
		var ran []string
		err = EvolveTable(ctx, prefixDev{}, nil, asset, "duck", func(_ context.Context, q *Query) error {
			ran = append(ran, q.Query)
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{
			`ALTER TABLE dev_ds.target ADD COLUMN "signup_date" DATE`,
			`ALTER TABLE dev_ds.target ALTER COLUMN "name" DROP NOT NULL`,
		}, ran, "note is already nullable")
		err = EvolveTable(ctx, nil, nil, asset, "duck", func(_ context.Context, q *Query) error {
			if strings.Contains(q.Query, "DROP NOT NULL") {
				return errors.New("permission denied")
			}
			return nil
		})
		require.EqualError(t, err, "dropping NOT NULL from the columns the query leaves out: permission denied")
	})
	t.Run("a failed ALTER fails the asset", func(t *testing.T) {
		t.Parallel()
		ctx, _ := setup(t, "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src")
		err := EvolveTable(ctx, nil, nil, asset, "duck", func(context.Context, *Query) error { return errors.New("permission denied") })
		require.EqualError(t, err, "adding the query's new columns to the table: permission denied")
	})

	t.Run("no new columns: nothing runs", func(t *testing.T) {
		t.Parallel()
		ctx, _ := setup(t, "SELECT id FROM raw.src")
		err := EvolveTable(ctx, nil, nil, asset, "duck", func(context.Context, *Query) error {
			t.Fatal("nothing should run")
			return nil
		})
		require.NoError(t, err)
	})
}

// testRelaxer is a testAdder that also drops NOT NULL, one ALTER each.
type testRelaxer struct{ testAdder }

func (testRelaxer) DropNotNullSQL(a *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "duckdb")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", a.Name, name)
	}
	return stmts, nil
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

// testWidener stands in for a platform client that also widens columns, one ALTER each.
type testWidener struct{ testAdder }

// PlanTypeChanges changes each column to the query's type with ALTER.
func (testWidener) PlanTypeChanges(_ context.Context, _ string, cols []byname.TypeChange) ([]byname.TypeChange, error) {
	for i := range cols {
		cols[i].To = cols[i].Query
	}
	return cols, nil
}

func (testWidener) WidenColumnsSQL(a *pipeline.Asset, changes []byname.TypeChange) ([]string, error) {
	stmts := make([]string, len(changes))
	for i, ch := range changes {
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER %s TYPE %s", a.Name, ch.Column, ch.To)
	}
	return stmts, nil
}

func TestEvolveTableWidens(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.target",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: pipeline.TypeChangesSafe}},
	}
	reads := 0
	c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		reads++
		return []sqlparser.Column{{Name: "id", Type: "INTEGER"}}, nil
	})
	c.Adder = func(string) byname.ColumnAdder { return testWidener{} }
	ctx := byname.WithCache(context.Background(), c)
	_, err := byname.Check(ctx, nil, byname.Upstreams{}, "duck", asset, func(context.Context) (string, error) {
		return "SELECT CAST(id AS BIGINT) AS id, DATE '2024-01-01' AS signup_date FROM raw.src", nil
	})
	require.NoError(t, err)

	var ran []string
	require.NoError(t, EvolveTable(ctx, prefixDev{}, nil, asset, "duck", func(_ context.Context, q *Query) error {
		ran = append(ran, q.Query)
		return nil
	}))
	assert.Equal(t, []string{
		`ALTER TABLE dev_ds.target ADD COLUMN "signup_date" DATE`,
		`ALTER TABLE dev_ds.target ALTER id TYPE BIGINT`,
	}, ran, "new columns first, then widenings, each through the dev rewrite")
	before := reads
	_, err = c.Columns(ctx, "duck", "ds.target")
	require.NoError(t, err)
	assert.Equal(t, before+1, reads, "the cached columns are dropped after the ALTERs")

	err = EvolveTable(ctx, nil, nil, asset, "duck", func(_ context.Context, q *Query) error {
		if strings.Contains(q.Query, " TYPE ") {
			return errors.New("permission denied")
		}
		return nil
	})
	require.EqualError(t, err, "widening the table's columns to the query's types: permission denied")
}

func TestRunSchemaChange(t *testing.T) {
	t.Parallel()
	alter := &Query{Query: "ALTER TABLE `db`.`t` ADD COLUMN `c` INT NULL"}
	jobs := func(states ...string) (func(context.Context, *Query) (*QueryResult, error), *int) {
		calls := 0
		return func(_ context.Context, q *Query) (*QueryResult, error) {
			if q.Query != "SHOW ALTER TABLE COLUMN FROM `db` WHERE TableName = 't' ORDER BY JobId DESC LIMIT 1" {
				return nil, errors.New("unexpected query: " + q.Query)
			}
			state := states[min(calls, len(states)-1)]
			calls++
			if state == "" {
				return &QueryResult{Columns: []string{"JobId", "State", "Msg"}}, nil
			}
			id, s, _ := strings.Cut(state, ":")
			return &QueryResult{Columns: []string{"JobId", "State", "Msg"}, Rows: [][]interface{}{{id, s, "out of memory"}}}, nil
		}, &calls
	}
	ran := 0
	run := func(context.Context, *Query) error { ran++; return nil }

	sel, calls := jobs("", "")
	require.NoError(t, RunSchemaChange(context.Background(), run, sel, "starrocks", "JobId", alter), "no job before or after: the ALTER finished inside it")
	assert.Equal(t, 2, *calls)

	sel, calls = jobs("7:FINISHED", "7:FINISHED")
	require.NoError(t, RunSchemaChange(context.Background(), run, sel, "starrocks", "JobId", alter), "the same job as before: an earlier one, not this ALTER's")
	assert.Equal(t, 2, *calls)

	sel, calls = jobs("7:FINISHED", "8:RUNNING", "8:RUNNING", "8:FINISHED")
	require.NoError(t, RunSchemaChange(context.Background(), run, sel, "starrocks", "JobId", alter), "a new job: waited for until it finishes")
	assert.Equal(t, 4, *calls)

	sel, _ = jobs("", "8:CANCELLED")
	require.ErrorContains(t, RunSchemaChange(context.Background(), run, sel, "starrocks", "JobId", alter), "was cancelled: out of memory")
	assert.Equal(t, 4, ran, "the ALTER runs once each time")

	err := RunSchemaChange(context.Background(), func(context.Context, *Query) error { return errors.New("syntax error") }, func(context.Context, *Query) (*QueryResult, error) { return nil, nil }, "starrocks", "JobId", alter)
	require.ErrorContains(t, err, "syntax error")
}

func TestDescribeQueryColumns(t *testing.T) {
	t.Parallel()
	var ran string
	sel := func(_ context.Context, q *Query) ([][]interface{}, error) {
		ran = q.Query
		return [][]interface{}{{"id", "int", nil}, {"amount", "decimal(10,2)", nil}}, nil
	}
	cols, err := DescribeQueryColumns(context.Background(), sel, "  SELECT id, amount FROM t;\n")
	require.NoError(t, err)
	assert.Equal(t, "DESCRIBE QUERY SELECT id, amount FROM t", ran, "the query isn't run, and its ; is dropped")
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "int"}, {Name: "amount", Type: "decimal(10,2)"}}, cols)

	_, err = DescribeQueryColumns(context.Background(), func(context.Context, *Query) ([][]interface{}, error) {
		return nil, errors.New("not implemented: DescribeQuery")
	}, "SELECT 1")
	require.ErrorContains(t, err, "failed to describe the query's columns: not implemented")

	_, err = DescribeQueryColumns(context.Background(), func(context.Context, *Query) ([][]interface{}, error) {
		return [][]interface{}{{"id"}}, nil
	}, "SELECT 1")
	require.ErrorContains(t, err, "want col_name and data_type")
}

func TestSchemaChangeShow(t *testing.T) {
	t.Parallel()
	got, err := schemaChangeShow("ALTER TABLE `my db`.`it's` ADD COLUMN `c` INT NULL", "doris", "CreateTime")
	require.NoError(t, err)
	assert.Equal(t, "SHOW ALTER TABLE COLUMN FROM `my db` WHERE TableName = 'it''s' ORDER BY CreateTime DESC LIMIT 1", got)
	got, err = schemaChangeShow("ALTER TABLE `a\\b` ADD COLUMN `c` INT NULL", "starrocks", "JobId")
	require.NoError(t, err)
	assert.Contains(t, got, "TableName = 'a\\\\b'", "a backslash escaped, as StarRocks reads one")
	got, err = schemaChangeShow("ALTER TABLE `t` ADD COLUMN `c` INT NULL", "starrocks", "JobId")
	require.NoError(t, err)
	assert.Equal(t, "SHOW ALTER TABLE COLUMN WHERE TableName = 't' ORDER BY JobId DESC LIMIT 1", got, "no database: the session's")
	_, err = schemaChangeShow("SELECT 1", "starrocks", "JobId")
	require.Error(t, err)
}

// testStructs adds struct fields through the platform's API; it records the table it was given.
type testStructs struct {
	testWidener
	tables *[]string
}

func (testStructs) PlanTypeChanges(_ context.Context, _ string, cols []byname.TypeChange) ([]byname.TypeChange, error) {
	for i := range cols {
		cols[i].To, cols[i].Action, cols[i].Fields = cols[i].Query, byname.ChangeAddFields, true
	}
	return cols, nil
}

func (s testStructs) ChangeStructFields(_ context.Context, table string, changes []byname.TypeChange) error {
	if changes[0].Column == "broken" {
		return errors.New("permission denied")
	}
	*s.tables = append(*s.tables, table)
	return nil
}

func TestEvolveTableChangesStructFields(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.target",
		Type:            pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: pipeline.TypeChangesSafe}},
	}
	for _, col := range []string{"s", "broken"} {
		c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
			return []sqlparser.Column{{Name: col, Type: "STRUCT<a INT64>"}}, nil
		})
		var tables []string
		c.Adder = func(string) byname.ColumnAdder { return testStructs{tables: &tables} }
		c.Describe = func(context.Context, string, string) ([]sqlparser.Column, error) {
			return []sqlparser.Column{{Name: col, Type: "STRUCT<a INT64, b STRING>"}}, nil
		}
		ctx := byname.WithCache(context.Background(), c)
		_, err := byname.Check(ctx, nil, byname.Upstreams{}, "bq", asset, func(context.Context) (string, error) {
			return "SELECT STRUCT(1 AS a, 'x' AS b) AS " + col + " FROM raw.src", nil
		})
		require.NoError(t, err)
		err = EvolveTable(ctx, prefixDev{}, nil, asset, "bq", func(context.Context, *Query) error { return nil })
		if col == "broken" {
			require.EqualError(t, err, "changing the table's struct fields to the query's: permission denied")
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, []string{"dev_ds.target"}, tables, "the API change gets the dev run's table")
	}
}
