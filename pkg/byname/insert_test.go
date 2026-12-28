package byname

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertInto(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(typ pipeline.AssetType, enabled bool) *pipeline.Asset {
		e := off
		if enabled {
			e = on
		}
		return &pipeline.Asset{Name: "ds.cities", Type: typ, Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &e}}}
	}
	duck := pipeline.AssetTypeDuckDBQuery

	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, false), "SELECT 1;"))
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, true), "SELECT 1;"), "no names: positional")
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(duck, false).WithInsertColumns([]string{"a"}), "SELECT 1;"), "names without schema evolution")
	assert.Equal(t, "INSERT INTO ds.cities SELECT 1;", insertInto(t, asset(pipeline.AssetTypeMotherduckQuery, true).WithInsertColumns([]string{"a"}), "SELECT 1;"), "a platform not switching yet inserts by position")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"id\", \"city\") SELECT \"id\", \"city\" FROM (\nSELECT * FROM t\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"id", "city"}), " SELECT * FROM t; "))
	assert.Equal(t,
		"INSERT INTO ds.cities (\"id\") SELECT \"id\" FROM (\nSELECT * FROM t -- last\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"id"}), "SELECT * FROM t -- last"), "a trailing comment can't hide the closing parenthesis")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"event.name\", \"say \"\"hi\"\"\", \"Amount\") SELECT \"event.name\", \"say \"\"hi\"\"\", \"Amount\" FROM (\nSELECT 1\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"event.name", `say "hi"`, "Amount"}), "SELECT 1"), "each name is one identifier: a dot doesn't split it")

	ora := pipeline.AssetTypeOracleQuery
	assert.Equal(t,
		"INSERT INTO ds.cities (\"ID\", \"CITY\")\nSELECT 1 AS id, 'x' AS city FROM dual",
		insertInto(t, asset(ora, true).WithInsertColumns([]string{"ID", "CITY"}), "SELECT 1 AS id, 'x' AS city FROM dual;"), "Oracle: a query that names its columns in order is not wrapped")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"CITY\", \"ID\") SELECT \"CITY\", \"ID\" FROM (\nSELECT 1 AS id, 'x' AS city FROM dual\n) q",
		insertInto(t, asset(ora, true).WithInsertColumns([]string{"CITY", "ID"}), "SELECT 1 AS id, 'x' AS city FROM dual"), "Oracle: names in another order stay wrapped")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"ID\") SELECT \"ID\" FROM (\nSELECT * FROM t\n) q",
		insertInto(t, asset(ora, true).WithInsertColumns([]string{"ID"}), "SELECT * FROM t"), "Oracle: a * stays wrapped")
	ms := pipeline.AssetTypeMsSQLQuery
	assert.Equal(t,
		"INSERT INTO ds.cities ([id], [city])\nSELECT id, city FROM raw.cities ORDER BY id",
		insertInto(t, asset(ms, true).WithInsertColumns([]string{"id", "city"}), "SELECT id, city FROM raw.cities ORDER BY id"), "T-SQL: ORDER BY stays at the top level")
	assert.Equal(t,
		"INSERT INTO ds.cities ([id]) SELECT [id] FROM (\nSELECT * FROM t\n) AS q",
		insertInto(t, asset(ms, true).WithInsertColumns([]string{"id"}), "SELECT * FROM t"), "T-SQL: a * stays wrapped")
	assert.Equal(t,
		"INSERT INTO ds.cities ([id])\nSELECT id FROM dbo.source OPTION (RECOMPILE)",
		insertInto(t, asset(ms, true).WithInsertColumns([]string{"id"}), "SELECT id FROM dbo.source OPTION (RECOMPILE)"), "T-SQL: a query hint stays on the outer statement")
	assert.Equal(t,
		"INSERT INTO ds.cities (\"id\") SELECT \"id\" FROM (\nSELECT 1 AS id\n) AS q",
		insertInto(t, asset(duck, true).WithInsertColumns([]string{"id"}), "SELECT 1 AS id"), "other platforms always wrap")
}

func insertInto(t *testing.T, a *pipeline.Asset, source string) string {
	t.Helper()
	s, err := InsertInto(a, source)
	require.NoError(t, err)
	return s
}

func TestWithoutTerminator(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, source, want string }{
		{name: "no terminator", source: "SELECT 1 AS a", want: "SELECT 1 AS a"},
		{name: "terminator", source: "SELECT 1 AS a;", want: "SELECT 1 AS a"},
		{name: "comment after it", source: "SELECT 1 AS a; -- note", want: "SELECT 1 AS a"},
		{name: "comment on the next line", source: "SELECT 1 AS a;\n-- note", want: "SELECT 1 AS a"},
		{name: "block comment with a ; inside", source: "SELECT 1 AS a; /* x; */", want: "SELECT 1 AS a"},
		{name: "two terminators", source: "SELECT 1 AS a;;", want: "SELECT 1 AS a"},
		{name: "; inside a string and a comment", source: "SELECT 'a;b' AS a -- c;", want: "SELECT 'a;b' AS a -- c;"},
		{name: "non-ASCII before it", source: "SELECT 'Zürich çğ' AS city; -- é", want: "SELECT 'Zürich çğ' AS city"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := withoutTerminator(tt.source, "duckdb")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestWriteColumns(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(typ pipeline.AssetType, enabled *bool, insert []string) *pipeline.Asset {
		a := &pipeline.Asset{
			Name:            "ds.t",
			Type:            typ,
			Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: enabled}},
			Columns:         []pipeline.Column{{Name: "id"}, {Name: "name"}},
		}
		return a.WithInsertColumns(insert)
	}
	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  []string
	}{
		{name: "BigQuery, setting on: the query's columns, quoted", asset: asset(pipeline.AssetTypeBigqueryQuery, &on, []string{"id", "name", "select"}), want: []string{"`id`", "`name`", "`select`"}},
		{name: "DuckDB, setting on: the query's columns, quoted", asset: asset(pipeline.AssetTypeDuckDBQuery, &on, []string{"id", "Signup Date"}), want: []string{`"id"`, `"Signup Date"`}},
		{name: "setting off: the declared columns, as before", asset: asset(pipeline.AssetTypeBigqueryQuery, &off, []string{"id", "name", "extra"}), want: []string{"id", "name"}},
		{name: "no names from the check: the declared columns", asset: asset(pipeline.AssetTypeBigqueryQuery, &on, nil), want: []string{"id", "name"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := WriteColumns(tt.asset)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	got, err := WriteColumns(asset(pipeline.AssetTypeBigqueryQuery, &on, []string{"id", "_Valid_From", "name"}), "_valid_from")
	require.NoError(t, err)
	assert.Equal(t, []string{"`id`", "`name`"}, got, "names in except are left out, case ignored")
	got, err = WriteColumns(asset(pipeline.AssetTypeBigqueryQuery, &off, []string{"id", "_valid_from"}), "_valid_from")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "name"}, got, "setting off: the declared columns, untouched")
}

func TestSCD2InsertColumns(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(enabled *bool, insert []string) *pipeline.Asset {
		return (&pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeDatabricksQuery,
			Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: enabled}},
			Columns:         []pipeline.Column{{Name: "id"}, {Name: "name"}},
		}).WithInsertColumns(insert)
	}
	declared, values := []string{"id", "name"}, []string{"source.id", "source.name"}

	cols, vals, err := SCD2InsertColumns(asset(&on, []string{"id", "name", "signup_date", "_is_current"}), declared, values, "source")
	require.NoError(t, err)
	assert.Equal(t, []string{"`id`", "`name`", "`signup_date`"}, cols, "the query's columns, quoted, without SCD2's own")
	assert.Equal(t, []string{"source.`id`", "source.`name`", "source.`signup_date`"}, vals)

	for name, a := range map[string]*pipeline.Asset{"setting off": asset(&off, []string{"id", "name", "signup_date"}), "no names": asset(&on, nil)} {
		cols, vals, err := SCD2InsertColumns(a, declared, values, "source")
		require.NoError(t, err)
		assert.Equal(t, declared, cols, name)
		assert.Equal(t, values, vals, name)
	}
}

func TestSCD2InsertColumnsLeavesOutThePlatformsHistoryColumns(t *testing.T) {
	t.Parallel()
	on := true
	oracle := (&pipeline.Asset{
		Name:            "SE.T",
		Type:            pipeline.AssetTypeOracleQuery,
		Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		Columns:         []pipeline.Column{{Name: "ID"}},
	}).WithInsertColumns([]string{"ID", "NOTE", "BRUIN_VALID_FROM", "_valid_from"})
	cols, _, err := SCD2InsertColumns(oracle, nil, nil, "source")
	require.NoError(t, err)
	assert.Equal(t, []string{`"ID"`, `"NOTE"`, `"_valid_from"`}, cols, "Oracle's SCD2 writes bruin_valid_from itself; _valid_from is an ordinary column there")
}
