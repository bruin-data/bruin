package fabric

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestViewMaterializer(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Name: "dbo.MyView"}
	result, err := viewMaterializer(asset, "SELECT 1;")
	require.NoError(t, err)
	assert.Contains(t, result, "CREATE OR ALTER VIEW [dbo].[MyView] AS")
}

func TestBuildCreateReplaceQuery(t *testing.T) {
	t.Parallel()

	t.Run("simple query", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Name: "dbo.Table"}
		result, err := buildCreateReplaceQuery(asset, "SELECT 1;")
		require.NoError(t, err)
		expected := "DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_backup];\n" +
			"CREATE TABLE [dbo].[Table__bruin_tmp] AS\n" +
			"SELECT 1;\n" +
			"IF OBJECT_ID('dbo.Table', 'U') IS NOT NULL BEGIN EXEC sp_rename 'dbo.Table', 'Table__bruin_backup' END;\n" +
			"EXEC sp_rename 'dbo.Table__bruin_tmp', 'Table';\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_backup];"
		assert.Equal(t, expected, result)
	})

	t.Run("query with CTE", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Name: "dbo.Table"}
		result, err := buildCreateReplaceQuery(asset, "WITH monthly AS (SELECT id, amount FROM sales) SELECT * FROM monthly;")
		require.NoError(t, err)
		expected := "DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_backup];\n" +
			"CREATE TABLE [dbo].[Table__bruin_tmp] AS\n" +
			"WITH monthly AS (SELECT id, amount FROM sales) SELECT * FROM monthly;\n" +
			"IF OBJECT_ID('dbo.Table', 'U') IS NOT NULL BEGIN EXEC sp_rename 'dbo.Table', 'Table__bruin_backup' END;\n" +
			"EXEC sp_rename 'dbo.Table__bruin_tmp', 'Table';\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_backup];"
		assert.Equal(t, expected, result)
	})
}

func TestBuildDeleteInsertQuery(t *testing.T) {
	t.Parallel()

	t.Run("error without columns", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Name: "dbo.Table"}
		_, err := buildDeleteInsertQuery(asset, "SELECT 1")
		require.Error(t, err)
	})

	t.Run("simple query", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name:    "dbo.Table",
			Columns: []pipeline.Column{{Name: "id", PrimaryKey: true}},
		}
		result, err := buildDeleteInsertQuery(asset, "SELECT 1")
		require.NoError(t, err)
		expected := "DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];\n" +
			"CREATE TABLE [dbo].[Table__bruin_tmp] AS\n" +
			"SELECT 1;\n" +
			"DELETE FROM [dbo].[Table] WHERE EXISTS (\n" +
			"  SELECT 1 FROM [dbo].[Table__bruin_tmp] WHERE [dbo].[Table].[id] = [dbo].[Table__bruin_tmp].[id]\n" +
			");\n" +
			"INSERT INTO [dbo].[Table] SELECT * FROM [dbo].[Table__bruin_tmp];\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];"
		assert.Equal(t, expected, result)
	})

	t.Run("query with CTE", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name:    "dbo.Table",
			Columns: []pipeline.Column{{Name: "id", PrimaryKey: true}},
		}
		result, err := buildDeleteInsertQuery(asset, "WITH cte AS (SELECT id, val FROM src) SELECT * FROM cte")
		require.NoError(t, err)
		expected := "DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];\n" +
			"CREATE TABLE [dbo].[Table__bruin_tmp] AS\n" +
			"WITH cte AS (SELECT id, val FROM src) SELECT * FROM cte;\n" +
			"DELETE FROM [dbo].[Table] WHERE EXISTS (\n" +
			"  SELECT 1 FROM [dbo].[Table__bruin_tmp] WHERE [dbo].[Table].[id] = [dbo].[Table__bruin_tmp].[id]\n" +
			");\n" +
			"INSERT INTO [dbo].[Table] SELECT * FROM [dbo].[Table__bruin_tmp];\n" +
			"DROP TABLE IF EXISTS [dbo].[Table__bruin_tmp];"
		assert.Equal(t, expected, result)
	})
}

func TestBuildMergeQueryRejectsIncrementalPredicate(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name: "dbo.Table",
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyMerge,
			IncrementalPredicate: "target.event_date >= '2026-07-01'",
		},
		Columns: []pipeline.Column{{Name: "id", PrimaryKey: true}},
	}
	_, err := buildMergeQuery(asset, "SELECT 1")
	require.ErrorContains(t, err, "incremental_predicate is not supported for Fabric merge materialization")
}

func TestBuildTruncateInsertQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
	}{
		{
			name:  "simple query",
			query: "SELECT id, val FROM src;",
		},
		{
			name:  "query with CTE",
			query: "WITH cte AS (SELECT id, val FROM src) SELECT * FROM cte;",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{Name: "dbo.Table"}
			result, err := buildTruncateInsertQuery(asset, tt.query)
			require.NoError(t, err)
			expected := "CREATE TABLE [dbo].[__bruin_tmp_abcefghi] AS\n" +
				strings.TrimSuffix(tt.query, ";") + ";\n" +
				"TRUNCATE TABLE [dbo].[Table];\n" +
				"INSERT INTO [dbo].[Table] SELECT * FROM [dbo].[__bruin_tmp_abcefghi];\n" +
				"DROP TABLE IF EXISTS [dbo].[__bruin_tmp_abcefghi];"
			assert.Equal(t, expected, result)
		})
	}
}

func TestBuildDDLQuery(t *testing.T) {
	t.Parallel()

	nullable := false
	asset := &pipeline.Asset{
		Name: "dbo.Table",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyDDL,
		},
		Columns: []pipeline.Column{
			{Name: "id", Type: "INT", PrimaryKey: true},
			{Name: "name", Type: "VARCHAR(100)", Nullable: pipeline.DefaultTrueBool{Value: &nullable}},
		},
	}

	result, err := buildDDLQuery(asset, "")
	require.NoError(t, err)

	expected := "IF OBJECT_ID('dbo.Table', 'U') IS NULL\n" +
		"BEGIN\n" +
		"CREATE TABLE [dbo].[Table] (\n" +
		"    [id] INT NOT NULL,\n" +
		"    [name] VARCHAR(100) NOT NULL,\n" +
		"    PRIMARY KEY ([id])\n" +
		")\n" +
		"END;"
	assert.Equal(t, expected, result)
}

func intp(i int) *int { return &i }

func TestColumnMetadataDDL(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "orders",
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns: []pipeline.Column{
			{Name: "amount", Type: "decimal", Precision: intp(10), Scale: intp(2)},
			{Name: "name", Type: "varchar", Length: intp(255)},
		},
	}
	render, err := NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Contains(t, render, "decimal(10, 2)")
	assert.Contains(t, render, "varchar(255)")
}

func TestDeleteInsertRejectsIncrementalPredicate(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "my.asset",
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyDeleteInsert,
			IncrementalKey:       "id",
			IncrementalPredicate: "dt >= '2026-07-01'",
		},
	}

	_, err := buildDeleteInsertQuery(asset, "SELECT 1")
	require.EqualError(t, err, "incremental_predicate is not supported for Fabric delete+insert materialization")
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	got, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "dbo.t", Type: pipeline.AssetTypeFabricQuery}, []sqlparser.Column{{Name: "note", Type: "VARCHAR"}, {Name: "Amount", Type: "DECIMAL(10, 2)"}})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE [dbo].[t] ADD [note] VARCHAR(8000) NULL",
		"ALTER TABLE [dbo].[t] ADD [Amount] DECIMAL(10, 2) NULL",
	}, got, "one nullable column per ALTER, as ingestr does; the table quoted as the insert writes it")

	unicode, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "dbo.t", Type: pipeline.AssetTypeFabricQuery}, []sqlparser.Column{{Name: "label", Type: "nvarchar(40)"}, {Name: "nc", Type: "NCHAR(2)"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE [dbo].[t] ADD [label] varchar(40) NULL", "ALTER TABLE [dbo].[t] ADD [nc] CHAR(2) NULL"}, unicode,
		"Fabric stores no NVARCHAR, as the SQL types write it for Fabric")
}
