package mssql

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializer_Render(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		task        *pipeline.Asset
		query       string
		want        string
		wantErr     bool
		fullRefresh bool
	}{
		{
			name:  "no materialization, return raw query",
			task:  &pipeline.Asset{},
			query: "SELECT 1",
			want:  "SELECT 1",
		},
		{
			name: "merge with merge_sql custom expressions",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "pk", PrimaryKey: true},
					{Name: "col1", MergeSQL: "min(target.col1, source.col1)"},
					{Name: "col2", MergeSQL: "target.col1 - source.col1"},
					{Name: "col3", UpdateOnMerge: true},
					{Name: "col4"},
				},
			},
			query: "SELECT pk, col1, col2, col3, col4 from input_table",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT pk, col1, col2, col3, col4 from input_table\\) source ON CHECKSUM\\(CASE WHEN 1 = 0 THEN source\\.pk ELSE target\\.pk END\\) = CHECKSUM\\(CASE WHEN 1 = 0 THEN target\\.pk ELSE source\\.pk END\\) AND \\(target\\.pk = source\\.pk OR \\(target\\.pk IS NULL AND source\\.pk IS NULL\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.col1 = min\\(target\\.col1, source\\.col1\\), target\\.col2 = target\\.col1 - source\\.col1, target\\.col3 = source\\.col3\n" +
				"WHEN NOT MATCHED THEN INSERT\\(pk, col1, col2, col3, col4\\) VALUES\\(pk, col1, col2, col3, col4\\);$",
		},
		{
			name: "merge with only merge_sql no update_on_merge",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "value", MergeSQL: "GREATEST(target.value, source.value)"},
					{Name: "count", MergeSQL: "target.count + source.count"},
					{Name: "status"},
				},
			},
			query: "SELECT id, value, count, status FROM source",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT id, value, count, status FROM source\\) source ON CHECKSUM\\(CASE WHEN 1 = 0 THEN source\\.id ELSE target\\.id END\\) = CHECKSUM\\(CASE WHEN 1 = 0 THEN target\\.id ELSE source\\.id END\\) AND \\(target\\.id = source\\.id OR \\(target\\.id IS NULL AND source\\.id IS NULL\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.value = GREATEST\\(target\\.value, source\\.value\\), target\\.count = target\\.count \\+ source\\.count\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, value, count, status\\) VALUES\\(id, value, count, status\\);$",
		},
		{
			name: "merge with both merge_sql and update_on_merge prioritizes merge_sql",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "col1", MergeSQL: "COALESCE(source.col1, target.col1)", UpdateOnMerge: true},
					{Name: "col2", UpdateOnMerge: true},
					{Name: "col3"},
				},
			},
			query: "SELECT id, col1, col2, col3 FROM source",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT id, col1, col2, col3 FROM source\\) source ON CHECKSUM\\(CASE WHEN 1 = 0 THEN source\\.id ELSE target\\.id END\\) = CHECKSUM\\(CASE WHEN 1 = 0 THEN target\\.id ELSE source\\.id END\\) AND \\(target\\.id = source\\.id OR \\(target\\.id IS NULL AND source\\.id IS NULL\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.col1 = COALESCE\\(source\\.col1, target\\.col1\\), target\\.col2 = source\\.col2\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, col1, col2, col3\\) VALUES\\(id, col1, col2, col3\\);$",
		},
		{
			name: "materialize to a view",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeView,
				},
			},
			query: "SELECT 1",
			want:  "^CREATE OR ALTER VIEW my\\.asset AS\nSELECT 1$",
		},
		{
			name: "materialize to a table, no partition or cluster, default to create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			query: "SELECT 1",
			want: "BEGIN TRANSACTION;\n" +
				"DROP TABLE IF EXISTS my\\.asset;\n" +
				"SELECT tmp\\.\\* INTO my.asset FROM \\(SELECT 1\\) AS tmp;\n" +
				"COMMIT;",
		},
		{
			name: "materialize to a table, no partition or cluster, full refresh defaults to create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			},
			fullRefresh: true,
			query:       "SELECT 1",
			want: "BEGIN TRANSACTION;\n" +
				"DROP TABLE IF EXISTS my\\.asset;\n" +
				"SELECT tmp\\.\\* INTO my.asset FROM \\(SELECT 1\\) AS tmp;\n" +
				"COMMIT;",
		},
		{
			name: "materialize to a table with cluster, single field to cluster",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyCreateReplace,
					ClusterBy: []string{"event_type"},
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "materialize to a table with cluster is unsupported",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyCreateReplace,
					ClusterBy: []string{"event_type", "event_name"},
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "materialize to a table with append",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query: "SELECT 1",
			want:  "INSERT INTO my.asset SELECT 1",
		},
		{
			name: "incremental strategies require the incremental_key to be set",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "incremental strategies require the incremental_key to be set",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},
		{
			name: "delete+insert builds a proper transaction",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "dt",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"SELECT alias\\.\\* INTO __bruin_tmp_.+ FROM \\(SELECT 1\n\\) AS alias;\n" +
				"DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "delete+insert adds the incremental predicate to the delete",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey:       "batch_id",
					IncrementalPredicate: "target.dt >= '2026-07-01'",
				},
			},
			query: "SELECT 1",
			want: "^BEGIN TRANSACTION;\n" +
				"SELECT alias\\.\\* INTO __bruin_tmp_.+ FROM \\(SELECT 1\n\\) AS alias;\n" +
				"DELETE target FROM my\\.asset AS target WHERE batch_id in \\(SELECT DISTINCT batch_id FROM __bruin_tmp_.+\\) AND \\(target\\.dt >= '2026-07-01'\\);\n" +
				"INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp_.+;\n" +
				"DROP TABLE IF EXISTS __bruin_tmp_.+;\n" +
				"COMMIT;$",
		},
		{
			name: "merge without columns",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{},
			},
			query:   "SELECT 1 as id",
			wantErr: true,
		},
		{
			name: "merge without primary keys",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int"},
				},
			},
			query:   "SELECT 1 as id",
			wantErr: true,
		},
		{
			name: "merge with primary keys",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true},
					{Name: "name", Type: "varchar", PrimaryKey: false, UpdateOnMerge: true},
				},
			},
			query: "SELECT 1 as id, 'abc' as name",
			want: "^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 'abc' as name\\) source ON CHECKSUM\\(CASE WHEN 1 = 0 THEN source\\.id ELSE target\\.id END\\) = CHECKSUM\\(CASE WHEN 1 = 0 THEN target\\.id ELSE source\\.id END\\) AND \\(target\\.id = source\\.id OR \\(target\\.id IS NULL AND source\\.id IS NULL\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.name = source\\.name\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, name\\) VALUES\\(id, name\\);$",
		},
		{
			name: "time_interval_no_incremental_key",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
				},
			},
			query:   "SELECT 1",
			wantErr: true,
		},

		{
			name: "time_interval_timestampgranularity",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
					IncrementalKey:  "ts",
				},
			},
			query: "SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}'",
			want: "^BEGIN TRANSACTION;\n" +
				"DELETE FROM my\\.asset WHERE ts BETWEEN '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"INSERT INTO my\\.asset SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}';\n" +
				"COMMIT;$",
		},
		{
			name: "time_interval_date",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
					IncrementalKey:  "dt",
				},
			},
			query: "SELECT dt, event_name from source_table where dt between '{{start_date}}' and '{{end_date}}'",
			want: "^BEGIN TRANSACTION;\n" +
				"DELETE FROM my\\.asset WHERE dt BETWEEN '{{start_date}}' AND '{{end_date}}';\n" +
				"INSERT INTO my\\.asset SELECT dt, event_name from source_table where dt between '{{start_date}}' and '{{end_date}}';\n" +
				"COMMIT;$",
		},
		{
			name: "ddl materialization creates schema and table from columns",
			task: &pipeline.Asset{
				Name: "cfg.ProfileTarget",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "TargetId", Type: "integer", PrimaryKey: true},
					{Name: "SchemaName", Type: "NVARCHAR(128)"},
					{Name: "TableName", Type: "NVARCHAR(128)"},
					{Name: "FilterPredicate", Type: "NVARCHAR(MAX)"},
					{Name: "IsEnabled", Type: "BIT"},
					{Name: "Notes", Type: "NVARCHAR(4000)"},
				},
			},
			query: "",
			want: "^IF SCHEMA_ID\\(N'cfg'\\) IS NULL\n" +
				"    EXEC\\(N'CREATE SCHEMA \\[cfg\\]'\\);\n" +
				"IF OBJECT_ID\\(N'cfg\\.ProfileTarget', N'U'\\) IS NULL\n" +
				"BEGIN\n" +
				"CREATE TABLE \\[cfg\\]\\.\\[ProfileTarget\\] \\(\n" +
				"    \\[TargetId\\] integer NOT NULL,\n" +
				"    \\[SchemaName\\] NVARCHAR\\(128\\),\n" +
				"    \\[TableName\\] NVARCHAR\\(128\\),\n" +
				"    \\[FilterPredicate\\] NVARCHAR\\(MAX\\),\n" +
				"    \\[IsEnabled\\] BIT,\n" +
				"    \\[Notes\\] NVARCHAR\\(4000\\),\n" +
				"    PRIMARY KEY \\(\\[TargetId\\]\\)\n" +
				"\\)\n" +
				"END;$",
		},
		{
			name: "ddl materialization requires columns",
			task: &pipeline.Asset{
				Name: "cfg.ProfileTarget",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
			},
			query:   "",
			wantErr: true,
		},
		{
			name: "ddl materialization requires column types",
			task: &pipeline.Asset{
				Name: "cfg.ProfileTarget",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "TargetId", PrimaryKey: true},
				},
			},
			query:   "",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m := NewMaterializer(tt.fullRefresh)
			render, err := m.Render(tt.task, tt.query)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Regexp(t, tt.want, render)
		})
	}
}

func TestCreateReplaceWithTypedColumns(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "dbo.customer_dim",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
		Columns: []pipeline.Column{
			{Name: "id", Type: "int", PrimaryKey: true},
			{Name: "customer_name", Type: "varchar", Length: intp(50)},
			{Name: "is_active", Type: "bit", Default: "1"},
		},
	}

	render, err := NewMaterializer(false).Render(asset, "SELECT id, customer_name, is_active FROM src.customers;")
	require.NoError(t, err)

	assert.NotContains(t, render, "SELECT tmp.* INTO")
	assert.Contains(t, render, "DROP TABLE IF EXISTS [dbo].[customer_dim]")
	assert.Contains(t, render, "CREATE TABLE [dbo].[customer_dim] (")
	assert.Contains(t, render, "[customer_name] varchar(50)")
	assert.Contains(t, render, "[is_active] bit DEFAULT 1")
	assert.Contains(t, render, "PRIMARY KEY ([id])")
	assert.Contains(t, render, "INSERT INTO [dbo].[customer_dim] ([id], [customer_name], [is_active]) SELECT id, customer_name, is_active FROM src.customers")
}

func TestCreateReplaceFallsBackToSelectIntoWithoutTypedColumns(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "dbo.customer_dim",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
		Columns: []pipeline.Column{
			{Name: "id", Type: "int"},
			{Name: "customer_name"},
		},
	}

	render, err := NewMaterializer(false).Render(asset, "SELECT id, customer_name FROM src.customers;")
	require.NoError(t, err)

	assert.Contains(t, render, "SELECT tmp.* INTO dbo.customer_dim")
	assert.NotContains(t, render, "CREATE TABLE [dbo].[customer_dim]")
}

func intp(i int) *int { return &i }

func TestColumnMetadataDDL(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "orders",
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns: []pipeline.Column{
			{Name: "amount", Type: "numeric", Precision: intp(10), Scale: intp(2), Default: "0"},
			{Name: "name", Type: "varchar", Length: intp(255), Collation: "en_US"},
			{Name: "customer_id", Type: "integer", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
		},
	}
	render, err := NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Contains(t, render, "numeric(10, 2)")
	assert.Contains(t, render, "varchar(255)")
	assert.Contains(t, render, "DEFAULT 0")
	assert.Contains(t, render, "COLLATE")
	assert.Contains(t, render, "REFERENCES")
}

func TestMergeWritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "dbo.t",
		Type:            pipeline.AssetTypeMsSQLQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		Columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "name", UpdateOnMerge: true}},
	}
	query := "SELECT id, name, signup_date FROM raw.src"
	merge, err := buildMergeQuery(asset.WithInsertColumns([]string{"id", "name", "signup_date"}), query)
	require.NoError(t, err)
	assert.Contains(t, merge, "WHEN MATCHED THEN UPDATE SET target.name = source.name\n", "only update_on_merge columns are updated, as before")
	assert.Contains(t, merge, "WHEN NOT MATCHED THEN INSERT([id], [name], [signup_date]) VALUES([id], [name], [signup_date])")
	before, err := buildMergeQuery(asset, query)
	require.NoError(t, err)
	assert.Contains(t, before, "WHEN NOT MATCHED THEN INSERT(id, name) VALUES(id, name)", "without the check's names: the declared columns")
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	cols := []sqlparser.Column{{Name: "note", Type: "VARCHAR"}, {Name: "label", Type: "nvarchar"}, {Name: "code", Type: "VARCHAR(20)"}, {Name: "Amount", Type: "NUMERIC(10, 2)"}}
	got, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "dbo.t", Type: pipeline.AssetTypeMsSQLQuery}, cols)
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE dbo.t ADD [note] VARCHAR(MAX) NULL, [label] NVARCHAR(MAX) NULL, [code] VARCHAR(20) NULL, [Amount] NUMERIC(10, 2) NULL"}, got,
		"one ALTER for all, nullable; a string without a length means one character here, so it gets the longest")

	synapse, err := (&DB{}).AddColumnsSQL(&pipeline.Asset{Name: "dbo.t", Type: pipeline.AssetTypeSynapseQuery}, cols[:2])
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE dbo.t ADD [note] VARCHAR(8000) NULL, [label] NVARCHAR(4000) NULL"}, synapse, "Synapse's longest lengths")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	got, err := (&DB{}).DropNotNullSQL(&pipeline.Asset{Name: "dbo.t"}, []sqlparser.Column{
		{Name: "name", Type: "varchar(20)", Definition: "varchar(20) COLLATE Latin1_General_CS_AS"},
		{Name: "amount", Type: "decimal(10, 2)", Definition: "decimal(10, 2)"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE dbo.t ALTER COLUMN [name] varchar(20) COLLATE Latin1_General_CS_AS NULL",
		"ALTER TABLE dbo.t ALTER COLUMN [amount] decimal(10, 2) NULL",
	}, got, "one ALTER per column, each restating its type and collation, only nullable")

	_, err = (&DB{}).DropNotNullSQL(&pipeline.Asset{Name: "dbo.t"}, []sqlparser.Column{{Name: "name"}})
	require.ErrorContains(t, err, "needs the column name's type")
}

func TestTSQLType(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		typ                      string
		length, precision, scale int
		want                     string
	}{
		{"varchar", 20, 0, 0, "varchar(20)"},
		{"varchar", -1, 0, 0, "varchar(MAX)"},
		{"nvarchar", 40, 0, 0, "nvarchar(20)"},
		{"nvarchar", -1, 0, 0, "nvarchar(MAX)"},
		{"decimal", 9, 10, 2, "decimal(10, 2)"},
		{"datetime2", 8, 27, 7, "datetime2(7)"},
		{"int", 4, 10, 0, "int"},
	} {
		assert.Equal(t, tt.want, tsqlType(tt.typ, tt.length, tt.precision, tt.scale), tt.typ)
	}
}
