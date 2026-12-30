package synapse

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializer_Render(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		task        *pipeline.Asset
		query       string
		want        []string
		wantErr     bool
		fullRefresh bool
	}{
		{
			name:  "no materialization, return raw query",
			task:  &pipeline.Asset{},
			query: "SELECT 1",
			want:  []string{"SELECT 1"},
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
			want: []string{
				"^DROP VIEW IF EXISTS my\\.asset;$",
				"^CREATE VIEW my\\.asset AS SELECT 1;$",
			},
		},
		{
			name: "materialize to a table, default to create+replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable,
				},
			},
			query: "SELECT 1",
			want: []string{"^SELECT tmp\\.\\* INTO #bruin_tmp_.+ FROM \\(SELECT 1\\) AS tmp;\n" +
				"IF OBJECT_ID\\('my\\.asset', 'U'\\) IS NOT NULL DROP TABLE my\\.asset;\n" +
				"SELECT \\* INTO my\\.asset FROM #bruin_tmp_.+;\n" +
				"DROP TABLE #bruin_tmp_.+;$"},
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
			want:    []string{},
			wantErr: true,
		},
		{
			name: "materialize to a table with append and full refresh results in create_replace",
			task: &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query:       "SELECT 1",
			fullRefresh: true,
			want: []string{"^SELECT tmp\\.\\* INTO #bruin_tmp_.+ FROM \\(SELECT 1\\) AS tmp;\n" +
				"IF OBJECT_ID\\('my\\.asset', 'U'\\) IS NOT NULL DROP TABLE my\\.asset;\n" +
				"SELECT \\* INTO my\\.asset FROM #bruin_tmp_.+;\n" +
				"DROP TABLE #bruin_tmp_.+;$"},
		},
		{
			name: "materialize to a table with append and full refresh parameter results in create_replace",
			task: &pipeline.Asset{
				Name:       "my.asset",
				Parameters: pipeline.ParameterMap{"full_refresh": true},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query: "SELECT 1",
			want: []string{"^SELECT tmp\\.\\* INTO #bruin_tmp_.+ FROM \\(SELECT 1\\) AS tmp;\n" +
				"IF OBJECT_ID\\('my\\.asset', 'U'\\) IS NOT NULL DROP TABLE my\\.asset;\n" +
				"SELECT \\* INTO my\\.asset FROM #bruin_tmp_.+;\n" +
				"DROP TABLE #bruin_tmp_.+;$"},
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
			want: []string{
				"^SELECT alias\\.\\* INTO __bruin_tmp_.+ AS alias;$",
				"^DELETE FROM my\\.asset WHERE dt in \\(SELECT DISTINCT dt FROM __bruin_tmp_.+\\);$",
				"^INSERT INTO my\\.asset SELECT \\* FROM __bruin_tmp_.+;$",
				"^DROP TABLE __bruin_tmp_.+;$",
			},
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
			want: []string{"^MERGE INTO my\\.asset target\n" +
				"USING \\(SELECT 1 as id, 'abc' as name\\) source ON CHECKSUM\\(CASE WHEN 1 = 0 THEN source\\.id ELSE target\\.id END\\) = CHECKSUM\\(CASE WHEN 1 = 0 THEN target\\.id ELSE source\\.id END\\) AND \\(target\\.id = source\\.id OR \\(target\\.id IS NULL AND source\\.id IS NULL\\)\\)\n" +
				"WHEN MATCHED THEN UPDATE SET target\\.name = source\\.name\n" +
				"WHEN NOT MATCHED THEN INSERT\\(id, name\\) VALUES\\(id, name\\);$"},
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
			want: []string{
				"DELETE FROM my.asset WHERE ts BETWEEN '{{start_timestamp}}' AND '{{end_timestamp}}'",
				"INSERT INTO my.asset SELECT ts, event_name from source_table where ts between '{{start_timestamp}}' AND '{{end_timestamp}}'",
			},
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
			want: []string{
				"DELETE FROM my.asset WHERE dt BETWEEN '{{start_date}}' AND '{{end_date}}'",
				"INSERT INTO my.asset SELECT dt, event_name from source_table where dt between '{{start_date}}' and '{{end_date}}'",
			},
		},
		{
			name: "ddl builds schema and create table statements",
			task: &pipeline.Asset{
				Name: "dbo.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "name", Type: "VARCHAR(100)"},
				},
			},
			query: "SELECT 1",
			want: []string{
				"^IF SCHEMA_ID\\(N'dbo'\\) IS NULL\n    EXEC\\(N'CREATE SCHEMA \\[dbo\\]'\\)$",
				"^IF OBJECT_ID\\(N'dbo\\.asset', N'U'\\) IS NULL\nBEGIN\nCREATE TABLE \\[dbo\\]\\.\\[asset\\] \\(\n" +
					"    \\[id\\] INT NOT NULL,\n" +
					"    \\[name\\] VARCHAR\\(100\\),\n" +
					"    PRIMARY KEY \\(\\[id\\]\\)\n" +
					"\\)\nEND$",
			},
		},
		{
			name: "ddl is preserved on full refresh",
			task: &pipeline.Asset{
				Name: "dbo.asset",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT"},
				},
			},
			fullRefresh: true,
			query:       "SELECT 1",
			want: []string{
				"^IF SCHEMA_ID\\(N'dbo'\\) IS NULL\n    EXEC\\(N'CREATE SCHEMA \\[dbo\\]'\\)$",
				"^IF OBJECT_ID\\(N'dbo\\.asset', N'U'\\) IS NULL\nBEGIN\nCREATE TABLE \\[dbo\\]\\.\\[asset\\] \\(\n" +
					"    \\[id\\] INT\n" +
					"\\)\nEND$",
			},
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

			for index, want := range tt.want {
				assert.Regexp(t, want, render[index])
			}
		})
	}
}

func intp(i int) *int { return &i }

func TestColumnMetadataDDL(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "orders",
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns: []pipeline.Column{
			{Name: "amount", Type: "numeric", Precision: intp(10), Scale: intp(2), Default: "0"},
			{Name: "name", Type: "varchar", Length: intp(255), Collation: "Latin1_General_CI_AS"},
			{Name: "customer_id", Type: "int", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
		},
	}
	parts, err := NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	require.NotEmpty(t, parts)
	createTable := parts[len(parts)-1]
	require.Contains(t, createTable, "numeric(10, 2)")
	require.Contains(t, createTable, "varchar(255)")
	require.Contains(t, createTable, "DEFAULT 0")
	require.Contains(t, createTable, "COLLATE")
	require.NotContains(t, createTable, "REFERENCES")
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

	_, err := buildIncrementalQuery(asset, "SELECT 1")
	require.EqualError(t, err, "incremental_predicate is not supported for Synapse delete+insert materialization")
}

func TestMergeWritesTheQuerysColumnsWithSchemaEvolution(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "dbo.t",
		Type:            pipeline.AssetTypeSynapseQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		Columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "name", UpdateOnMerge: true}},
	}
	query := "SELECT id, name, signup_date FROM raw.src"
	merge, err := buildMergeQuery(asset.WithInsertColumns([]string{"id", "name", "signup_date"}), query)
	require.NoError(t, err)
	assert.Contains(t, merge[0], "WHEN NOT MATCHED THEN INSERT([id], [name], [signup_date]) VALUES([id], [name], [signup_date])")
	before, err := buildMergeQuery(asset, query)
	require.NoError(t, err)
	assert.Contains(t, before[0], "WHEN NOT MATCHED THEN INSERT(id, name) VALUES(id, name)", "without the check's names: the declared columns")
}
