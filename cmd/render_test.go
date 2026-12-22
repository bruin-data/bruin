package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/databricks"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type mockBuilder struct {
	mock.Mock
}

func (m *mockBuilder) CreateAssetFromFile(path string, foundPipeline *pipeline.Pipeline) (*pipeline.Asset, error) {
	called := m.Called(path, foundPipeline)
	if called.Get(0) == nil {
		return nil, called.Error(1)
	}

	return called.Get(0).(*pipeline.Asset), called.Error(1)
}

type mockExtractor struct {
	mock.Mock
}

func (m *mockExtractor) ExtractQueriesFromString(content string) ([]*query.Query, error) {
	res := m.Called(content)
	if res.Get(0) == nil {
		return nil, res.Error(1)
	}

	return res.Get(0).([]*query.Query), res.Error(1)
}

type mockMaterializer struct {
	mock.Mock
}

func (m *mockMaterializer) Render(task *pipeline.Asset, query string) (string, error) {
	res := m.Called(task, query)
	return res.String(0), res.Error(1)
}

type mockWriter struct {
	mock.Mock
}

func (m *mockWriter) Write(p []byte) (int, error) {
	copied := append([]byte(nil), p...)
	res := m.Called(copied)
	return res.Int(0), res.Error(1)
}

func TestRenderCommand_Run(t *testing.T) {
	t.Parallel()

	bqAsset := &pipeline.Asset{
		Name: "asset1",
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Path: "/path/to/executable",
		},
	}

	nonBqAsset := &pipeline.Asset{
		Name: "non-bq",
		Type: pipeline.AssetTypeEmpty,
		ExecutableFile: pipeline.ExecutableFile{
			Path: "/path/to/executable2",
		},
	}

	type fields struct {
		extractor      *mockExtractor
		bqMaterializer *mockMaterializer
		builder        *mockBuilder
		writer         *mockWriter
	}
	type args struct {
		task *pipeline.Asset
	}
	tests := []struct {
		name     string
		setup    func(*testing.T, *fields)
		args     args
		output   string
		rawQuery bool
		wantErr  assert.ErrorAssertionFunc
	}{
		{
			name: "should return error if task path is empty",
			args: args{
				task: nil,
			},
			wantErr: assert.Error,
		},
		{
			name: "should return error if failed to extract queries from file",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Name: "asset1",
				},
			},
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return(nil, assert.AnError)
			},
			wantErr: assert.Error,
		},
		{
			name: "should return error if materialization fails",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Name: "asset1",
				},
			},
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "some query"}}, nil)

				f.bqMaterializer.On("Render", mock.Anything, "some query").
					Return("", assert.AnError)
			},
			wantErr: assert.Error,
		},
		{
			name: "should materialize if asset is a bigquery query",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Name: "asset1",
				},
			},
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "extracted query"}}, nil)
				f.bqMaterializer.On("Render", mock.Anything, "extracted query").
					Return("some-materialized-query", nil)

				f.writer.On("Write", []byte("some-materialized-query\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should include hooks around materialized query",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
					Name: "asset1",
				},
			},
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "extracted query"}}, nil)
				f.bqMaterializer.On("Render", mock.Anything, "extracted query").
					Return("materialized query", nil)

				f.writer.On("Write", []byte("select 1;\nmaterialized query;\nselect 2;\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should wrap hooks for json output",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1;"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
					Name: "asset1",
				},
			},
			output: "json",
			setup: func(t *testing.T, f *fields) {
				t.Helper()

				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "extracted query"}}, nil)
				f.bqMaterializer.On("Render", mock.Anything, "extracted query").
					Return("materialized query", nil)

				expected, err := json.Marshal(map[string]string{
					"query": "select 1;\nmaterialized query;\nselect 2;",
				})
				require.NoError(t, err)
				f.writer.On("Write", expected).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should wrap hooks once after time_interval re-extract",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "/path/to/executable",
						Content: "select * from src",
					},
					Materialization: pipeline.Materialization{
						Strategy: pipeline.MaterializationStrategyTimeInterval,
					},
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
					Name: "asset1",
				},
			},
			output: "json",
			setup: func(t *testing.T, f *fields) {
				t.Helper()

				f.extractor.On("ExtractQueriesFromString", "select * from src").
					Return([]*query.Query{{Query: "base query"}}, nil)
				f.bqMaterializer.On("Render", mock.Anything, "base query").
					Return("materialized query", nil)
				f.extractor.On("ExtractQueriesFromString", "materialized query").
					Return([]*query.Query{{Query: "re-extracted query"}}, nil)

				expected, err := json.Marshal(map[string]string{
					"query": "select 1;\nre-extracted query;\nselect 2;",
				})
				require.NoError(t, err)
				f.writer.On("Write", expected).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should skip materialization if asset is a not bigquery query",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeSnowflakeQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Name: "asset1",
				},
			},
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", nonBqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "SELECT * FROM nonbq.table1"}}, nil)

				f.writer.On("Write", []byte("SELECT * FROM nonbq.table1\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should return raw query when rawQuery is true",
			args: args{
				task: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path: "/path/to/executable",
					},
					Name: "asset1",
				},
			},
			rawQuery: true,
			setup: func(_ *testing.T, f *fields) {
				f.extractor.On("ExtractQueriesFromString", bqAsset.ExecutableFile.Content).
					Return([]*query.Query{{Query: "SELECT * FROM my_table"}}, nil)
				f.writer.On("Write", []byte("SELECT * FROM my_table\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := &fields{
				extractor:      new(mockExtractor),
				bqMaterializer: new(mockMaterializer),
				builder:        new(mockBuilder),
				writer:         new(mockWriter),
			}

			if tt.setup != nil {
				tt.setup(t, f)
			}

			render := &RenderCommand{
				extractor: f.extractor,
				materializers: map[pipeline.AssetType]queryMaterializer{
					pipeline.AssetTypeBigqueryQuery: f.bqMaterializer,
				},
				builder:  f.builder,
				writer:   f.writer,
				output:   tt.output,
				rawQuery: tt.rawQuery,
			}

			// Create an instance of ExecutionParameters
			params := ModifierInfo{
				StartDate:      time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
				EndDate:        time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
				ApplyModifiers: false,
			}

			tt.wantErr(t, render.Run(&pipeline.Pipeline{}, tt.args.task, params))
			f.extractor.AssertExpectations(t)
			f.bqMaterializer.AssertExpectations(t)
			f.builder.AssertExpectations(t)
			f.writer.AssertExpectations(t)
		})
	}
}

type mockTableRenamer struct {
	mock.Mock
}

func (m *mockTableRenamer) UsedTables(sql, dialect string) ([]string, error) {
	res := m.Called(sql, dialect)
	return res.Get(0).([]string), res.Error(1)
}

func (m *mockTableRenamer) RenameTables(sql, dialect string, tableMapping map[string]string) (string, error) {
	res := m.Called(sql, dialect, tableMapping)
	return res.String(0), res.Error(1)
}

func TestRenderCommandRenamesSelfReferencesForSchemaPrefix(t *testing.T) {
	t.Parallel()

	const selfReferencing = "SELECT * FROM raw.events WHERE id > (SELECT max(id) FROM mart.events)"

	tests := []struct {
		name       string
		assetName  string
		assetType  pipeline.AssetType
		namePrefix pipeline.NamePrefix
		query      string
		setup      func(r *mockTableRenamer)
		want       string
	}{
		{
			name:       "self reference is pointed at the prefixed table",
			assetName:  "dev_mart.events",
			assetType:  pipeline.AssetTypeBigqueryQuery,
			namePrefix: pipeline.NamePrefix{Schema: "dev_"},
			query:      selfReferencing,
			setup: func(r *mockTableRenamer) {
				r.On("UsedTables", selfReferencing, "bigquery").Return([]string{"raw.events", "mart.events"}, nil)
				r.On("RenameTables", selfReferencing, "bigquery", map[string]string{"mart.events": "dev_mart.events"}).
					Return("SELECT * FROM raw.events WHERE id > (SELECT MAX(id) FROM dev_mart.events)", nil)
			},
			want: "SELECT * FROM raw.events WHERE id > (SELECT MAX(id) FROM dev_mart.events)",
		},
		{
			name:       "query without a self reference is left untouched",
			assetName:  "dev_mart.events",
			assetType:  pipeline.AssetTypeBigqueryQuery,
			namePrefix: pipeline.NamePrefix{Schema: "dev_"},
			query:      "SELECT * FROM raw.events",
			setup: func(r *mockTableRenamer) {
				r.On("UsedTables", "SELECT * FROM raw.events", "bigquery").Return([]string{"raw.events"}, nil)
			},
			want: "SELECT * FROM raw.events",
		},
		{
			name:       "differently cased self reference is left as is, like bruin run",
			assetName:  "dev_mart.events",
			assetType:  pipeline.AssetTypeBigqueryQuery,
			namePrefix: pipeline.NamePrefix{Schema: "dev_"},
			query:      "SELECT * FROM MART.events",
			setup: func(r *mockTableRenamer) {
				r.On("UsedTables", "SELECT * FROM MART.events", "bigquery").Return([]string{"MART.events"}, nil)
			},
			want: "SELECT * FROM MART.events",
		},
		{
			name:      "no schema prefix, parser is not used",
			assetName: "mart.events",
			assetType: pipeline.AssetTypeBigqueryQuery,
			query:     selfReferencing,
			want:      selfReferencing,
		},
		{
			name:       "query sensors are left untouched",
			assetName:  "dev_mart.events",
			assetType:  pipeline.AssetTypeBigqueryQuerySensor,
			namePrefix: pipeline.NamePrefix{Schema: "dev_"},
			query:      selfReferencing,
			want:       selfReferencing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			extractor := new(mockExtractor)
			extractor.On("ExtractQueriesFromString", tt.query).Return([]*query.Query{{Query: tt.query}}, nil)
			renamer := new(mockTableRenamer)
			if tt.setup != nil {
				tt.setup(renamer)
			}
			asset := &pipeline.Asset{
				Name:           tt.assetName,
				Type:           tt.assetType,
				ExecutableFile: pipeline.ExecutableFile{Content: tt.query},
				Parameters:     pipeline.ParameterMap{"query": tt.query},
			}
			writer := new(bytes.Buffer)
			render := &RenderCommand{
				extractor:    extractor,
				tableRenamer: renamer,
				namePrefix:   tt.namePrefix,
				writer:       writer,
				output:       "json",
			}

			require.NoError(t, render.Run(&pipeline.Pipeline{}, asset, ModifierInfo{}))
			var payload map[string]string
			require.NoError(t, json.Unmarshal(writer.Bytes(), &payload))
			assert.Equal(t, tt.want, payload["query"])
			renamer.AssertExpectations(t)
		})
	}
}

// Oracle strategies wrap the query in a PL/SQL block, which the SQL parser cannot read.
func TestRenderCommandRenamesSelfReferencesInsideOraclePLSQL(t *testing.T) {
	t.Parallel()

	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	require.NoError(t, parser.Start())

	for strategy, tt := range map[pipeline.MaterializationStrategy]struct{ query, want string }{
		pipeline.MaterializationStrategyTruncateInsert: {
			"SELECT 1 AS id FROM dual WHERE NOT EXISTS (SELECT 1 FROM mart.events e)",
			"BEGIN\n   EXECUTE IMMEDIATE 'TRUNCATE TABLE dev_mart.jane_events';\n   INSERT INTO dev_mart.jane_events SELECT 1 AS id FROM dual WHERE NOT EXISTS(SELECT 1 FROM dev_mart.jane_events e)\n;\nEND;",
		},
		pipeline.MaterializationStrategyDDL: {"", "BEGIN\n   BEGIN\n      EXECUTE IMMEDIATE 'CREATE TABLE dev_mart.jane_events (\n   id NUMBER\n)';\n   EXCEPTION\n      WHEN OTHERS THEN\n         IF SQLCODE != -955 THEN\n            RAISE;\n         END IF;\n   END;\nEND;"},
	} {
		extractor := new(mockExtractor)
		extractor.On("ExtractQueriesFromString", tt.query).Return([]*query.Query{{Query: tt.query}}, nil)
		writer := new(bytes.Buffer)
		render := &RenderCommand{
			extractor:     extractor,
			materializers: map[pipeline.AssetType]queryMaterializer{pipeline.AssetTypeOracleQuery: oracle.NewMaterializer(false)},
			tableRenamer:  parser,
			namePrefix:    pipeline.NamePrefix{Schema: "dev_", Table: "jane_"},
			writer:        writer,
			output:        "json",
		}
		require.NoError(t, render.Run(&pipeline.Pipeline{}, &pipeline.Asset{
			Name:            "dev_mart.jane_events",
			Type:            pipeline.AssetTypeOracleQuery,
			ExecutableFile:  pipeline.ExecutableFile{Content: tt.query},
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
			Columns:         []pipeline.Column{{Name: "id", Type: "NUMBER"}},
		}, ModifierInfo{}), writer.String())

		var payload map[string]string
		require.NoError(t, json.Unmarshal(writer.Bytes(), &payload))
		assert.Equal(t, tt.want, payload["query"])
	}
}

func TestRenderCommandUsesSparkRendererHookOrdering(t *testing.T) {
	t.Parallel()

	extractor := new(mockExtractor)
	extractor.On("ExtractQueriesFromString", "script").Return([]*query.Query{{
		Query: "USE local.analytics; SELECT 1;",
	}}, nil)
	writer := new(bytes.Buffer)
	asset := &pipeline.Asset{
		Name: "local.analytics.events",
		Type: pipeline.AssetTypeSparkQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Content: "script",
		},
		Materialization: pipeline.Materialization{
			Type: pipeline.MaterializationTypeTable,
		},
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{{Query: "SET spark.sql.adaptive.enabled = true"}},
		},
	}
	render := &RenderCommand{
		extractor: extractor,
		materializers: map[pipeline.AssetType]queryMaterializer{
			pipeline.AssetTypeSparkQuery: spark.NewRenderer(false),
		},
		writer: writer,
		output: "json",
	}

	require.NoError(t, render.Run(&pipeline.Pipeline{}, asset, ModifierInfo{}))
	var payload map[string]string
	require.NoError(t, json.Unmarshal(writer.Bytes(), &payload))
	rendered := payload["query"]
	require.Equal(t, 1, strings.Count(rendered, "SET spark.sql.adaptive.enabled = true"))
	require.Less(t, strings.Index(rendered, "USE local.analytics"), strings.Index(rendered, "SET spark.sql.adaptive.enabled = true"))
	require.Less(t, strings.Index(rendered, "SET spark.sql.adaptive.enabled = true"), strings.Index(rendered, "CREATE TABLE"))
	extractor.AssertExpectations(t)
}

func TestRenderCommand_Run_QuerySensors(t *testing.T) { //nolint:paralleltest
	tests := []struct {
		name     string
		task     *pipeline.Asset
		setup    func(*testing.T, *mockExtractor, *mockMaterializer, *mockWriter)
		output   string
		rawQuery bool
		wantErr  assert.ErrorAssertionFunc
	}{
		{
			name: "should extract query from parameters for BigQuery query sensor",
			task: &pipeline.Asset{
				Name: "bq-sensor",
				Type: pipeline.AssetTypeBigqueryQuerySensor,
				Parameters: pipeline.ParameterMap{
					"query": "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '{{ start_date }}'",
				},
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "/path/to/sensor.task.yml",
					Content: "sensor:\ntype: bq.sensor.query\nparameters:\n  query: SELECT...",
				},
			},
			setup: func(_ *testing.T, extractor *mockExtractor, materializer *mockMaterializer, writer *mockWriter) {
				extractor.On("ExtractQueriesFromString", "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '{{ start_date }}'").
					Return([]*query.Query{{Query: "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'"}}, nil)
				materializer.On("Render", mock.Anything, "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'").
					Return("SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'", nil)
				writer.On("Write", []byte("SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should wrap hooks for query sensors",
			task: &pipeline.Asset{
				Name: "bq-sensor",
				Type: pipeline.AssetTypeBigqueryQuerySensor,
				Parameters: pipeline.ParameterMap{
					"query": "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '{{ start_date }}'",
				},
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 1"}},
					Post: []pipeline.Hook{{Query: "select 2"}},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "/path/to/sensor.task.yml",
					Content: "sensor:\ntype: bq.sensor.query\nparameters:\n  query: SELECT...",
				},
			},
			output: "json",
			setup: func(t *testing.T, extractor *mockExtractor, materializer *mockMaterializer, writer *mockWriter) {
				t.Helper()

				extractor.On("ExtractQueriesFromString", "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '{{ start_date }}'").
					Return([]*query.Query{{Query: "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'"}}, nil)
				materializer.On("Render", mock.Anything, "SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'").
					Return("SELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01'", nil)
				expected, err := json.Marshal(map[string]string{
					"query": "select 1;\nSELECT COUNT(*) FROM `project.dataset.table` WHERE created_at > '2024-01-01';\nselect 2;",
				})
				require.NoError(t, err)
				writer.On("Write", expected).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should extract query from parameters for Snowflake query sensor",
			task: &pipeline.Asset{
				Name: "sf-sensor",
				Type: pipeline.AssetTypeSnowflakeQuerySensor,
				Parameters: pipeline.ParameterMap{
					"query": "SELECT * FROM sensor_table WHERE timestamp > '{{ start_date }}'",
				},
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "/path/to/sensor.task.yml",
					Content: "sensor:\ntype: sf.sensor.query\nparameters:\n  query: SELECT...",
				},
			},
			setup: func(_ *testing.T, extractor *mockExtractor, materializer *mockMaterializer, writer *mockWriter) {
				extractor.On("ExtractQueriesFromString", "SELECT * FROM sensor_table WHERE timestamp > '{{ start_date }}'").
					Return([]*query.Query{{Query: "SELECT * FROM sensor_table WHERE timestamp > '2024-01-01'"}}, nil)
				materializer.On("Render", mock.Anything, "SELECT * FROM sensor_table WHERE timestamp > '2024-01-01'").
					Return("SELECT * FROM sensor_table WHERE timestamp > '2024-01-01'", nil)
				writer.On("Write", []byte("SELECT * FROM sensor_table WHERE timestamp > '2024-01-01'\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
		{
			name: "should return error if query sensor missing query parameter",
			task: &pipeline.Asset{
				Name: "bq-sensor",
				Type: pipeline.AssetTypeBigqueryQuerySensor,
				Parameters: pipeline.ParameterMap{
					"project_id": "my-project",
				},
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "/path/to/sensor.task.yml",
					Content: "sensor:\ntype: bq.sensor.query\nparameters:\n  project_id: my-project",
				},
			},
			setup: func(_ *testing.T, extractor *mockExtractor, materializer *mockMaterializer, writer *mockWriter) {
				// No expectations set since it should fail early
			},
			wantErr: assert.Error,
		},
		{
			name: "should use ExecutableFile.Content for regular query assets",
			task: &pipeline.Asset{
				Name: "regular-query",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "/path/to/query.sql",
					Content: "SELECT * FROM regular_table WHERE date = '{{ start_date }}'",
				},
			},
			setup: func(_ *testing.T, extractor *mockExtractor, materializer *mockMaterializer, writer *mockWriter) {
				extractor.On("ExtractQueriesFromString", "SELECT * FROM regular_table WHERE date = '{{ start_date }}'").
					Return([]*query.Query{{Query: "SELECT * FROM regular_table WHERE date = '2024-01-01'"}}, nil)
				materializer.On("Render", mock.Anything, "SELECT * FROM regular_table WHERE date = '2024-01-01'").
					Return("SELECT * FROM regular_table WHERE date = '2024-01-01'", nil)
				writer.On("Write", []byte("SELECT * FROM regular_table WHERE date = '2024-01-01'\n")).
					Return(0, nil)
			},
			wantErr: assert.NoError,
		},
	}

	for _, tt := range tests { //nolint:paralleltest
		t.Run(tt.name, func(t *testing.T) {
			extractor := new(mockExtractor)
			materializer := new(mockMaterializer)
			writer := new(mockWriter)

			if tt.setup != nil {
				tt.setup(t, extractor, materializer, writer)
			}

			render := &RenderCommand{
				extractor: extractor,
				materializers: map[pipeline.AssetType]queryMaterializer{
					pipeline.AssetTypeBigqueryQuery:        materializer,
					pipeline.AssetTypeBigqueryQuerySensor:  materializer,
					pipeline.AssetTypeSnowflakeQuerySensor: materializer,
				},
				writer:   writer,
				output:   tt.output,
				rawQuery: tt.rawQuery,
			}

			params := ModifierInfo{
				StartDate:      time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
				EndDate:        time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
				ApplyModifiers: false,
			}

			tt.wantErr(t, render.Run(&pipeline.Pipeline{}, tt.task, params))
			extractor.AssertExpectations(t)
			materializer.AssertExpectations(t)
			writer.AssertExpectations(t)
		})
	}
}

func TestLoadRenderConfig_AppliesFullRefreshRestriction(t *testing.T) {
	t.Parallel()

	renderFS := afero.NewMemMapFs()
	configPath := "/repo/.bruin.yml"
	err := afero.WriteFile(renderFS, configPath, []byte(`default_environment: prod
environments:
  prod:
    config:
      full_refresh_restricted: true
    connections:
      duckdb:
        - name: duckdb-default
          path: duckdb.db
`), 0o644)
	require.NoError(t, err)

	cm, err := loadRenderConfig(renderFS, "/repo/pipeline/assets/asset.sql", configPath, false)
	require.NoError(t, err)
	require.NotNil(t, cm)

	asset := &pipeline.Asset{Name: "asset"}
	applyEnvironmentRefreshRestrictionToAsset(cm.SelectedEnvironment, asset)

	require.NotNil(t, asset.RefreshRestricted)
	assert.True(t, *asset.RefreshRestricted)
}

func TestIsQuerySensorAsset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		assetType pipeline.AssetType
		expected  bool
	}{
		{
			name:      "BigQuery query sensor should be detected",
			assetType: pipeline.AssetTypeBigqueryQuerySensor,
			expected:  true,
		},
		{
			name:      "Snowflake query sensor should be detected",
			assetType: pipeline.AssetTypeSnowflakeQuerySensor,
			expected:  true,
		},
		{
			name:      "PostgreSQL query sensor should be detected",
			assetType: pipeline.AssetTypePostgresQuerySensor,
			expected:  true,
		},
		{
			name:      "Athena query sensor should be detected",
			assetType: pipeline.AssetTypeAthenaSQLSensor,
			expected:  true,
		},
		{
			name:      "BigQuery table sensor should NOT be detected",
			assetType: pipeline.AssetTypeBigqueryTableSensor,
			expected:  false,
		},
		{
			name:      "Snowflake table sensor should NOT be detected",
			assetType: pipeline.AssetTypeSnowflakeTableSensor,
			expected:  false,
		},
		{
			name:      "Regular BigQuery query should NOT be detected",
			assetType: pipeline.AssetTypeBigqueryQuery,
			expected:  false,
		},
		{
			name:      "S3 key sensor should NOT be detected",
			assetType: pipeline.AssetTypeS3KeySensor,
			expected:  false,
		},
		{
			name:      "Custom query sensor with .sensor.query suffix should be detected",
			assetType: pipeline.AssetType("custom.sensor.query"),
			expected:  true,
		},
		{
			name:      "Empty asset type should NOT be detected",
			assetType: pipeline.AssetType(""),
			expected:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := isQuerySensorAsset(tt.assetType)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestModifyExtractor(t *testing.T) {
	t.Parallel()
	type args struct {
		task   *pipeline.Asset
		params ModifierInfo
		query  string
	}

	tests := []struct {
		name      string
		args      args
		wantErr   assert.ErrorAssertionFunc
		wantQuery string
	}{
		{
			name: "test modifying extractor",
			args: args{
				task: &pipeline.Asset{
					Name:           "Asset1",
					Type:           pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{},
					IntervalModifiers: pipeline.IntervalModifiers{
						Start: pipeline.TimeModifier{Days: 1},
						End:   pipeline.TimeModifier{Days: 0},
					},
				},
				params: ModifierInfo{
					StartDate:      time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
					EndDate:        time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
					ApplyModifiers: true,
				},
				query: "SELECT * FROM asset1 WHERE date(timestamp_col) = '{{ start_date }}'",
			},
			wantErr:   assert.NoError,
			wantQuery: "SELECT * FROM asset1 WHERE date(timestamp_col) = '2024-01-02'",
		},
		{
			name: "test modifying extractor with no modifiers",
			args: args{
				task: &pipeline.Asset{
					Name:           "Asset1",
					Type:           pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{},
					IntervalModifiers: pipeline.IntervalModifiers{
						Start: pipeline.TimeModifier{Days: 0},
						End:   pipeline.TimeModifier{Days: 0},
					},
				},
				params: ModifierInfo{
					StartDate:      time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
					EndDate:        time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
					ApplyModifiers: true,
				},
				query: "SELECT * FROM asset1 WHERE date(timestamp_col) = '{{ start_date }}'",
			},
			wantErr:   assert.NoError,
			wantQuery: "SELECT * FROM asset1 WHERE date(timestamp_col) = '2024-01-01'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			extractor, err := modifyExtractor(tt.args.params, &pipeline.Pipeline{}, tt.args.task)
			require.NoError(t, err)
			qry, err := extractor.ExtractQueriesFromString(tt.args.query)
			require.NoError(t, err)
			assert.Equal(t, tt.wantQuery, qry[0].Query)
		})
	}
}

func TestRenderPlatformSettingsForRenderResolvesDatabricksTemplates(t *testing.T) {
	t.Parallel()

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	pl := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"format": map[string]any{"type": "string", "default": "delta"},
			"bucket": map[string]any{"type": "string", "default": "lake"},
		},
	}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeDatabricksQuery,
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
		Databricks: pipeline.DatabricksConfig{
			FileFormat:   "{{ var.format }}",
			LocationRoot: "s3://{{ var.bucket }}/root",
		},
	}

	renderer := jinja.NewRendererWithStartEndDatesAndMacros(&start, &end, &start, pl.Name, "your-run-id", pl.Variables.Value(), "")
	forAsset, err := renderer.CloneForAsset(context.Background(), pl, asset)
	require.NoError(t, err)
	require.NoError(t, renderPlatformSettingsForRender(asset, forAsset))

	assert.Equal(t, "delta", asset.Databricks.FileFormat)
	assert.Equal(t, "s3://lake/root", asset.Databricks.LocationRoot)

	got, err := databricks.NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "USING DELTA")
	assert.Contains(t, got[0], "LOCATION 's3://lake/root/orders'")
}

func TestRenderPlatformSettingsForRenderResolvesStarRocksTemplates(t *testing.T) {
	t.Parallel()

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	pl := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"hours":    map[string]any{"type": "string", "default": "2"},
			"dist_col": map[string]any{"type": "string", "default": "account_id"},
			"role":     map[string]any{"type": "string", "default": "analyst"},
		},
	}
	asset := &pipeline.Asset{
		Name: "analytics.mv_orders",
		Type: pipeline.AssetTypeStarRocksQuery,
		Materialization: pipeline.Materialization{
			Type: pipeline.MaterializationTypeMaterializedView,
		},
		StarRocks: pipeline.StarRocksConfig{
			DistributedBy: []string{"{{ var.dist_col }}"},
			RefreshMethod: "ASYNC EVERY (INTERVAL {{ var.hours }} HOUR)",
			Grants:        map[string][]string{"SELECT": {"{{ var.role }}"}},
		},
	}

	renderer := jinja.NewRendererWithStartEndDatesAndMacros(&start, &end, &start, pl.Name, "your-run-id", pl.Variables.Value(), "")
	forAsset, err := renderer.CloneForAsset(context.Background(), pl, asset)
	require.NoError(t, err)
	require.NoError(t, renderPlatformSettingsForRender(asset, forAsset))

	assert.Equal(t, []string{"account_id"}, asset.StarRocks.DistributedBy)
	assert.Equal(t, "ASYNC EVERY (INTERVAL 2 HOUR)", asset.StarRocks.RefreshMethod)

	got, err := starrocks.NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Contains(t, got, "DISTRIBUTED BY HASH(`account_id`)")
	assert.Contains(t, got, "REFRESH ASYNC EVERY (INTERVAL 2 HOUR)")
	assert.Contains(t, got, "TO ROLE analyst;")
}

func TestRenderPlatformSettingsForRenderResolvesDuckDBTemplates(t *testing.T) {
	t.Parallel()

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	pl := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"env":    map[string]any{"type": "string", "default": "prod"},
			"region": map[string]any{"type": "string", "default": "eu-west-1"},
		},
	}
	asset := &pipeline.Asset{
		Name:            "exports.orders",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
		DuckDB: pipeline.DuckDBConfig{
			Location: "s3://bucket/{{ var.env }}/orders.parquet",
			Settings: map[string]string{"s3_region": "{{ var.region }}"},
		},
	}

	renderer := jinja.NewRendererWithStartEndDatesAndMacros(&start, &end, &start, pl.Name, "your-run-id", pl.Variables.Value(), "")
	forAsset, err := renderer.CloneForAsset(context.Background(), pl, asset)
	require.NoError(t, err)
	require.NoError(t, renderPlatformSettingsForRender(asset, forAsset))

	got, err := duck.NewMaterializer(false).Render(asset, "SELECT 1")
	require.NoError(t, err)
	assert.Contains(t, got, "SET s3_region = 'eu-west-1';")
	assert.Contains(t, got, "TO 's3://bucket/prod/orders.parquet'")
}

func TestRenderPlatformSettingsForRenderResolvesAthenaTemplates(t *testing.T) {
	t.Parallel()

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	pl := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"env":    map[string]any{"type": "string", "default": "prod"},
			"format": map[string]any{"type": "string", "default": "orc"},
		},
	}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			Strategy:    pipeline.MaterializationStrategyCreateReplace,
			PartitionBy: "region",
		},
		Athena: pipeline.AthenaConfig{
			Location: "s3://lake/{{ var.env }}/orders",
			Format:   "{{ var.format }}",
		},
	}

	renderer := jinja.NewRendererWithStartEndDatesAndMacros(&start, &end, &start, pl.Name, "your-run-id", pl.Variables.Value(), "")
	forAsset, err := renderer.CloneForAsset(context.Background(), pl, asset)
	require.NoError(t, err)
	require.NoError(t, renderPlatformSettingsForRender(asset, forAsset))

	got, err := athena.NewMaterializer(false).Render(asset, "SELECT 1", "s3://default")
	require.NoError(t, err)
	require.NotEmpty(t, got)
	assert.Contains(t, got[0], "location='s3://lake/prod/orders/__bruin_tmp_")
	assert.Contains(t, got[0], "format='ORC'")
	assert.Contains(t, got[0], "partitioning = ARRAY['region']")
}
