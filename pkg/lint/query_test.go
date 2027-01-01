package lint

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type mockValidator struct {
	mock.Mock
}

func (m *mockValidator) IsValid(ctx context.Context, query *query.Query) (bool, error) {
	res := m.Called(ctx, query)
	return res.Bool(0), res.Error(1)
}

type mockConnectionManager struct {
	mock.Mock
}

func (m *mockConnectionManager) GetConnection(conn string) any {
	res := m.Called(conn)
	return res.Get(0)
}

type mockExtractor struct {
	mock.Mock
}

func (m *mockExtractor) ExtractQueriesFromString(content string) ([]*query.Query, error) {
	res := m.Called(content)
	return res.Get(0).([]*query.Query), res.Error(1)
}

func (m *mockExtractor) CloneForAsset(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) (query.QueryExtractor, error) {
	res := m.Called(ctx, p, t)
	return res.Get(0).(query.QueryExtractor), res.Error(1)
}

func (m *mockExtractor) ReextractQueriesFromSlice(content []string) ([]string, error) {
	res := m.Called(content)
	return res.Get(0).([]string), res.Error(1)
}

type mockMaterializer struct {
	mock.Mock
}

func (m *mockMaterializer) Render(task *pipeline.Asset, query string) (string, error) {
	res := m.Called(task, query)
	return res.Get(0).(string), res.Error(1)
}

func TestQueryValidatorRule_ValidateAssetWithHookScope(t *testing.T) {
	t.Parallel()

	startDate := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	endDate := time.Date(2024, time.January, 31, 0, 0, 0, 0, time.UTC)
	executionDate := endDate
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, executionDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

	asset := &pipeline.Asset{
		Name: "dashboard.repro1",
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Content: "asset query",
		},
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{{
				Query: "DECLARE window_start DATE DEFAULT date_sub(date '{{ end_date }}', INTERVAL 30 DAY)",
			}},
		},
	}
	p := &pipeline.Pipeline{
		Name:   "test-pipeline",
		Assets: []*pipeline.Asset{asset},
		DefaultConnections: map[string]string{
			"google_cloud_platform": "gcp-conn",
		},
	}

	extractor := new(mockExtractor)
	extractor.On("CloneForAsset", mock.Anything, p, asset).Return(extractor, nil)
	extractor.On("ExtractQueriesFromString", "asset query").Return(
		[]*query.Query{{Query: "select window_start, date '2024-01-31' as window_end"}},
		nil,
	)

	materializer := new(mockMaterializer)
	materializer.On(
		"Render",
		asset,
		"select window_start, date '2024-01-31' as window_end",
	).Return(
		"CREATE OR REPLACE TABLE dashboard.repro1 AS\nselect window_start, date '2024-01-31' as window_end",
		nil,
	)

	expectedQuery := &query.Query{Query: "DECLARE window_start DATE DEFAULT date_sub(date '2024-01-31', INTERVAL 30 DAY);\n" +
		"CREATE OR REPLACE TABLE dashboard.repro1 AS\nselect window_start, date '2024-01-31' as window_end;"}
	validator := new(mockValidator)
	validator.On("IsValid", mock.Anything, expectedQuery).Return(true, nil)

	connections := new(mockConnectionManager)
	connections.On("GetConnection", "gcp-conn").Return(validator)

	rule := &QueryValidatorRule{
		TaskType:     pipeline.AssetTypeBigqueryQuery,
		Connections:  connections,
		Extractor:    extractor,
		Materializer: materializer,
		HookRenderer: jinja.NewRendererWithStartEndDates(&startDate, &endDate, &executionDate, "test-pipeline", "test-run-id", nil),
		Logger:       zap.NewNop().Sugar(),
	}

	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	assert.Empty(t, issues)
	validator.AssertExpectations(t)
	extractor.AssertExpectations(t)
	materializer.AssertExpectations(t)
	connections.AssertExpectations(t)
}

func TestQueryValidatorRule_RendersIncrementalPredicate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		validate func(ctx context.Context, rule *QueryValidatorRule, p *pipeline.Pipeline, asset *pipeline.Asset) ([]*Issue, error)
	}{
		{
			name: "asset level",
			validate: func(ctx context.Context, rule *QueryValidatorRule, p *pipeline.Pipeline, asset *pipeline.Asset) ([]*Issue, error) {
				return rule.ValidateAsset(ctx, p, asset)
			},
		},
		{
			name: "pipeline level",
			validate: func(ctx context.Context, rule *QueryValidatorRule, p *pipeline.Pipeline, _ *pipeline.Asset) ([]*Issue, error) {
				return rule.Validate(ctx, p)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			startDate := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
			endDate := time.Date(2024, time.January, 31, 0, 0, 0, 0, time.UTC)
			ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
			ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
			ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, endDate)
			ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

			asset := &pipeline.Asset{
				Name: "dataset.table",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Content: "asset query",
				},
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: "target.region = '{{ var.region }}' AND target.dt >= '{{ start_date }}'",
				},
			}
			p := &pipeline.Pipeline{
				Name:   "test-pipeline",
				Assets: []*pipeline.Asset{asset},
				Variables: pipeline.Variables{
					"region": map[string]any{"type": "string", "default": "eu"},
				},
				DefaultConnections: map[string]string{
					"google_cloud_platform": "gcp-conn",
				},
			}

			extractor := new(mockExtractor)
			extractor.On("CloneForAsset", mock.Anything, p, asset).Return(extractor, nil)
			extractor.On("ExtractQueriesFromString", "asset query").Return([]*query.Query{{Query: "select 1"}}, nil)

			materializer := new(mockMaterializer)
			materializer.On("Render", mock.MatchedBy(func(a *pipeline.Asset) bool {
				return a.Materialization.IncrementalPredicate == "target.region = 'eu' AND target.dt >= '2024-01-01'"
			}), "select 1").Return("MERGE dataset.table", nil)

			validator := new(mockValidator)
			validator.On("IsValid", mock.Anything, mock.Anything).Return(true, nil)

			connections := new(mockConnectionManager)
			connections.On("GetConnection", "gcp-conn").Return(validator)

			rule := &QueryValidatorRule{
				TaskType:     pipeline.AssetTypeBigqueryQuery,
				Connections:  connections,
				Extractor:    extractor,
				Materializer: materializer,
				HookRenderer: jinja.NewRendererWithStartEndDates(&startDate, &endDate, &endDate, "test-pipeline", "test-run-id", nil),
				WorkerCount:  1,
				Logger:       zap.NewNop().Sugar(),
			}

			issues, err := tt.validate(ctx, rule, p, asset)
			require.NoError(t, err)
			assert.Empty(t, issues)
			materializer.AssertExpectations(t)
			assert.Equal(t, "target.region = '{{ var.region }}' AND target.dt >= '{{ start_date }}'", asset.Materialization.IncrementalPredicate, "the shared asset must not be changed")
		})
	}
}

func TestQueryValidatorRule_ValidateAssetWithPipelineMacro(t *testing.T) {
	t.Parallel()

	startDate := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	endDate := time.Date(2024, time.January, 31, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

	asset := &pipeline.Asset{
		Name: "dataset.table",
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Content: "{{ test_macro(1) }}",
		},
	}
	p := &pipeline.Pipeline{
		Name:   "test-pipeline",
		Assets: []*pipeline.Asset{asset},
		Macros: []pipeline.Macro{
			`{% macro test_macro(value) %}SELECT {{ value }}{% endmacro %}`,
		},
		DefaultConnections: map[string]string{
			"google_cloud_platform": "gcp-conn",
		},
	}

	validator := new(mockValidator)
	validator.On("IsValid", mock.Anything, mock.MatchedBy(func(q *query.Query) bool {
		return strings.TrimSpace(q.Query) == "SELECT 1"
	})).Return(true, nil)

	connections := new(mockConnectionManager)
	connections.On("GetConnection", "gcp-conn").Return(validator)

	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeBigqueryQuery,
		Connections: connections,
		Extractor: &query.WholeFileExtractor{
			Renderer: jinja.NewRendererWithYesterday("test-pipeline", "test-run-id"),
		},
		Logger: zap.NewNop().Sugar(),
	}

	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	assert.Empty(t, issues)
	validator.AssertExpectations(t)
	connections.AssertExpectations(t)
}

func TestQueryValidatorRule_Validate(t *testing.T) {
	t.Parallel()

	noIssues := make([]*Issue, 0)
	taskType := pipeline.AssetType("bq.sql")

	type fields struct {
		validator         *mockValidator
		extractor         *mockExtractor
		connectionManager *mockConnectionManager
		materializer      *mockMaterializer
	}

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		setup   func(f *fields)
		want    []*Issue
		wantErr bool
	}{
		{
			name: "no tasks to execute",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{},
			},
			want:    noIssues,
			wantErr: false,
		},
		{
			name: "no tasks from task type to execute",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Type: "someOtherTaskType",
					},
					{
						Type: "yet another task type",
					},
				},
			},
			want:    noIssues,
			wantErr: false,
		},
		{
			name: "a task to extract, but query extractor fails",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Type: "someOtherTaskType",
					},
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file-with-no-queries.sql",
							Content: "some content",
						},
					},
				},
			},
			setup: func(f *fields) {
				// Mock CloneForAsset to return the extractor itself
				f.extractor.On("CloneForAsset", mock.Anything, mock.Anything, mock.Anything).Return(f.extractor, nil)
				f.extractor.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{}, errors.New("something failed"))
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file-with-no-queries.sql",
							Content: "some content",
						},
					},
					Description: "Cannot read executable file 'path/to/file-with-no-queries.sql'",
					Context:     []string{"something failed"},
				},
			},
		},
		{
			name: "a task to extract, but no queries in it",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Type: "someOtherTaskType",
					},
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file-with-no-queries.sql",
							Content: "some content",
						},
					},
				},
			},
			setup: func(f *fields) {
				f.extractor.On("CloneForAsset", mock.Anything, mock.Anything, mock.Anything).Return(f.extractor, nil)
				f.extractor.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{}, nil)
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file-with-no-queries.sql",
							Content: "some content",
						},
					},
					Description: "No queries found in executable file 'path/to/file-with-no-queries.sql'",
				},
			},
		},
		{
			name: "two tasks to extract, 3 queries in each, one invalid",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Type: "someOtherTaskType",
					},
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file1.sql",
							Content: "content1",
						},
					},
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file2.sql",
							Content: "content2",
						},
					},
				},
				DefaultConnections: map[string]string{
					"google_cloud_platform": "gcp-conn",
				},
			},
			setup: func(f *fields) {
				// Mock CloneForAsset for both assets
				f.extractor.On("CloneForAsset", mock.Anything, mock.Anything, mock.Anything).Return(f.extractor, nil)

				f.extractor.On("ExtractQueriesFromString", "content1").
					Return(
						[]*query.Query{
							{Query: "query11"},
							{Query: "query12"},
							{Query: "query13"},
						},
						nil,
					)
				f.extractor.On("ExtractQueriesFromString", "content2").
					Return(
						[]*query.Query{
							{Query: "query21"},
							{Query: "query22"},
							{Query: "query23"},
						},
						nil,
					)
			},
			want: []*Issue{},
		},
		{
			name: "two tasks to extract, all materialized",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file1.sql",
							Content: "content1",
						},
						Materialization: pipeline.Materialization{
							Type: "table",
						},
					},
					{
						Type: taskType,
						ExecutableFile: pipeline.ExecutableFile{
							Path:    "path/to/file2.sql",
							Content: "content2",
						},
						Materialization: pipeline.Materialization{
							Type: "table",
						},
					},
				},
				DefaultConnections: map[string]string{
					"google_cloud_platform": "gcp-conn",
				},
			},
			setup: func(f *fields) {
				// Mock CloneForAsset for both assets
				f.extractor.On("CloneForAsset", mock.Anything, mock.Anything, mock.Anything).Return(f.extractor, nil)

				f.extractor.On("ExtractQueriesFromString", "content1").
					Return(
						[]*query.Query{
							{Query: "query11"},
						},
						nil,
					)
				f.extractor.On("ExtractQueriesFromString", "content2").
					Return(
						[]*query.Query{
							{Query: "query21"},
						},
						nil,
					)

				f.connectionManager.On("GetConnection", "gcp-conn").Return(f.validator, nil)

				f.materializer.On("Render", &pipeline.Asset{
					Type: taskType,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "path/to/file1.sql",
						Content: "content1",
					},
					Materialization: pipeline.Materialization{
						Type: "table",
					},
				}, "query11").Return("materialized-query11", nil)

				f.materializer.On("Render", &pipeline.Asset{
					Type: taskType,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "path/to/file2.sql",
						Content: "content2",
					},
					Materialization: pipeline.Materialization{
						Type: "table",
					},
				}, "query21").Return("materialized-query21", nil)

				f.validator.On("IsValid", mock.Anything, &query.Query{Query: "materialized-query11"}).Return(true, nil)
				f.validator.On("IsValid", mock.Anything, &query.Query{Query: "materialized-query21"}).Return(true, nil)
			},
			want: []*Issue{},
		},
	}
	for _, tt := range tests {
		ctx := t.Context()
		// Add required context values for CloneForAsset to work with interval modifiers
		ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Now().AddDate(0, 0, -1))
		ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Now())
		ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Now())
		ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			validator := new(mockValidator)
			extractor := new(mockExtractor)
			conn := new(mockConnectionManager)
			mat := new(mockMaterializer)

			if tt.setup != nil {
				tt.setup(&fields{
					validator:         validator,
					extractor:         extractor,
					connectionManager: conn,
					materializer:      mat,
				})
			}

			q := &QueryValidatorRule{
				TaskType:     taskType,
				Extractor:    extractor,
				Connections:  conn,
				Logger:       zap.NewNop().Sugar(),
				WorkerCount:  1,
				Materializer: mat,
			}

			got, err := q.Validate(ctx, tt.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.ElementsMatch(t, tt.want, got)
			validator.AssertExpectations(t)
			extractor.AssertExpectations(t)
			conn.AssertExpectations(t)
		})
	}
}

func TestQueryValidatorRule_ByNameWithoutMaterializerDuckDB(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name:            "ds.users",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		ExecutableFile:  pipeline.ExecutableFile{Content: "asset query"},
	}
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"duckdb": "duck"}}
	extractor := new(mockExtractor)
	extractor.On("CloneForAsset", mock.Anything, p, asset).Return(extractor, nil)
	extractor.On("ExtractQueriesFromString", "asset query").Return([]*query.Query{{Query: "SELECT country, city FROM raw.users"}}, nil)
	validator := new(mockValidator)
	validator.On("IsValid", mock.Anything, mock.Anything).Return(true, nil)
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "duck").Return(validator)
	fetch := func(context.Context, string, string) ([]string, error) { return []string{"city", "country"}, nil }
	ctx := byname.WithCache(t.Context(), byname.NewCache(fetch))

	rule := &QueryValidatorRule{
		TaskType:     pipeline.AssetTypeDuckDBQuery,
		Connections:  connections,
		Extractor:    extractor,
		HookRenderer: jinja.NewRendererWithYesterday("test-pipeline", "test-run-id"),
		Logger:       zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Contains(t, issues[0].Description, `"country" is written into "city"`)
}

// Snowflake validates the SELECT alone (no materializer); the by-name check still runs.
func TestQueryValidatorRule_ByNameWithoutMaterializer(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(flag *bool, q string) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeMySQLQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: flag}},
			ExecutableFile:  pipeline.ExecutableFile{Content: q},
		}
	}
	tests := []struct {
		name         string
		asset        *pipeline.Asset
		wantIssue    string
		wantWarning  bool
		wantValidate bool
	}{
		{"flag off, another order: warning, the SELECT is still validated", asset(&off, "SELECT 'b' AS city, '1' AS id"), "different order than the table's", true, true},
		{"flag on, a column the table doesn't have: error", asset(&on, "SELECT '1' AS id, 'x' AS town"), `the table has no column named "town"`, false, false},
		{"flag on, same names: no issue", asset(&on, "SELECT '1' AS id, 'b' AS city"), "", false, true},
	}
	for _, tt := range tests {
		for _, level := range []string{"asset", "pipeline"} {
			t.Run(tt.name+" ("+level+")", func(t *testing.T) {
				t.Parallel()
				ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
					return []string{"id", "city"}, nil
				}))
				p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{tt.asset}, DefaultConnections: map[string]string{"mysql": "my"}}

				validator := new(mockValidator)
				validator.On("IsValid", mock.Anything, mock.Anything).Return(true, nil)
				connections := new(mockConnectionManager)
				connections.On("GetConnection", "my").Return(validator)
				rule := &QueryValidatorRule{
					TaskType:    pipeline.AssetTypeMySQLQuery,
					Connections: connections,
					Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
					WorkerCount: 1,
					Logger:      zap.NewNop().Sugar(),
				}

				var issues []*Issue
				var err error
				if level == "asset" {
					issues, err = rule.ValidateAsset(ctx, p, tt.asset)
				} else {
					issues, err = rule.Validate(ctx, p)
				}
				require.NoError(t, err)
				if tt.wantIssue == "" {
					assert.Empty(t, issues)
				} else {
					require.Len(t, issues, 1)
					assert.Contains(t, issues[0].Description, tt.wantIssue)
					assert.Equal(t, tt.wantWarning, issues[0].warning != nil)
				}
				if tt.wantValidate {
					validator.AssertCalled(t, "IsValid", mock.Anything, mock.Anything)
				} else {
					validator.AssertNotCalled(t, "IsValid", mock.Anything, mock.Anything)
				}
			})
		}
	}
}

// ClickHouse can't check a query without running it: only the by-name check runs, never IsValid.
func TestQueryValidatorRule_ByNameOnly(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeClickHouse,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id"},
	}
	for _, level := range []string{"asset", "pipeline"} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
				return []string{"id", "city"}, nil
			}))
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"clickhouse": "ch"}}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "ch").Return(struct{}{}) // no IsValid
			rule := &QueryValidatorRule{
				TaskType:    pipeline.AssetTypeClickHouse,
				Connections: connections,
				Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
				ByNameOnly:  true,
				WorkerCount: 1,
				Logger:      zap.NewNop().Sugar(),
			}
			var issues []*Issue
			var err error
			if level == "asset" {
				issues, err = rule.ValidateAsset(ctx, p, asset)
			} else {
				issues, err = rule.Validate(ctx, p)
			}
			require.NoError(t, err)
			require.Len(t, issues, 1, "only the by-name warning, no 'not a valid instance'")
			assert.Contains(t, issues[0].Description, "different order than the table's")
		})
	}
}

func TestQueryValidatorRule_ByNameOnlyChecksEvolvingMerge(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeSnowflakeQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT id, count(*) FROM t GROUP BY id"},
	}
	ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"ID", "N"}, nil
	}))
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"snowflake": "sf"}}
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "sf").Return(struct{}{})
	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeSnowflakeQuery,
		Connections: connections,
		Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		ByNameOnly:  true,
		WorkerCount: 1,
		Logger:      zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1, "the run checks a merge with schema evolution on, so validate does too")
	assert.Contains(t, issues[0].Description, "a column has no name")
}

func TestQueryValidatorRule_ByNameOnlyAthena(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id"},
	}
	ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"id", "city"}, nil
	}))
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"athena": "ath"}}
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "ath").Return(struct{}{})
	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeAthenaQuery,
		Connections: connections,
		Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		ByNameOnly:  true,
		WorkerCount: 1,
		Logger:      zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1, "only the by-name warning")
	assert.Contains(t, issues[0].Description, `"city" is written into "id"`)
}

func TestQueryValidatorRule_ByNameOnlyOracle(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeOracleQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id FROM dual"},
	}
	ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"ID", "CITY"}, nil // Oracle stores unquoted names in upper case
	}))
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"oracle": "ora"}}
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "ora").Return(struct{}{})
	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeOracleQuery,
		Connections: connections,
		Extractor:   &query.OracleScriptExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		ByNameOnly:  true,
		WorkerCount: 1,
		Logger:      zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1, "only the by-name warning")
	assert.Contains(t, issues[0].Description, `"CITY" is written into "ID"`)
}

func TestQueryValidatorRule_ByNameOnlyDatabricks(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeDatabricksQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id"},
	}
	ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"id", "city"}, nil
	}))
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"databricks": "dbx"}}
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "dbx").Return(struct{}{})
	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeDatabricksQuery,
		Connections: connections,
		Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		ByNameOnly:  true,
		WorkerCount: 1,
		Logger:      zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1, "only the by-name warning")
	assert.Contains(t, issues[0].Description, `"city" is written into "id"`)
}

func TestQueryValidatorRule_ByNameOnlyTrinoDremio(t *testing.T) {
	t.Parallel()
	off := false
	for _, typ := range []pipeline.AssetType{pipeline.AssetTypeTrinoQuery, pipeline.AssetTypeDremioQuery} {
		t.Run(string(typ), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name:            "ds.t",
				Type:            typ,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
				ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id"},
			}
			ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
				return []string{"id", "city"}, nil
			}))
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"trino": "conn", "dremio": "conn"}}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "conn").Return(struct{}{}) // no IsValid
			rule := &QueryValidatorRule{
				TaskType:    typ,
				Connections: connections,
				Extractor:   &query.FileQuerySplitterExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
				ByNameOnly:  true,
				WorkerCount: 1,
				Logger:      zap.NewNop().Sugar(),
			}
			issues, err := rule.ValidateAsset(ctx, p, asset)
			require.NoError(t, err)
			require.Len(t, issues, 1, "only the by-name warning, no 'not a valid instance'")
			assert.Contains(t, issues[0].Description, "different order than the table's")
		})
	}
}

// A ddl asset built from its columns has no query (the splitter returns none): a by-name-only rule has nothing
// to check.
func TestQueryValidatorRule_ByNameOnlySkipsAssetWithoutQuery(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeClickHouse,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL},
		Columns:         []pipeline.Column{{Name: "id", Type: "Int32"}},
	}
	for _, oneAsset := range []bool{true, false} {
		t.Run(strconv.FormatBool(oneAsset), func(t *testing.T) {
			t.Parallel()
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"clickhouse": "ch"}}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "ch").Return(struct{}{})
			rule := &QueryValidatorRule{
				TaskType:    pipeline.AssetTypeClickHouse,
				Connections: connections,
				Extractor:   &query.FileQuerySplitterExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
				ByNameOnly:  true,
				WorkerCount: 1,
				Logger:      zap.NewNop().Sugar(),
			}
			var issues []*Issue
			var err error
			if oneAsset {
				issues, err = rule.ValidateAsset(t.Context(), p, asset)
			} else {
				issues, err = rule.Validate(t.Context(), p)
			}
			require.NoError(t, err)
			assert.Empty(t, issues)
		})
	}
}

func TestQueryValidatorRule_ByNameOnlyVertica(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeVerticaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 'b' AS city, 1 AS id"},
	}
	ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"ID", "City"}, nil // Vertica keeps the case a table was created with
	}))
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"vertica": "v"}}
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "v").Return(struct{}{})
	rule := &QueryValidatorRule{
		TaskType:    pipeline.AssetTypeVerticaQuery,
		Connections: connections,
		Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		ByNameOnly:  true,
		WorkerCount: 1,
		Logger:      zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1, "only the by-name warning")
	assert.Contains(t, issues[0].Description, `"city" is written into "ID"`)
}

// Spark keeps a leading SET or USE for the session: the by-name check still reads the main query.
func TestQueryValidatorRule_ByNameOnlyReadsMainQueryAfterSessionStatements(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name:            "lake.ds.t",
		Type:            pipeline.AssetTypeSparkQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
		ExecutableFile:  pipeline.ExecutableFile{Content: "SET spark.sql.ansi.enabled = true;\nSELECT 'b' AS city, 1 AS id"},
	}
	for _, oneAsset := range []bool{true, false} {
		t.Run(strconv.FormatBool(oneAsset), func(t *testing.T) {
			t.Parallel()
			ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
				return []string{"id", "city"}, nil
			}))
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"spark": "sp"}}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "sp").Return(struct{}{})
			rule := &QueryValidatorRule{
				TaskType:    pipeline.AssetTypeSparkQuery,
				Connections: connections,
				Extractor:   &query.FileQuerySplitterExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run"), PreserveSessionStatements: true, BackslashEscapes: true},
				ByNameOnly:  true,
				WorkerCount: 1,
				Logger:      zap.NewNop().Sugar(),
			}
			var issues []*Issue
			var err error
			if oneAsset {
				issues, err = rule.ValidateAsset(ctx, p, asset)
			} else {
				issues, err = rule.Validate(ctx, p)
			}
			require.NoError(t, err)
			require.Len(t, issues, 1, "the order warning, not a skipped asset")
			assert.Contains(t, issues[0].Description, `"city" is written into "id"`)
		})
	}
}

// T-SQL clients have no dry run: the rule only runs the by-name check. SQL Server compares names ignoring
// case, Fabric's warehouse is case-sensitive.
func TestQueryValidatorRule_ByNameOnlyTSQL(t *testing.T) {
	t.Parallel()
	off := false
	tests := []struct {
		name      string
		assetType pipeline.AssetType
		conn      string
		query     string
		table     []string
		want      string
	}{
		{"sql server, other order", pipeline.AssetTypeMsSQLQuery, "mssql", "SELECT 'b' AS city, 1 AS id", []string{"id", "city"}, `"city" is written into "id"`},
		{"sql server, same names in another case", pipeline.AssetTypeMsSQLQuery, "mssql", "SELECT 1 AS ID, 'b' AS City", []string{"id", "city"}, ""},
		{"synapse, other order", pipeline.AssetTypeSynapseQuery, "synapse", "SELECT 'b' AS city, 1 AS id", []string{"id", "city"}, `"city" is written into "id"`},
		{"fabric, another case is another column", pipeline.AssetTypeFabricQuery, "fabric", "SELECT 1 AS id, 'b' AS City", []string{"id", "city"}, `the table has no column named "City"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name:            "dbo.t",
				Type:            tt.assetType,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}},
				ExecutableFile:  pipeline.ExecutableFile{Content: tt.query},
			}
			ctx := byname.WithCache(t.Context(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
				return tt.table, nil
			}))
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{tt.conn: "c"}}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "c").Return(struct{}{})
			rule := &QueryValidatorRule{
				TaskType:    tt.assetType,
				Connections: connections,
				Extractor:   &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
				ByNameOnly:  true,
				WorkerCount: 1,
				Logger:      zap.NewNop().Sugar(),
			}
			issues, err := rule.ValidateAsset(ctx, p, asset)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Empty(t, issues)
				return
			}
			require.Len(t, issues, 1, "only the by-name warning")
			assert.Contains(t, issues[0].Description, tt.want)
		})
	}
}

func TestQueryValidatorRule_ReportsNewColumns(t *testing.T) {
	t.Parallel()
	on := true
	newAsset := func(content string) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
			ExecutableFile:  pipeline.ExecutableFile{Content: content},
		}
	}
	tests := []struct {
		name        string
		query       string
		exclude     bool
		renderErr   error
		wantIssues  []string
		wantWarning []bool
		wantDryRun  bool
	}{
		{
			name:        "new columns: reported with their types, rendered, and the dry run checks the query alone",
			query:       "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src",
			wantIssues:  []string{`The run will add the query's new columns to the table (schema evolution): "signup_date" DATE.`},
			wantWarning: []bool{true},
			wantDryRun:  true,
		},
		{
			name:       "warnings excluded: no report, the dry run still checks the query alone",
			query:      "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src",
			exclude:    true,
			wantDryRun: true,
		},
		{
			name:        "a materialization error is still reported, as the run would fail on it",
			query:       "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src",
			renderErr:   errors.New("incremental_key must be a date or timestamp"),
			wantIssues:  []string{`"signup_date" DATE`, "Failed to materialize query: incremental_key must be a date or timestamp"},
			wantWarning: []bool{true, false},
			wantDryRun:  true,
		},
		{
			name:        "a new column without a type: the run would fail, so it's an error",
			query:       "SELECT id, extra FROM raw.src",
			wantIssues:  []string{"Define its type in the query: CAST(extra AS <type>) AS extra."},
			wantWarning: []bool{false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := newAsset(tt.query)
			c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
				return []sqlparser.Column{{Name: "id", Type: "INT64"}}, nil
			})
			c.Validating = true
			c.Adder = func(string) byname.ColumnAdder { return testAdder{} }
			ctx := byname.WithCache(t.Context(), c)
			p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"google_cloud_platform": "gcp"}}
			validator := new(mockValidator)
			if tt.wantDryRun {
				validator.On("IsValid", mock.Anything, mock.MatchedBy(func(q *query.Query) bool { return q.Query == tt.query })).Return(true, nil)
			}
			connections := new(mockConnectionManager)
			connections.On("GetConnection", "gcp").Return(validator)
			mat := new(mockMaterializer)
			byNameColumns := mock.MatchedBy(func(a *pipeline.Asset) bool { return len(a.InsertColumns()) == 2 })
			mat.On("Render", byNameColumns, tt.query).Return("INSERT INTO ds.t (`id`, `signup_date`) "+tt.query, tt.renderErr).Maybe()
			rule := &QueryValidatorRule{
				TaskType:        pipeline.AssetTypeBigqueryQuery,
				Connections:     connections,
				Extractor:       &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
				Materializer:    mat,
				ExcludeWarnings: tt.exclude,
				WorkerCount:     1,
				Logger:          zap.NewNop().Sugar(),
			}
			issues, err := rule.ValidateAsset(ctx, p, asset)
			require.NoError(t, err)
			require.Len(t, issues, len(tt.wantIssues))
			for i, want := range tt.wantIssues {
				assert.Contains(t, issues[i].Description, want)
				assert.Equal(t, tt.wantWarning[i], issues[i].warning != nil)
			}
			validator.AssertExpectations(t)
			if tt.wantDryRun {
				mat.AssertNumberOfCalls(t, "Render", 1)
			}
		})
	}
}

func TestQueryValidatorRule_NewColumnsDontLeakBetweenAssets(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(enabled *bool, content string) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: enabled}},
			ExecutableFile:  pipeline.ExecutableFile{Content: content},
		}
	}
	c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		return []sqlparser.Column{{Name: "id", Type: "INT64"}}, nil
	})
	c.Validating = true
	c.Adder = func(string) byname.ColumnAdder { return testAdder{} }
	ctx := byname.WithCache(t.Context(), c) // one cache for every pipeline, as in bruin validate
	validate := func(a *pipeline.Asset) []*Issue {
		t.Helper()
		p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{a}, DefaultConnections: map[string]string{"google_cloud_platform": "gcp"}}
		validator := new(mockValidator)
		validator.On("IsValid", mock.Anything, mock.Anything).Return(true, nil)
		connections := new(mockConnectionManager)
		connections.On("GetConnection", "gcp").Return(validator)
		mat := new(mockMaterializer)
		mat.On("Render", mock.Anything, mock.Anything).Return("INSERT INTO ds.t SELECT 1", nil)
		rule := &QueryValidatorRule{
			TaskType:     pipeline.AssetTypeBigqueryQuery,
			Connections:  connections,
			Extractor:    &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
			Materializer: mat,
			WorkerCount:  1,
			Logger:       zap.NewNop().Sugar(),
		}
		issues, err := rule.ValidateAsset(ctx, p, a)
		require.NoError(t, err)
		return issues
	}

	first := validate(asset(&on, "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src"))
	require.Len(t, first, 1)
	assert.Contains(t, first[0].Description, `"signup_date" DATE`)

	later := validate(asset(&off, "SELECT id FROM raw.src"))
	assert.Empty(t, later, "a later asset on the same table never gets the earlier asset's new columns")
}

// testAdder stands in for a platform client that adds columns, one ALTER each.
type testAdder struct{}

func (testAdder) AddColumnsSQL(a *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	table := a.Name
	stmts := make([]string, len(cols))
	for i, col := range cols {
		stmts[i] = "ALTER TABLE " + table + " ADD COLUMN " + col.Name + " " + col.Type
	}
	return stmts, nil
}

func TestQueryValidatorRule_ReportsTypeChanges(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, q, insert, added string }{
		{"widened only", "SELECT id, CAST(amount AS NUMERIC) AS amount FROM raw.src", "INSERT INTO ds.t (`id`, `amount`) ", ""},
		{"added and widened", "SELECT id, CAST(amount AS NUMERIC) AS amount, 'x' AS note FROM raw.src", "INSERT INTO ds.t (`id`, `amount`, `note`) ", `"note"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testReportsTypeChanges(t, tt.q, tt.insert, tt.added)
		})
	}
}

func testReportsTypeChanges(t *testing.T, q, insert, added string) {
	t.Helper()
	on := true
	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: pipeline.TypeChangesSafe}},
		ExecutableFile:  pipeline.ExecutableFile{Content: q},
	}
	c := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}}, nil
	})
	c.Validating = true
	c.Adder = func(string) byname.ColumnAdder { return testWidener{} }
	ctx := byname.WithCache(t.Context(), c)
	p := &pipeline.Pipeline{Name: "p", Assets: []*pipeline.Asset{asset}, DefaultConnections: map[string]string{"google_cloud_platform": "gcp"}}
	validator := new(mockValidator)
	// the table is INT64 until the run widens it, so the dry run checks the query alone
	validator.On("IsValid", mock.Anything, mock.MatchedBy(func(qq *query.Query) bool { return qq.Query == q })).Return(true, nil)
	connections := new(mockConnectionManager)
	connections.On("GetConnection", "gcp").Return(validator)
	mat := new(mockMaterializer)
	mat.On("Render", mock.Anything, q).Return(insert+q, nil)
	rule := &QueryValidatorRule{
		TaskType:     pipeline.AssetTypeBigqueryQuery,
		Connections:  connections,
		Extractor:    &query.WholeFileExtractor{Renderer: jinja.NewRendererWithYesterday("p", "run")},
		Materializer: mat,
		WorkerCount:  1,
		Logger:       zap.NewNop().Sugar(),
	}
	issues, err := rule.ValidateAsset(ctx, p, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Contains(t, issues[0].Description, `The run will change the table's column types (schema evolution): "amount" INT64 to NUMERIC.`)
	if added != "" {
		assert.Contains(t, issues[0].Description, added, "both run warnings are reported")
	}
	assert.NotNil(t, issues[0].warning)
	validator.AssertExpectations(t)
}

// testWidener stands in for a platform client that adds columns and widens their types.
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
		stmts[i] = "ALTER TABLE " + a.Name + " ALTER COLUMN " + ch.Column + " SET DATA TYPE " + ch.To
	}
	return stmts, nil
}
