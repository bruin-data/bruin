package oracle

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type mockQuerierWithResult struct {
	mock.Mock
}

func (m *mockQuerierWithResult) RunQueryWithoutResult(ctx context.Context, query *query.Query) error {
	res := m.Called(ctx, query)
	return res.Error(0)
}

func (m *mockQuerierWithResult) Select(ctx context.Context, query *query.Query) ([][]interface{}, error) {
	res := m.Called(ctx, query)
	val, _ := res.Get(0).([][]interface{})
	return val, res.Error(1)
}

func (m *mockQuerierWithResult) Ping(ctx context.Context) error {
	res := m.Called(ctx)
	return res.Error(0)
}

type mockConnectionFetcher struct {
	mock.Mock
}

func (m *mockConnectionFetcher) GetConnection(name string) interface{} {
	res := m.Called(name)
	return res.Get(0)
}

type mockExtractor struct {
	mock.Mock
}

func (m *mockExtractor) ExtractQueriesFromString(content string) ([]*query.Query, error) {
	res := m.Called(content)
	return res.Get(0).([]*query.Query), res.Error(1)
}

func (m *mockExtractor) CloneForAsset(ctx context.Context, pipeline *pipeline.Pipeline, asset *pipeline.Asset) (query.QueryExtractor, error) {
	return m, nil
}

func (m *mockExtractor) ReextractQueriesFromSlice(content []string) ([]string, error) {
	res := m.Called(content)
	return res.Get(0).([]string), res.Error(1)
}

type mockMaterializer struct {
	mock.Mock
}

func (m *mockMaterializer) Render(t *pipeline.Asset, query string) (string, error) {
	res := m.Called(t, query)
	return res.Get(0).(string), res.Error(1)
}

func (m *mockMaterializer) LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error {
	return nil
}

func (m *mockMaterializer) IsFullRefresh() bool {
	return false
}

func TestBasicOperator_RunTask(t *testing.T) {
	t.Parallel()

	type args struct {
		t *pipeline.Asset
	}

	type fields struct {
		q *mockQuerierWithResult
		e *mockExtractor
		m *mockMaterializer
	}

	tests := []struct {
		name    string
		setup   func(f *fields)
		args    args
		wantErr bool
	}{
		{
			name: "failed to extract queries",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{}, errors.New("failed to extract queries"))
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "no queries found in file",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{}, nil)
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "multiple queries found but materialization is enabled, should fail",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{
						{Query: "query 1"},
						{Query: "query 2"},
					}, nil)
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
					Materialization: pipeline.Materialization{
						Type: pipeline.MaterializationTypeTable,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "query returned an error",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("select * from users", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "select * from users"}).
					Return(errors.New("failed to run query"))
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeOracleQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "query successfully executed",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("select * from users", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "select * from users"}).
					Return(nil)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeOracleQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "multiple queries successfully executed",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{
						{Query: "create table users (id number)"},
						{Query: "insert into users values (1)"},
					}, nil)

				f.m.On("Render", mock.Anything, "create table users (id number)").
					Return("create table users (id number)", nil)
				f.m.On("Render", mock.Anything, "insert into users values (1)").
					Return("insert into users values (1)", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "create table users (id number)"}).
					Return(nil)
				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "insert into users values (1)"}).
					Return(nil)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeOracleQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "query successfully executed with materialization",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some query").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("CREATE TABLE x AS select * from users", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "CREATE TABLE x AS select * from users"}).
					Return(nil)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeOracleQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some query",
					},
				},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := new(mockQuerierWithResult)
			extractor := new(mockExtractor)
			mat := new(mockMaterializer)
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", mock.Anything).Return(client)

			if tt.setup != nil {
				tt.setup(&fields{
					q: client,
					e: extractor,
					m: mat,
				})
			}

			o := BasicOperator{
				connection:   conn,
				extractor:    extractor,
				materializer: mat,
			}

			err := o.RunTask(t.Context(), &pipeline.Pipeline{}, tt.args.t)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// recordingClient is a database with a prefixed copy of raw.orders. It keeps the last statement it ran.
type recordingClient struct {
	ran string
}

func (c *recordingClient) RunQueryWithoutResult(_ context.Context, q *query.Query) error {
	c.ran = q.Query
	return nil
}

func (c *recordingClient) Select(context.Context, *query.Query) ([][]interface{}, error) {
	return nil, nil
}

func (c *recordingClient) GetDatabaseSummary(context.Context) (*ansisql.DBDatabase, error) {
	return &ansisql.DBDatabase{Name: "DB", Schemas: []*ansisql.DBSchema{{Name: "DEV_RAW", Tables: []*ansisql.DBTable{{Name: "JANE_ORDERS"}}}}}, nil
}

// Most strategies wrap the query in a PL/SQL block, which the SQL parser cannot read.
func TestBasicOperator_RunTask_PrefixedEnvironment(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(t.Context(), config.EnvironmentContextKey, &config.Environment{SchemaPrefix: "dev_", TablePrefix: "jane_"})
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = parser.Close() })
	require.NoError(t, parser.Start())

	run := func(t *testing.T, mat pipeline.Materialization, content string) string {
		t.Helper()

		client := new(recordingClient)
		conn := new(mockConnectionFetcher)
		conn.On("GetConnection", "conn").Return(client)
		extractor := &query.WholeFileExtractor{Fs: afero.NewMemMapFs(), Renderer: jinja.NewRendererWithYesterday("p", "run")}

		o := NewBasicOperator(conn, extractor, NewMaterializer(false), parser)
		require.NoError(t, o.RunTask(ctx, &pipeline.Pipeline{}, &pipeline.Asset{
			Name:            "dev_mart.jane_report",
			Type:            pipeline.AssetTypeOracleQuery,
			Connection:      "conn",
			Materialization: mat,
			ExecutableFile:  pipeline.ExecutableFile{Content: content},
			Columns: []pipeline.Column{
				{Name: "id", Type: "NUMBER", PrimaryKey: true},
				{Name: "dt", Type: "DATE"},
			},
		}))
		return client.ran
	}

	for _, mat := range []pipeline.Materialization{
		{},
		{Type: pipeline.MaterializationTypeView},
		{Type: pipeline.MaterializationTypeTable},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDeleteInsert, IncrementalKey: "dt"},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTruncateInsert},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTimeInterval, IncrementalKey: "dt", TimeGranularity: pipeline.MaterializationTimeGranularityDate},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategySCD2ByTime, IncrementalKey: "dt"},
	} {
		t.Run(string(mat.Type)+"/"+string(mat.Strategy), func(t *testing.T) {
			t.Parallel()

			ran := run(t, mat, `SELECT o.id, o.dt FROM "RAW"."ORDERS" o`)
			assert.Contains(t, ran, `"DEV_RAW"."JANE_ORDERS" o`)
			assert.NotContains(t, ran, `"RAW"."ORDERS"`)
			if mat.Type != pipeline.MaterializationTypeNone {
				assert.Contains(t, ran, "dev_mart.jane_report")
			}
		})
	}

	t.Run("table/ddl", func(t *testing.T) {
		t.Parallel()

		mat := pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDDL}
		assert.Contains(t, run(t, mat, ""), "CREATE TABLE dev_mart.jane_report (")
	})
}
