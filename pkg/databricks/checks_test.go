package databricks

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type mockQuerierWithResult struct {
	mock.Mock
}

func (m *mockQuerierWithResult) Select(ctx context.Context, q *query.Query) ([][]interface{}, error) {
	args := m.Called(ctx, q)
	get := args.Get(0)
	if get == nil {
		return nil, args.Error(1)
	}

	return get.([][]interface{}), args.Error(1)
}

func (m *mockQuerierWithResult) SelectWithSchema(ctx context.Context, q *query.Query) (*query.QueryResult, error) {
	args := m.Called(ctx, q)
	get := args.Get(0)
	if get == nil {
		return nil, args.Error(1)
	}

	return get.(*query.QueryResult), args.Error(1)
}

func (m *mockQuerierWithResult) RunQueryWithoutResult(ctx context.Context, query *query.Query) error {
	args := m.Called(ctx, query)
	return args.Error(0)
}

func (m *mockQuerierWithResult) Ping(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

func (m *mockQuerierWithResult) CreateSchemaIfNotExist(ctx context.Context, asset *pipeline.Asset, pipelineName string) error {
	args := m.Called(ctx, asset, pipelineName)
	return args.Error(0)
}

type mockConnectionFetcher struct {
	mock.Mock
}

func (m *mockConnectionFetcher) GetConnection(name string) any {
	args := m.Called(name)
	return args.Get(0)
}

func TestAcceptedValuesCheck_Check(t *testing.T) {
	t.Parallel()

	runTestsForCountZeroCheck(
		t,
		func(q *mockQuerierWithResult) ansisql.CheckRunner {
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "test").Return(q, nil)
			return &AcceptedValuesCheck{conn: conn}
		},
		"SELECT COUNT(*) FROM dataset.test_asset WHERE CAST(test_column as STRING) NOT IN ('test','test2')",
		"column 'test_column' has 5 rows that are not in the accepted values",
		&pipeline.ColumnCheck{
			Name: "accepted_values",
			Value: pipeline.ColumnCheckValue{
				StringArray: &[]string{"test", "test2"},
			},
		},
	)

	runTestsForCountZeroCheck(
		t,
		func(q *mockQuerierWithResult) ansisql.CheckRunner {
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "test").Return(q, nil)
			return &AcceptedValuesCheck{conn: conn}
		},
		"SELECT COUNT(*) FROM dataset.test_asset WHERE CAST(test_column as STRING) NOT IN ('1','2')",
		"column 'test_column' has 5 rows that are not in the accepted values",
		&pipeline.ColumnCheck{
			Name: "accepted_values",
			Value: pipeline.ColumnCheckValue{
				IntArray: &[]int{1, 2},
			},
		},
	)
}

func runTestsForCountZeroCheck(t *testing.T, instanceBuilder func(q *mockQuerierWithResult) ansisql.CheckRunner, expectedQueryString string, expectedErrorMessage string, checkInstance *pipeline.ColumnCheck) {
	expectedQuery := &query.Query{Query: expectedQueryString}
	setupFunc := func(val [][]interface{}, err error) func(n *mockQuerierWithResult) {
		return func(q *mockQuerierWithResult) {
			q.On("Select", mock.Anything, expectedQuery).
				Return(val, err).
				Once()
		}
	}

	checkError := func(message string) assert.ErrorAssertionFunc {
		return func(t assert.TestingT, err error, i ...interface{}) bool {
			return assert.EqualError(t, err, message)
		}
	}

	tests := []struct {
		name    string
		setup   func(n *mockQuerierWithResult)
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name:    "failed to run query",
			setup:   setupFunc(nil, assert.AnError),
			wantErr: assert.Error,
		},
		{
			name:    "multiple results are returned",
			setup:   setupFunc([][]interface{}{{1}, {2}}, nil),
			wantErr: assert.Error,
		},
		{
			name:    "null values found",
			setup:   setupFunc([][]interface{}{{5}}, nil),
			wantErr: checkError(expectedErrorMessage),
		},
		{
			name:    "null values found with int64 results",
			setup:   setupFunc([][]interface{}{{int64(5)}}, nil),
			wantErr: checkError(expectedErrorMessage),
		},
		{
			name:    "no null values found, test passed",
			setup:   setupFunc([][]interface{}{{0}}, nil),
			wantErr: assert.NoError,
		},
		{
			name:    "no null values found, result is a string, test passed",
			setup:   setupFunc([][]interface{}{{"0"}}, nil),
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			q := new(mockQuerierWithResult)
			tt.setup(q)

			n := instanceBuilder(q)

			testInstance := &scheduler.ColumnCheckInstance{
				AssetInstance: &scheduler.AssetInstance{
					Asset: &pipeline.Asset{
						Name: "dataset.test_asset",
						Type: pipeline.AssetTypeBigqueryQuery,
					},
					Pipeline: &pipeline.Pipeline{
						Name: "test",
						DefaultConnections: map[string]string{
							"google_cloud_platform": "test",
						},
					},
				},
				Column: &pipeline.Column{
					Name: "test_column",
					Checks: []pipeline.ColumnCheck{
						{
							Name: "not_null",
						},
					},
				},
				Check: checkInstance,
			}

			tt.wantErr(t, n.Check(t.Context(), testInstance))
			defer q.AssertExpectations(t)
		})
	}
}

func TestCustomCheck(t *testing.T) {
	t.Parallel()

	expectedQueryString := "SELECT 1"
	expectedQuery := &query.Query{Query: expectedQueryString}
	setupFunc := func(val [][]interface{}, err error) func(n *mockQuerierWithResult) {
		return func(q *mockQuerierWithResult) {
			q.On("Select", mock.Anything, expectedQuery).
				Return(val, err).
				Once()
		}
	}

	checkError := func(message string) assert.ErrorAssertionFunc {
		return func(t assert.TestingT, err error, i ...interface{}) bool {
			return assert.EqualError(t, err, message)
		}
	}

	tests := []struct {
		name    string
		setup   func(n *mockQuerierWithResult)
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name:    "failed to run query",
			setup:   setupFunc(nil, assert.AnError),
			wantErr: assert.Error,
		},
		{
			name:    "multiple results are returned",
			setup:   setupFunc([][]interface{}{{1}, {2}}, nil),
			wantErr: assert.Error,
		},
		{
			name:    "null values found",
			setup:   setupFunc([][]interface{}{{nil}}, nil),
			wantErr: checkError("failed to parse 'check1' check result: unexpected result from query, result is nil"),
		},
		{
			name:    "wrong result returned",
			setup:   setupFunc([][]interface{}{{int64(10)}}, nil),
			wantErr: checkError("custom check 'check1' has returned 10 instead of the expected 5"),
		},
		{
			name:    "no null values found, test passed",
			setup:   setupFunc([][]interface{}{{5}}, nil),
			wantErr: assert.NoError,
		},
		{
			name:    "no null values found, result is a string, test passed",
			setup:   setupFunc([][]interface{}{{"5"}}, nil),
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			q := new(mockQuerierWithResult)
			tt.setup(q)

			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "test").Return(q, nil)
			n := ansisql.NewCustomCheck(conn, nil)

			testInstance := &scheduler.CustomCheckInstance{
				AssetInstance: &scheduler.AssetInstance{
					Asset: &pipeline.Asset{
						Name: "dataset.test_asset",
						Type: pipeline.AssetTypeDatabricksQuery,
					},
					Pipeline: &pipeline.Pipeline{
						Name: "test",
						DefaultConnections: map[string]string{
							"databricks": "test",
						},
					},
				},
				Check: &pipeline.CustomCheck{
					Name:  "check1",
					Value: "5",
					Query: expectedQueryString,
				},
			}

			tt.wantErr(t, n.Check(t.Context(), testInstance))
			defer q.AssertExpectations(t)
		})
	}
}

func TestPatternCheck_Check(t *testing.T) {
	t.Parallel()

	pattern := "(a|b)"

	runTestsForCountZeroCheck(
		t,
		func(q *mockQuerierWithResult) ansisql.CheckRunner {
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "test").Return(q, nil)
			return &PatternCheck{conn: conn}
		},
		"SELECT count(*) FROM dataset.test_asset WHERE test_column NOT rlike '(a|b)'",
		"column test_column has 5 values that don't satisfy the pattern (a|b)",
		&pipeline.ColumnCheck{
			Name: "pattern",
			Value: pipeline.ColumnCheckValue{
				String: &pattern,
			},
		},
	)
}

func TestColumnCheckAddsAnnotations(t *testing.T) {
	t.Parallel()

	client := new(mockQuerierWithResult)
	conn := new(mockConnectionFetcher)
	conn.On("GetConnection", "test").Return(client)
	expectedQuery := &query.Query{
		Query: `-- @bruin.config: {"asset":"catalog.schema.asset","asset_name":"catalog.schema.asset","column_check_type":"not_null","column_name":"id","pipeline":"test_pipeline","type":"column_check"}
SELECT count(*) FROM catalog.schema.asset WHERE id IS NULL`,
		Annotations: map[string]string{
			"asset":             "catalog.schema.asset",
			"asset_name":        "catalog.schema.asset",
			"column_check_type": "not_null",
			"column_name":       "id",
			"pipeline":          "test_pipeline",
			"type":              "column_check",
		},
		AnnotationJSON: `{"asset":"catalog.schema.asset","asset_name":"catalog.schema.asset","column_check_type":"not_null","column_name":"id","pipeline":"test_pipeline","type":"column_check"}`,
	}
	client.On("Select", mock.Anything, expectedQuery).Return([][]interface{}{{int64(0)}}, nil).Once()

	instance := &scheduler.ColumnCheckInstance{
		AssetInstance: &scheduler.AssetInstance{
			Asset: &pipeline.Asset{
				Name: "catalog.schema.asset",
				Type: pipeline.AssetTypeDatabricksQuery,
			},
			Pipeline: &pipeline.Pipeline{
				Name:               "test_pipeline",
				DefaultConnections: map[string]string{"databricks": "test"},
			},
		},
		Column: &pipeline.Column{Name: "id"},
		Check:  &pipeline.ColumnCheck{Name: "not_null"},
	}
	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, ansisql.DefaultQueryAnnotations)

	err := ansisql.NewNotNullCheck(conn).Check(ctx, instance)

	require.NoError(t, err)
	assert.Equal(t, expectedQuery.Query, instance.ExecutedQuery)
	client.AssertExpectations(t)
}

func TestCustomCheckAddsAnnotations(t *testing.T) {
	t.Parallel()

	client := new(mockQuerierWithResult)
	conn := new(mockConnectionFetcher)
	conn.On("GetConnection", "test").Return(client)
	expectedQuery := &query.Query{
		Query: `-- @bruin.config: {"asset":"catalog.schema.asset","asset_name":"catalog.schema.asset","custom_check_name":"row_count","pipeline":"test_pipeline","type":"custom_check"}
SELECT 1`,
		Annotations: map[string]string{
			"asset":             "catalog.schema.asset",
			"asset_name":        "catalog.schema.asset",
			"custom_check_name": "row_count",
			"pipeline":          "test_pipeline",
			"type":              "custom_check",
		},
		AnnotationJSON: `{"asset":"catalog.schema.asset","asset_name":"catalog.schema.asset","custom_check_name":"row_count","pipeline":"test_pipeline","type":"custom_check"}`,
	}
	client.On("Select", mock.Anything, expectedQuery).Return([][]interface{}{{int64(1)}}, nil).Once()

	instance := &scheduler.CustomCheckInstance{
		AssetInstance: &scheduler.AssetInstance{
			Asset: &pipeline.Asset{
				Name: "catalog.schema.asset",
				Type: pipeline.AssetTypeDatabricksQuery,
			},
			Pipeline: &pipeline.Pipeline{
				Name:               "test_pipeline",
				DefaultConnections: map[string]string{"databricks": "test"},
			},
		},
		Check: &pipeline.CustomCheck{
			Name:  "row_count",
			Value: "1",
			Query: "SELECT 1",
		},
	}
	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, ansisql.DefaultQueryAnnotations)

	err := ansisql.NewCustomCheck(conn, nil).Check(ctx, instance)

	require.NoError(t, err)
	assert.Equal(t, expectedQuery.Query, instance.ExecutedQuery)
	client.AssertExpectations(t)
}
