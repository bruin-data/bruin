package bigquery

import (
	"context"
	"io"
	"strings"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type mockExtractor struct {
	mock.Mock
	renderer *jinja.Renderer
}

func (m *mockExtractor) ExtractQueriesFromString(content string) ([]*query.Query, error) {
	// Check if the renderer is set
	if m.renderer != nil {
		// Use the renderer to render the content
		renderedQuery, err := m.renderer.Render(content)
		if err != nil {
			return nil, err
		}
		// Return the rendered query wrapped in a query.Query struct
		return []*query.Query{
			{Query: renderedQuery},
		}, nil
	}

	// Fallback to the mock behavior if renderer is not set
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

func (m *mockMaterializer) IsFullRefresh() bool {
	res := m.Called()
	return res.Bool(0)
}

func (m *mockMaterializer) LogIfFullRefreshAndDDL(writer interface{}, asset *pipeline.Asset) error {
	return nil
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
		name              string
		setup             func(f *fields)
		setupQueries      func(m *mockQuerierWithResult)
		setupExtractor    func(m *mockExtractor)
		setupMaterializer func(m *mockMaterializer)
		args              args
		wantErr           bool
	}{
		{
			name: "failed to extract queries",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{}, errors.New("failed to extract queries"))
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "no queries found in file",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{}, nil)
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "multiple queries found but materialization is enabled, should fail",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{
						{Query: "query 1"},
						{Query: "query 2"},
					}, nil)
			},
			args: args{
				t: &pipeline.Asset{
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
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
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("select * from users", nil)

				f.m.On("LogIfFullRefreshAndDDL", mock.Anything, mock.Anything).
					Return(nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "select * from users"}).
					Return(errors.New("failed to run query"))
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "query successfully executed",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("select * from users", nil)
				f.m.On("LogIfFullRefreshAndDDL", mock.Anything, mock.Anything).
					Return(nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "select * from users"}).
					Return(nil)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "Iceberg asset without a storage URI fails before rendering",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
					},
					Materialization: pipeline.Materialization{
						Type:        pipeline.MaterializationTypeTable,
						TableFormat: pipeline.MaterializationTableFormatIceberg,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "query successfully executed with materialization",
			setup: func(f *fields) {
				f.e.On("ExtractQueriesFromString", "some content").
					Return([]*query.Query{
						{Query: "select * from users"},
					}, nil)

				f.m.On("Render", mock.Anything, "select * from users").
					Return("CREATE TABLE x AS select * from users", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "CREATE TABLE x AS select * from users"}).
					Return(nil)
				f.m.On("IsFullRefresh").Return(false)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "some content",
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
			mat.On("IsFullRefresh").Return(false)
			client.On("CreateDataSetIfNotExist", mock.AnythingOfType("*pipeline.Asset"), mock.Anything).Return(nil)
			client.On("UsesApplicationDefaultCredentials").Return(false)
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "gcp-default").Return(client)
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
				require.NoError(t, err)
			}
		})
	}
}

func TestMetadataPushOperator_Run(t *testing.T) {
	t.Parallel()

	type fields struct {
		q *mockQuerierWithResult
	}

	asset := &pipeline.Asset{
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Path:    "test-file.sql",
			Content: "some content",
		},
	}

	tests := []struct {
		name    string
		setup   func(f *fields)
		t       *pipeline.Asset
		wantErr bool
	}{
		{
			name: "no metadata to push",
			setup: func(f *fields) {
				f.q.On("UpdateTableMetadataIfNotExist", mock.Anything, asset).
					Return(NoMetadataUpdatedError{})
			},
			t:       asset,
			wantErr: false,
		},
		{
			name: "other errors are propagated",
			setup: func(f *fields) {
				f.q.On("UpdateTableMetadataIfNotExist", mock.Anything, asset).
					Return(errors.New("something failed"))
			},
			t:       asset,
			wantErr: true,
		},
		{
			name: "metadata is pushed successfully",
			setup: func(f *fields) {
				f.q.On("UpdateTableMetadataIfNotExist", mock.Anything, asset).
					Return(nil)
			},
			t:       asset,
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := new(mockQuerierWithResult)
			client.On("UsesApplicationDefaultCredentials").Return(false)
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "gcp-default").Return(client)

			if tt.setup != nil {
				tt.setup(&fields{
					q: client,
				})
			}

			o := MetadataPushOperator{
				connection: conn,
			}

			taskInstance := scheduler.AssetInstance{Asset: tt.t, Pipeline: &pipeline.Pipeline{}}

			ctx := context.WithValue(t.Context(), executor.KeyPrinter, io.Discard)

			err := o.Run(ctx, &taskInstance)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestBasicOperator_RunTask_WithRenderer(t *testing.T) {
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
		name              string
		setup             func(f *fields)
		setupQueries      func(m *mockQuerierWithResult)
		setupExtractor    func(m *mockExtractor)
		setupMaterializer func(m *mockMaterializer)
		args              args
		wantErr           bool
	}{
		{
			name: "query successfully executed with rendering",
			setup: func(f *fields) {
				f.m.On("Render", mock.Anything, "SELECT 1").
					Return("CREATE TABLE x AS SELECT 1", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "CREATE TABLE x AS SELECT 1"}).
					Return(nil)
				f.m.On("IsFullRefresh").Return(false)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "{%- set sinks = [\n  'instant_cash',\n] -%}\n\nSELECT 1",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "query successfully executed with rendering 2",
			setup: func(f *fields) {
				f.m.On("Render", mock.Anything, "SELECT 1").
					Return("CREATE TABLE x AS SELECT 1", nil)

				f.q.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "CREATE TABLE x AS SELECT 1"}).
					Return(nil)
				f.m.On("IsFullRefresh").Return(false)
			},
			args: args{
				t: &pipeline.Asset{
					Type: pipeline.AssetTypeBigqueryQuery,
					ExecutableFile: pipeline.ExecutableFile{
						Path:    "test-file.sql",
						Content: "{%- set sinks = [\n  'instant_cash',\n] -%}\n\nSELECT 1",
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
			extractor.renderer = jinja.NewRenderer(jinja.Context{})
			mat := new(mockMaterializer)
			mat.On("IsFullRefresh").Return(false)
			client.On("CreateDataSetIfNotExist", mock.AnythingOfType("*pipeline.Asset"), mock.Anything).Return(nil)
			client.On("UsesApplicationDefaultCredentials").Return(false)
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "gcp-default").Return(client)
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
				require.NoError(t, err)
			}
		})
	}
}

func TestBasicOperator_QueryAnnotations_Default(t *testing.T) {
	t.Parallel()

	client := new(mockQuerierWithResult)
	extractor := new(mockExtractor)
	mat := new(mockMaterializer)

	mat.On("IsFullRefresh").Return(false)
	client.On("CreateDataSetIfNotExist", mock.AnythingOfType("*pipeline.Asset"), mock.Anything).Return(nil)

	extractor.On("ExtractQueriesFromString", "SELECT * FROM users").
		Return([]*query.Query{{Query: "SELECT * FROM users"}}, nil)

	mat.On("Render", mock.Anything, "SELECT * FROM users").
		Return("SELECT * FROM users", nil)
	mat.On("LogIfFullRefreshAndDDL", mock.Anything, mock.Anything).
		Return(nil)
	var executedQuery *query.Query
	client.On("RunQueryWithoutResult", mock.Anything, mock.AnythingOfType("*query.Query")).
		Run(func(args mock.Arguments) {
			executedQuery = args.Get(1).(*query.Query)
		}).Return(nil)

	client.On("UsesApplicationDefaultCredentials").Return(false)
	conn := new(mockConnectionFetcher)
	conn.On("GetConnection", "gcp-default").Return(client)

	o := BasicOperator{
		connection:   conn,
		extractor:    extractor,
		materializer: mat,
	}

	asset := &pipeline.Asset{
		Name: "test_asset",
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Path:    "test-file.sql",
			Content: "SELECT * FROM users",
		},
	}

	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, ansisql.DefaultQueryAnnotations)

	err := o.RunTask(ctx, &pipeline.Pipeline{Name: "test_pipeline"}, asset)

	require.NoError(t, err)
	assert.NotNil(t, executedQuery)

	expectedComment := `-- @bruin.config: {"asset":"test_asset","pipeline":"test_pipeline","type":"main"}`
	assert.True(t, strings.HasPrefix(executedQuery.Query, expectedComment))
	assert.Contains(t, executedQuery.Query, "SELECT * FROM users")
}

func TestBasicOperator_QueryAnnotations_CustomJSON(t *testing.T) {
	t.Parallel()

	client := new(mockQuerierWithResult)
	extractor := new(mockExtractor)
	mat := new(mockMaterializer)

	mat.On("IsFullRefresh").Return(false)
	client.On("CreateDataSetIfNotExist", mock.AnythingOfType("*pipeline.Asset"), mock.Anything).Return(nil)

	extractor.On("ExtractQueriesFromString", "SELECT * FROM orders").
		Return([]*query.Query{{Query: "SELECT * FROM orders"}}, nil)

	mat.On("Render", mock.Anything, "SELECT * FROM orders").
		Return("SELECT * FROM orders", nil)
	mat.On("LogIfFullRefreshAndDDL", mock.Anything, mock.Anything).
		Return(nil)
	var executedQuery *query.Query
	client.On("RunQueryWithoutResult", mock.Anything, mock.AnythingOfType("*query.Query")).
		Run(func(args mock.Arguments) {
			executedQuery = args.Get(1).(*query.Query)
		}).Return(nil)

	client.On("UsesApplicationDefaultCredentials").Return(false)
	conn := new(mockConnectionFetcher)
	conn.On("GetConnection", "gcp-default").Return(client)

	o := BasicOperator{
		connection:   conn,
		extractor:    extractor,
		materializer: mat,
	}

	asset := &pipeline.Asset{
		Name: "orders_asset",
		Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Path:    "orders.sql",
			Content: "SELECT * FROM orders",
		},
	}
	customAnnotations := `{"environment":"test","owner":"data_team","version":"1.0"}`
	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, customAnnotations)

	err := o.RunTask(ctx, &pipeline.Pipeline{Name: "orders_pipeline"}, asset)

	require.NoError(t, err)
	assert.NotNil(t, executedQuery)

	assert.True(t, strings.HasPrefix(executedQuery.Query, "-- @bruin.config:"))
	assert.Contains(t, executedQuery.Query, `"asset":"orders_asset"`)
	assert.Contains(t, executedQuery.Query, `"pipeline":"orders_pipeline"`)
	assert.Contains(t, executedQuery.Query, `"type":"main"`)
	assert.Contains(t, executedQuery.Query, `"environment":"test"`)
	assert.Contains(t, executedQuery.Query, `"owner":"data_team"`)
	assert.Contains(t, executedQuery.Query, `"version":"1.0"`)
	assert.Contains(t, executedQuery.Query, "SELECT * FROM orders")
}

func TestBasicOperator_RunTask_IcebergExistingTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		materialization   pipeline.Materialization
		fullRefresh       bool
		refreshRestricted bool
		wantEnsure        bool
		wantDrop          bool
	}{
		{
			name: "Iceberg merge checks the existing table",
			materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyMerge,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			wantEnsure: true,
		},
		{
			name: "Iceberg full refresh replaces a mismatched table",
			materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			fullRefresh: true,
			wantDrop:    true,
		},
		{
			name: "ddl full refresh checks for a mismatched table",
			materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyDDL,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			fullRefresh: true,
			wantDrop:    true,
		},
		{
			name: "refresh-restricted Iceberg asset checks the existing table on full refresh",
			materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			fullRefresh:       true,
			refreshRestricted: true,
			wantEnsure:        true,
		},
		{
			name: "regular create+replace leaves the check to full refresh",
			materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := new(mockQuerierWithResult)
			client.On("CreateDataSetIfNotExist", mock.Anything, mock.Anything).Return(nil)
			client.On("DropTableOnMismatch", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			client.On("EnsureIcebergTable", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			client.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "materialized"}).Return(nil)

			extractor := new(mockExtractor)
			extractor.On("ExtractQueriesFromString", "some content").Return([]*query.Query{{Query: "select 1"}}, nil)
			mat := new(mockMaterializer)
			mat.On("Render", mock.Anything, "select 1").Return("materialized", nil)
			mat.On("IsFullRefresh").Return(tt.fullRefresh)
			mat.On("LogIfFullRefreshAndDDL", mock.Anything, mock.Anything).Return(nil)
			conn := new(mockConnectionFetcher)
			conn.On("GetConnection", "gcp-default").Return(client)

			o := BasicOperator{connection: conn, extractor: extractor, materializer: mat}
			require.NoError(t, o.RunTask(t.Context(), &pipeline.Pipeline{}, &pipeline.Asset{
				Name:              "dataset.table",
				Type:              pipeline.AssetTypeBigqueryQuery,
				ExecutableFile:    pipeline.ExecutableFile{Path: "test-file.sql", Content: "some content"},
				Materialization:   tt.materialization,
				BigQuery:          pipeline.BigQueryConfig{StorageURI: "gs://bucket/dataset/table"},
				RefreshRestricted: &tt.refreshRestricted,
			}))

			if tt.wantEnsure {
				client.AssertCalled(t, "EnsureIcebergTable", mock.Anything, mock.Anything, mock.Anything)
			} else {
				client.AssertNotCalled(t, "EnsureIcebergTable", mock.Anything, mock.Anything, mock.Anything)
			}
			if tt.wantDrop {
				client.AssertCalled(t, "DropTableOnMismatch", mock.Anything, mock.Anything, mock.Anything)
			} else {
				client.AssertNotCalled(t, "DropTableOnMismatch", mock.Anything, mock.Anything, mock.Anything)
			}
		})
	}
}

func TestIsTableFormatMismatch(t *testing.T) {
	t.Parallel()

	iceberg := &bigquery.BigLakeConfiguration{TableFormat: bigquery.IcebergBigLakeTableFormat}
	tests := []struct {
		name  string
		meta  *bigquery.TableMetadata
		asset pipeline.Materialization
		want  bool
	}{
		{
			name:  "regular table for an Iceberg asset",
			meta:  &bigquery.TableMetadata{Type: bigquery.RegularTable},
			asset: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, TableFormat: pipeline.MaterializationTableFormatIceberg},
			want:  true,
		},
		{
			name:  "Iceberg table for a regular asset",
			meta:  &bigquery.TableMetadata{Type: bigquery.RegularTable, BigLakeConfiguration: iceberg},
			asset: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			want:  true,
		},
		{
			name:  "Iceberg table for an Iceberg asset",
			meta:  &bigquery.TableMetadata{Type: bigquery.RegularTable, BigLakeConfiguration: iceberg},
			asset: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, TableFormat: pipeline.MaterializationTableFormatIceberg},
		},
		{
			name: "Iceberg table for an asset without a materialization",
			meta: &bigquery.TableMetadata{Type: bigquery.RegularTable, BigLakeConfiguration: iceberg},
		},
		{
			name:  "view for an Iceberg asset is a type mismatch, not a format one",
			meta:  &bigquery.TableMetadata{Type: bigquery.ViewTable},
			asset: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, TableFormat: pipeline.MaterializationTableFormatIceberg},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, isTableFormatMismatch(tt.meta, &pipeline.Asset{Materialization: tt.asset}))
		})
	}
}

func TestWithIcebergSettings(t *testing.T) {
	t.Parallel()

	icebergAsset := func(name, storageURI string) *pipeline.Asset {
		return &pipeline.Asset{
			Name: name,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			BigQuery: pipeline.BigQueryConfig{StorageURI: storageURI},
		}
	}

	tests := []struct {
		name           string
		asset          *pipeline.Asset
		prefix         string
		wantStorageURI string
	}{
		{
			name:           "built from the connection and dataset.table",
			asset:          icebergAsset("sales.orders", ""),
			prefix:         "gs://bucket/",
			wantStorageURI: "gs://bucket/sales/orders",
		},
		{
			name:           "project is left out of the path",
			asset:          icebergAsset("my-project.sales.orders", ""),
			prefix:         "gs://bucket/lake",
			wantStorageURI: "gs://bucket/lake/sales/orders",
		},
		{
			name:           "dev environments get their own folder from the prefixed dataset",
			asset:          icebergAsset("dev_sales.orders", ""),
			prefix:         "gs://bucket",
			wantStorageURI: "gs://bucket/dev_sales/orders",
		},
		{
			name:           "the asset's storage URI wins",
			asset:          icebergAsset("sales.orders", "gs://other/custom"),
			prefix:         "gs://bucket",
			wantStorageURI: "gs://other/custom",
		},
		{
			name:  "nothing on the connection",
			asset: icebergAsset("sales.orders", ""),
		},
		{
			name:   "regular tables are left alone",
			asset:  &pipeline.Asset{Name: "sales.orders"},
			prefix: "gs://bucket",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			original := tt.asset.BigQuery
			got := WithIcebergSettings(tt.asset, tt.prefix)
			assert.Equal(t, tt.wantStorageURI, got.BigQuery.StorageURI)
			assert.Equal(t, original, tt.asset.BigQuery, "the original asset must not change")
		})
	}
}

type limitCheckingClient struct {
	*mockQuerierWithResult
	checked []string
}

func (c *limitCheckingClient) CheckQueryLimits(_ context.Context, q *query.Query) error {
	c.checked = append(c.checked, q.Query)
	return nil
}

func TestBasicOperator_RunTask_AddsNewColumnsAfterTheLimitCheck(t *testing.T) {
	t.Parallel()
	on := true
	const raw = "SELECT id, DATE '2024-01-01' AS signup_date FROM raw.src"
	client := &limitCheckingClient{mockQuerierWithResult: new(mockQuerierWithResult)}
	var ran []string
	var skipsCheck []bool
	client.On("CreateDataSetIfNotExist", mock.AnythingOfType("*pipeline.Asset"), mock.Anything).Return(nil)
	client.On("UsesApplicationDefaultCredentials").Return(false)
	client.On("RunQueryWithoutResult", mock.Anything, mock.AnythingOfType("*query.Query")).
		Run(func(args mock.Arguments) {
			ran = append(ran, args.Get(1).(*query.Query).Query)
			checked, _ := args.Get(0).(context.Context).Value(queryLimitsCheckedContextKey{}).(bool)
			skipsCheck = append(skipsCheck, checked)
		}).Return(nil)
	extractor := new(mockExtractor)
	extractor.On("ExtractQueriesFromString", raw).Return([]*query.Query{{Query: raw}}, nil)
	mat := new(mockMaterializer)
	mat.On("IsFullRefresh").Return(false)
	mat.On("Render", mock.Anything, raw).Return("INSERT INTO ds.t (`id`, `signup_date`) "+raw, nil)
	conn := new(mockConnectionFetcher)
	conn.On("GetConnection", "gcp-default").Return(client)
	o := BasicOperator{connection: conn, extractor: extractor, materializer: mat}

	asset := &pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeBigqueryQuery,
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		ExecutableFile:  pipeline.ExecutableFile{Path: "t.sql", Content: raw},
	}
	cache := byname.NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) {
		return []sqlparser.Column{{Name: "id", Type: "INT64"}}, nil
	})
	cache.Adder = func(string) byname.ColumnAdder { return &Client{} }
	ctx := byname.WithCache(t.Context(), cache)
	require.NoError(t, o.RunTask(ctx, &pipeline.Pipeline{Name: "p"}, asset))

	require.Len(t, client.checked, 1)
	assert.NotContains(t, client.checked[0], "INSERT", "the insert names a column the table gets only later")
	assert.Contains(t, client.checked[0], raw)
	require.Len(t, ran, 2)
	assert.Equal(t, "ALTER TABLE ds.t ADD COLUMN IF NOT EXISTS `signup_date` DATE", ran[0])
	assert.Contains(t, ran[1], "INSERT INTO ds.t")
	assert.Equal(t, []bool{false, false}, skipsCheck, "the whole statement is estimated when it runs: a merge also reads the table")
}
