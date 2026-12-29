package athena

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestAthenaEngineValidation(t *testing.T) {
	t.Parallel()

	assert.Equal(t, EngineTrino, NormalizeEngine(""))
	assert.Equal(t, EngineTrino, NormalizeEngine("  TRINO "))
	assert.Equal(t, EngineDuckDB, NormalizeEngine("DuckDB"))

	assert.NoError(t, ValidateEngine(""))
	assert.NoError(t, ValidateEngine("trino"))
	assert.NoError(t, ValidateEngine("DUCKDB"))
	assert.ErrorContains(t, ValidateEngine("spark"), `athena.engine must be "trino" or "duckdb"`)
}

func TestAthenaDuckDBValidateTableOptions(t *testing.T) {
	t.Parallel()

	table := func(strategy pipeline.MaterializationStrategy, cfg pipeline.AthenaConfig) *pipeline.Asset {
		cfg.Engine = "duckdb"
		return &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: strategy,
			},
			Athena: cfg,
		}
	}

	rejects := map[string]struct {
		asset *pipeline.Asset
		want  string
	}{
		"invalid engine": {
			asset: &pipeline.Asset{
				Name:   "analytics.orders",
				Type:   pipeline.AssetTypeAthenaQuery,
				Athena: pipeline.AthenaConfig{Engine: "presto"},
			},
			want: `athena.engine must be "trino" or "duckdb"`,
		},
		"merge unsupported": {
			asset: table(pipeline.MaterializationStrategyMerge, pipeline.AthenaConfig{}),
			want:  "MERGE INTO is not supported",
		},
		"scd2 by column unsupported": {
			asset: table(pipeline.MaterializationStrategySCD2ByColumn, pipeline.AthenaConfig{}),
			want:  "MERGE INTO is not supported",
		},
		"scd2 by time unsupported": {
			asset: table(pipeline.MaterializationStrategySCD2ByTime, pipeline.AthenaConfig{}),
			want:  "MERGE INTO is not supported",
		},
		"optimize unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Optimize: athenaBoolPtr(true)}),
			want:  "athena.optimize and athena.vacuum are not supported on Athena DuckDB",
		},
		"vacuum unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Vacuum: athenaBoolPtr(true)}),
			want:  "athena.optimize and athena.vacuum are not supported on Athena DuckDB",
		},
		"bucketing unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", BucketedBy: []string{"id"}, BucketCount: 4}),
			want:  "athena.bucketed_by and athena.bucket_count are not supported on Athena DuckDB",
		},
		"iceberg orc unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Format: "orc"}),
			want:  "supported format is PARQUET",
		},
		"iceberg avro unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Format: "avro"}),
			want:  "supported format is PARQUET",
		},
		"hive orc unsupported": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "orc"}),
			want:  "supported formats are PARQUET, CSV, JSON, AVRO",
		},
		"textfile hints csv": {
			asset: table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "textfile"}),
			want:  "use 'CSV' instead",
		},
		"hive delete+insert unsupported": {
			asset: table(pipeline.MaterializationStrategyDeleteInsert, pipeline.AthenaConfig{TableType: "hive"}),
			want:  "only for Iceberg tables",
		},
		"view rejects table options": {
			asset: &pipeline.Asset{
				Name:            "analytics.orders_v",
				Type:            pipeline.AssetTypeAthenaQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
				Athena:          pipeline.AthenaConfig{Engine: "duckdb", Format: "parquet"},
			},
			want: "not supported for views",
		},
	}

	for name, tc := range rejects {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := ValidateTableOptions(tc.asset)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}

	accepts := map[string]*pipeline.Asset{
		"iceberg create+replace parquet": table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{Format: "parquet", WriteCompression: "zstd"}),
		"iceberg delete+insert":          table(pipeline.MaterializationStrategyDeleteInsert, pipeline.AthenaConfig{}),
		"iceberg truncate+insert":        table(pipeline.MaterializationStrategyTruncateInsert, pipeline.AthenaConfig{}),
		"iceberg time_interval":          table(pipeline.MaterializationStrategyTimeInterval, pipeline.AthenaConfig{}),
		"hive csv":                       table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "csv"}),
		"hive json":                      table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "json"}),
		"hive avro":                      table(pipeline.MaterializationStrategyCreateReplace, pipeline.AthenaConfig{TableType: "hive", Format: "avro"}),
		"hive append":                    table(pipeline.MaterializationStrategyAppend, pipeline.AthenaConfig{TableType: "hive"}),
		"hive ddl":                       table(pipeline.MaterializationStrategyDDL, pipeline.AthenaConfig{TableType: "hive"}),
		"view with engine and workgroup": {
			Name:            "analytics.orders_v",
			Type:            pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			Athena:          pipeline.AthenaConfig{Engine: "duckdb", Workgroup: "duckdb_wg"},
		},
	}

	for name, asset := range accepts {
		t.Run("accepts "+name, func(t *testing.T) {
			t.Parallel()
			assert.NoError(t, ValidateTableOptions(asset))
		})
	}
}

func TestAthenaDuckDBMaterialization(t *testing.T) {
	t.Parallel()

	tmpNameRe := regexp.MustCompile(`__bruin_tmp_[a-z0-9]+`)
	normalizeTmp := func(s string) string {
		return tmpNameRe.ReplaceAllString(s, "__bruin_tmp_X")
	}

	t.Run("iceberg create+replace with partitions and properties", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "day(order_ts), region",
			},
			Athena: pipeline.AthenaConfig{
				Engine:           "duckdb",
				Location:         "s3://lake/analytics/",
				Format:           "parquet",
				WriteCompression: "zstd",
				TableProperties: map[string]string{
					"format-version":    "3",
					"write.update.mode": "merge-on-read",
					"compression_level": "6",
				},
			},
		}

		stmts, err := m.Render(asset, "SELECT 1 AS id, CURRENT_TIMESTAMP AS order_ts, 'us' AS region", "")
		require.NoError(t, err)
		require.Len(t, stmts, 3)

		assert.Equal(
			t,
			"CREATE TABLE __bruin_tmp_X PARTITIONED BY (day(order_ts), region) WITH (type='ICEBERG', location='s3://lake/analytics/__bruin_tmp_X/', format='parquet', write_compression='ZSTD', compression_level=6, 'format-version'='3', 'write.update.mode'='merge-on-read') AS SELECT 1 AS id, CURRENT_TIMESTAMP AS order_ts, 'us' AS region",
			normalizeTmp(stmts[0]),
		)
		assert.Equal(t, "DROP TABLE IF EXISTS analytics.orders", stmts[1])
		assert.Equal(t, "ALTER TABLE __bruin_tmp_X RENAME TO analytics.orders", normalizeTmp(stmts[2]))
	})

	t.Run("hive create+replace defaults format to parquet", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name: "analytics.events_hive",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyCreateReplace,
				PartitionBy: "year, month",
			},
			Athena: pipeline.AthenaConfig{
				Engine:    "duckdb",
				TableType: "hive",
			},
		}

		stmts, err := m.Render(asset, "SELECT id, year, month FROM raw_events", "s3://default-bucket/prefix")
		require.NoError(t, err)
		require.Len(t, stmts, 3)

		assert.Equal(
			t,
			"CREATE TABLE __bruin_tmp_X PARTITIONED BY (year, month) WITH (type='HIVE', format='parquet', location='s3://default-bucket/prefix/__bruin_tmp_X/') AS SELECT id, year, month FROM raw_events",
			normalizeTmp(stmts[0]),
		)
	})

	t.Run("ddl keeps partition columns in main column list", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name: "analytics.events_ddl",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeTable,
				Strategy:    pipeline.MaterializationStrategyDDL,
				PartitionBy: "dt, region",
			},
			Athena: pipeline.AthenaConfig{
				Engine:    "duckdb",
				TableType: "hive",
				Format:    "csv",
				Location:  "s3://lake/tables",
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "BIGINT"},
				{Name: "dt", Type: "DATE"},
				{Name: "region", Type: "VARCHAR"},
			},
		}

		stmts, err := m.Render(asset, "", "")
		require.NoError(t, err)
		require.Equal(t, []string{
			"CREATE TABLE IF NOT EXISTS analytics.events_ddl (\nid BIGINT,\ndt DATE,\nregion VARCHAR\n)\nPARTITIONED BY (dt, region)\nWITH (type='HIVE', format='csv', location='s3://lake/tables/analytics.events_ddl/')",
		}, stmts)
	})

	t.Run("delete+insert uses duckdb temp CTAS syntax", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:           pipeline.MaterializationTypeTable,
				Strategy:       pipeline.MaterializationStrategyDeleteInsert,
				IncrementalKey: "order_date",
			},
			Athena: pipeline.AthenaConfig{
				Engine:   "duckdb",
				Location: "s3://lake/orders",
			},
		}

		stmts, err := m.Render(asset, "SELECT * FROM staging.orders", "")
		require.NoError(t, err)
		require.Len(t, stmts, 4)
		assert.Equal(
			t,
			"CREATE TABLE __bruin_tmp_X WITH (type='ICEBERG', location='s3://lake/orders/__bruin_tmp_X/') AS SELECT * FROM staging.orders\n",
			normalizeTmp(stmts[0]),
		)
		assert.Contains(t, stmts[1], "DELETE FROM analytics.orders WHERE order_date in")
		assert.Contains(t, stmts[2], "INSERT INTO analytics.orders SELECT * FROM")
		assert.Equal(t, "DROP TABLE IF EXISTS __bruin_tmp_X", normalizeTmp(stmts[3]))
	})

	t.Run("missing location returns clear error when managed query results omit bucket", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeAthenaQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			Athena: pipeline.AthenaConfig{Engine: "duckdb"},
		}

		_, err := m.Render(asset, "SELECT 1", "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "requires an S3 location")
	})

	t.Run("non-materialized asset still validates engine", func(t *testing.T) {
		t.Parallel()
		m := NewMaterializer(false)
		asset := &pipeline.Asset{
			Name:   "analytics.script",
			Type:   pipeline.AssetTypeAthenaQuery,
			Athena: pipeline.AthenaConfig{Engine: "invalid"},
		}
		_, err := m.Render(asset, "SELECT 1", "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `athena.engine must be "trino" or "duckdb"`)
	})
}

func TestAthenaManagedQueryResultsConnectorOmitsResultConfiguration(t *testing.T) {
	t.Parallel()

	var capturedStartBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonAthena.")

		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch op {
		case "StartQueryExecution":
			capturedStartBody = body
			_ = json.NewEncoder(w).Encode(map[string]any{"QueryExecutionId": "qid-managed"})
		case "GetQueryExecution":
			_ = json.NewEncoder(w).Encode(map[string]any{"QueryExecution": map[string]any{
				"QueryExecutionId": "qid-managed",
				"StatementType":    "DML",
				"Status":           map[string]any{"State": "SUCCEEDED"},
			}})
		case "GetQueryResults":
			_ = json.NewEncoder(w).Encode(map[string]any{"ResultSet": map[string]any{
				"ResultSetMetadata": map[string]any{"ColumnInfo": []map[string]any{
					{"Name": "v", "Type": "integer"},
				}},
				"Rows": []map[string]any{
					{"Data": []map[string]any{{"VarCharValue": "v"}}},
					{"Data": []map[string]any{{"VarCharValue": "42"}}},
				},
			}})
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)

	db := NewDB(&Config{
		Region:          "us-east-1",
		AccessID:        "test",
		SecretAccessKey: "test",
		Database:        "analytics",
		Workgroup:       "duckdb-wg",
		Engine:          EngineDuckDB,
		Endpoint:        server.URL,
		// OutputBucket intentionally omitted for Managed Query Results.
	})

	rows, err := db.Select(t.Context(), &query.Query{Query: "SELECT 42 AS v"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, EngineDuckDB, db.GetEngine())
	assert.Equal(t, "duckdb-wg", capturedStartBody["WorkGroup"])
	_, hasResultConfig := capturedStartBody["ResultConfiguration"]
	assert.False(t, hasResultConfig, "ResultConfiguration must be omitted when OutputBucket is empty")

	// ForWorkgroup preserves Engine.
	wgDB, ok := db.ForWorkgroup("other-wg").(*DB)
	require.True(t, ok)
	assert.Equal(t, EngineDuckDB, wgDB.GetEngine())
}

type engineStubClient struct {
	*mockQuerierWithResult
	engine string
}

func (c *engineStubClient) GetEngine() string {
	return c.engine
}

func TestAthenaOperatorInheritsConnectionEngine(t *testing.T) {
	t.Parallel()

	qMock := new(mockQuerierWithResult)
	qMock.On("RunQueryWithoutResult", mock.Anything, mock.MatchedBy(func(q *query.Query) bool {
		return strings.Contains(q.Query, "WITH (type='ICEBERG'")
	})).Return(nil).Once()
	qMock.On("RunQueryWithoutResult", mock.Anything, &query.Query{Query: "DROP TABLE IF EXISTS analytics.orders"}).Return(nil).Once()
	qMock.On("RunQueryWithoutResult", mock.Anything, mock.MatchedBy(func(q *query.Query) bool {
		return strings.HasPrefix(q.Query, "ALTER TABLE __bruin_tmp_") && strings.HasSuffix(q.Query, " RENAME TO analytics.orders")
	})).Return(nil).Once()

	ext := new(mockExtractor)
	ext.On("ExtractQueriesFromString", "SELECT 1").Return([]*query.Query{{Query: "SELECT 1"}}, nil)

	conn := &engineStubClient{mockQuerierWithResult: qMock, engine: EngineDuckDB}
	op := BasicOperator{
		connection:   staticConnectionGetter{"athena-duckdb": conn},
		extractor:    ext,
		materializer: NewMaterializer(false),
	}

	p := &pipeline.Pipeline{
		DefaultConnections: map[string]string{"athena": "athena-duckdb"},
	}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeAthenaQuery,
		ExecutableFile: pipeline.ExecutableFile{
			Path:    "orders.sql",
			Content: "SELECT 1",
		},
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
	}

	err := op.RunTask(context.Background(), p, asset)
	require.NoError(t, err)
	assert.Empty(t, asset.Athena.Engine, "operator must not mutate the input asset")
	qMock.AssertExpectations(t)
}

func TestAthenaPatternCheckUsesDuckDBOperator(t *testing.T) {
	t.Parallel()

	qMock := new(mockQuerierWithResult)
	qMock.On("Select", mock.Anything, &query.Query{
		Query: "SELECT count(*) FROM analytics.users WHERE email !~ '^.+@.+$'",
	}).Return([][]any{{int64(0)}}, nil).Once()

	conn := &engineStubClient{mockQuerierWithResult: qMock, engine: EngineDuckDB}
	check := NewPatternCheck(staticConnectionGetter{"athena-duckdb": conn})

	pattern := "^.+@.+$"
	ti := &scheduler.ColumnCheckInstance{
		AssetInstance: &scheduler.AssetInstance{
			Pipeline: &pipeline.Pipeline{
				DefaultConnections: map[string]string{"athena": "athena-duckdb"},
			},
			Asset: &pipeline.Asset{
				Name: "analytics.users",
				Type: pipeline.AssetTypeAthenaQuery,
			},
		},
		Column: &pipeline.Column{Name: "email"},
		Check: &pipeline.ColumnCheck{
			Name:  "pattern",
			Value: pipeline.ColumnCheckValue{String: &pattern},
		},
	}

	err := check.Check(t.Context(), ti)
	require.NoError(t, err)
	qMock.AssertExpectations(t)
}

func TestAthenaDuckDBAddColumnsSQL(t *testing.T) {
	t.Parallel()

	db := NewDB(&Config{Engine: EngineDuckDB})
	got, err := db.AddColumnsSQL(&pipeline.Asset{Name: "ds.t"}, []sqlparser.Column{
		{Name: "signup_date", Type: "DATE"},
		{Name: "note", Type: "VARCHAR"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		`ALTER TABLE ds.t ADD COLUMN IF NOT EXISTS "signup_date" DATE`,
		`ALTER TABLE ds.t ADD COLUMN IF NOT EXISTS "note" VARCHAR`,
	}, got)
}
