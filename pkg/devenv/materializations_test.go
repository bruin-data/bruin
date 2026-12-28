package devenv_test

import (
	"context"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/databricks"
	"github.com/bruin-data/bruin/pkg/devenv"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/dremio"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sail"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/bruin-data/bruin/pkg/synapse"
	"github.com/bruin-data/bruin/pkg/trino"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type renderFunc func(asset *pipeline.Asset, query string) ([]string, error)

func single(m interface {
	Render(asset *pipeline.Asset, query string) (string, error)
},
) renderFunc {
	return func(asset *pipeline.Asset, query string) ([]string, error) {
		rendered, err := m.Render(asset, query)
		return []string{rendered}, err
	}
}

type prefixedSource struct{ schema, table string }

func (s prefixedSource) GetDatabaseSummary(context.Context) (*ansisql.DBDatabase, error) {
	return &ansisql.DBDatabase{Name: "db", Schemas: []*ansisql.DBSchema{{Name: s.schema, Tables: []*ansisql.DBTable{{Name: s.table}}}}}, nil
}

// Operators rewrite the statements a materialization produces, so the parser
// has to read those statements on every platform. Oracle's PL/SQL blocks are the
// exception: its operator rewrites the query first, see pkg/oracle.
func TestRewriteMaterializedStatements(t *testing.T) {
	t.Parallel()

	platforms := []struct {
		name, dialect string
		assetType     pipeline.AssetType
		render        renderFunc
		unsupported   string // strategies the platform does not have
	}{
		{"athena", "athena", pipeline.AssetTypeAthenaQuery, func(asset *pipeline.Asset, query string) ([]string, error) {
			return athena.NewMaterializer(false).Render(asset, query, "s3://bucket")
		}, ""},
		{"bigquery", "bigquery", pipeline.AssetTypeBigqueryQuery, single(bigquery.NewMaterializer(false)), ""},
		{"clickhouse", "clickhouse", pipeline.AssetTypeClickHouse, clickhouse.NewMaterializer(false).Render, ""},
		{"databricks", "databricks", pipeline.AssetTypeDatabricksQuery, databricks.NewMaterializer(false).Render, ""},
		{"doris", "doris", pipeline.AssetTypeDorisQuery, single(doris.NewMaterializer(false)), "scd2_by_time scd2_by_column"},
		{"dremio", "dremio", pipeline.AssetTypeDremioQuery, single(dremio.NewMaterializer(false)), "merge scd2_by_time scd2_by_column"},
		{"duckdb", "duckdb", pipeline.AssetTypeDuckDBQuery, single(duck.NewMaterializer(false)), ""},
		{"fabric", "fabric", pipeline.AssetTypeFabricQuery, single(fabric.NewMaterializer(false)), "time_interval scd2_by_time scd2_by_column"},
		{"mssql", "tsql", pipeline.AssetTypeMsSQLQuery, single(mssql.NewMaterializer(false)), "scd2_by_time scd2_by_column"},
		{"mysql", "mysql", pipeline.AssetTypeMySQLQuery, single(mysql.NewMaterializer(false)), ""},
		{"postgres", "postgres", pipeline.AssetTypePostgresQuery, single(postgres.NewMaterializer(false)), ""},
		{"redshift", "redshift", pipeline.AssetTypeRedshiftQuery, single(postgres.NewMaterializer(false)), ""},
		{"sail", "spark", pipeline.AssetTypeSailQuery, single(sail.NewMaterializer(false)), "merge scd2_by_time scd2_by_column"},
		{"snowflake", "snowflake", pipeline.AssetTypeSnowflakeQuery, single(snowflake.NewMaterializer(false)), ""},
		{"spark", "spark", pipeline.AssetTypeSparkQuery, single(spark.NewMaterializer(false)), ""},
		{"starrocks", "starrocks", pipeline.AssetTypeStarRocksQuery, single(starrocks.NewMaterializer(false)), "scd2_by_time scd2_by_column"},
		{"synapse", "synapse", pipeline.AssetTypeSynapseQuery, synapse.NewMaterializer(false).Render, "scd2_by_time scd2_by_column"},
		{"trino", "trino", pipeline.AssetTypeTrinoQuery, single(trino.NewMaterializer(false)), "merge scd2_by_time scd2_by_column"},
		{"vertica", "vertica", pipeline.AssetTypeVerticaQuery, single(vertica.NewMaterializer(false)), "scd2_by_time scd2_by_column"},
	}
	strategies := []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyNone,
		pipeline.MaterializationStrategyCreateReplace,
		pipeline.MaterializationStrategyAppend,
		pipeline.MaterializationStrategyDeleteInsert,
		pipeline.MaterializationStrategyTruncateInsert,
		pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategyDDL,
		pipeline.MaterializationStrategySCD2ByTime,
		pipeline.MaterializationStrategySCD2ByColumn,
	}

	for _, platform := range platforms {
		t.Run(platform.name, func(t *testing.T) {
			t.Parallel()

			parser, err := sqlparser.NewSQLParser(false)
			require.NoError(t, err)
			t.Cleanup(func() { _ = parser.Close() })
			require.NoError(t, parser.Start())

			source := prefixedSource{"dev_src", "jane_orders"}
			if platform.dialect == "snowflake" {
				source = prefixedSource{"DEV_SRC", "JANE_ORDERS"}
			}

			check := func(t *testing.T, mat pipeline.Materialization) {
				t.Helper()

				asset := &pipeline.Asset{Name: "dev_mart.jane_report", Type: platform.assetType, Materialization: mat, Columns: []pipeline.Column{
					{Name: "id", Type: "integer", PrimaryKey: true},
					{Name: "dt", Type: "date"},
					{Name: "v", Type: "varchar", UpdateOnMerge: true},
				}}
				sql := "SELECT o.id, o.dt, o.v FROM src.orders o"
				if mat.Strategy == pipeline.MaterializationStrategyDDL {
					sql = ""
				}
				statements, err := platform.render(asset, sql)
				if strings.Contains(platform.unsupported, string(mat.Strategy)) && mat.Strategy != "" {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)

				d := &devenv.DevEnvQueryModifier{Dialect: platform.dialect, Parser: parser}
				rewritten := make([]string, 0, len(statements))
				for _, statement := range statements {
					statement = strings.NewReplacer("{{start_date}}", "2024-01-01", "{{end_date}}", "2024-01-02").Replace(statement)
					got, err := d.ModifyForConnection(t.Context(), pipeline.NamePrefix{Schema: "dev_", Table: "jane_"}, "conn", source, asset.Name, &query.Query{Query: statement})
					require.NoError(t, err, statement)
					rewritten = append(rewritten, got.Query)
				}

				all := strings.Join(rewritten, ";\n")
				assert.Contains(t, strings.NewReplacer("`", "", `"`, "", "[", "", "]", "").Replace(all), "dev_mart.jane_report")
				if mat.Strategy != pipeline.MaterializationStrategyDDL {
					assert.Contains(t, all, source.schema+"."+source.table+" AS o")
					assert.NotContains(t, all, " src.orders")
				}
			}

			t.Run("view", func(t *testing.T) {
				t.Parallel()
				check(t, pipeline.Materialization{Type: pipeline.MaterializationTypeView})
			})
			for _, strategy := range strategies {
				t.Run("table/"+string(strategy), func(t *testing.T) {
					t.Parallel()
					check(t, pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "dt", TimeGranularity: pipeline.MaterializationTimeGranularityDate})
				})
			}
		})
	}
}
