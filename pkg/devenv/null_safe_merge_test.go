package devenv_test

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/databricks"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/synapse"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/stretchr/testify/require"
)

func TestNullSafeMergeKeys(t *testing.T) {
	t.Parallel()
	const (
		ordinary  = "target.id = source.id AND "
		bothNull  = ordinary + "(target.region = source.region OR (target.region IS NULL AND source.region IS NULL))"
		distinct  = ordinary + "target.region IS NOT DISTINCT FROM source.region"
		spaceship = ordinary + "target.region <=> source.region"
	)
	for _, tc := range []struct {
		kind   pipeline.AssetType
		render renderFunc
		want   string
	}{
		{pipeline.AssetTypeAthenaQuery, func(a *pipeline.Asset, q string) ([]string, error) {
			return athena.NewMaterializer(false).Render(a, q, "s3://bucket")
		}, distinct},
		{pipeline.AssetTypeClickHouse, clickhouse.NewMaterializer(false).Render, "(id, tuple(region)) IN (SELECT id, tuple(region) FROM"},
		{pipeline.AssetTypeDatabricksQuery, databricks.NewMaterializer(false).Render, spaceship},
		{pipeline.AssetTypeDorisQuery, single(doris.NewMaterializer(false)), "target.`id` = source.`id` AND target.`region` <=> source.`region`"},
		{pipeline.AssetTypeFabricQuery, single(fabric.NewMaterializer(false)), "[demo].[id] = [demo__bruin_tmp].[id] AND ([demo].[region] = [demo__bruin_tmp].[region] OR ([demo].[region] IS NULL AND [demo__bruin_tmp].[region] IS NULL))"},
		{pipeline.AssetTypeMsSQLQuery, single(mssql.NewMaterializer(false)), bothNull},
		{pipeline.AssetTypeMySQLQuery, single(mysql.NewMaterializer(false)), spaceship},
		{pipeline.AssetTypeOracleQuery, single(oracle.NewMaterializer(false)), bothNull},
		{pipeline.AssetTypePostgresQuery, single(postgres.NewMaterializer(false)), `target."id" = source."id" AND target."region" IS NOT DISTINCT FROM source."region"`},
		{pipeline.AssetTypeRedshiftQuery, single(postgres.NewMaterializer(false)), `"demo"."id" = source."id" AND ("demo"."region" = source."region" OR ("demo"."region" IS NULL AND source."region" IS NULL))`},
		{pipeline.AssetTypeSnowflakeQuery, single(snowflake.NewMaterializer(false)), distinct},
		{pipeline.AssetTypeSynapseQuery, synapse.NewMaterializer(false).Render, bothNull},
		{pipeline.AssetTypeVerticaQuery, single(vertica.NewMaterializer(false)), bothNull},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			t.Parallel()
			asset, err := pipeline.ConvertYamlToTask([]byte(`name: demo
materialization:
  type: table
  strategy: merge
columns:
  - name: id
    type: integer
    primary_key: true
    nullable: false
  - name: region
    type: integer
    primary_key: true
    null_safe_merge: true
  - name: amount
    type: integer
    update_on_merge: true
`))
			require.NoError(t, err)
			asset.Type = tc.kind
			const query = "SELECT id, region, amount FROM incoming"
			statements, err := tc.render(asset, query)
			require.NoError(t, err)
			sql := strings.Join(statements, ";")
			require.Contains(t, sql, tc.want)
			if tc.kind == pipeline.AssetTypeOracleQuery {
				asset.Columns[1].NullSafeMerge = false
				statements, err = tc.render(asset, query)
				require.NoError(t, err)
				require.Contains(t, statements[0], "(target.id = source.id OR (target.id IS NULL AND source.id IS NULL))")
			}
			if tc.kind == pipeline.AssetTypeMySQLQuery {
				require.Equal(t, 2, strings.Count(sql, tc.want))
			}
			if tc.kind == pipeline.AssetTypeClickHouse {
				require.Contains(t, sql, "PRIMARY KEY (id)")
				asset.Columns[0].NullSafeMerge = true
				statements, err = tc.render(asset, query)
				require.NoError(t, err)
				require.Contains(t, statements[0], "ORDER BY tuple()")
			}
		})
	}
}
