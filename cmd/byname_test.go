package cmd

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/databricks"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/dremio"
	"github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/bruin-data/bruin/pkg/trino"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeNamer struct{ asked []string }

func (f *fakeNamer) TableColumnNames(_ context.Context, table string) ([]string, error) {
	f.asked = append(f.asked, table)
	if table == "analytics.broken" {
		return nil, errors.New("boom")
	}
	return []string{"id", "city"}, nil
}

type fakeConnections map[string]any

func (f fakeConnections) GetConnection(name string) any { return f[name] }

func TestTableColumnsFetcher(t *testing.T) {
	t.Parallel()
	namer := &fakeNamer{}
	fetch := tableColumnsFetcher(fakeConnections{"duck": namer, "other": struct{}{}})
	ctx := context.Background()

	got, err := fetch(ctx, "duck", "db.analytics.cities")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id"}, {Name: "city"}}, got, "names only: no types")
	_, err = fetch(ctx, "duck", "analytics.broken")
	require.Error(t, err)
	_, err = fetch(ctx, "other", "analytics.cities")
	require.Error(t, err, "a connection without TableColumnNames can't be read: an error, not a first run")

	assert.Equal(t, []string{"db.analytics.cities", "analytics.broken"}, namer.asked, "the name is passed as written, database part included")
}

type fakeReader struct{ fakeNamer }

func (f *fakeReader) TableColumns(_ context.Context, table string) ([]sqlparser.Column, error) {
	f.asked = append(f.asked, "typed:"+table)
	return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "city", Type: "STRING"}}, nil
}

func TestTableColumnsFetcherReadsTypesWhenTheClientCan(t *testing.T) {
	t.Parallel()
	reader := &fakeReader{}
	got, err := tableColumnsFetcher(fakeConnections{"bq": reader})(context.Background(), "bq", "ds.cities")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "city", Type: "STRING"}}, got)
	assert.Equal(t, []string{"typed:ds.cities"}, reader.asked, "one read, with types")
}

type fakeDescriber struct{}

func (fakeDescriber) QueryColumns(_ context.Context, q string) ([]sqlparser.Column, error) {
	return []sqlparser.Column{{Name: "n", Type: "INT64"}}, nil
}

func TestQueryColumnsDescriber(t *testing.T) {
	t.Parallel()
	describe := queryColumnsDescriber(fakeConnections{"bq": fakeDescriber{}, "pg": struct{}{}})
	got, err := describe(context.Background(), "bq", "SELECT 1 AS n")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "n", Type: "INT64"}}, got)
	_, err = describe(context.Background(), "pg", "SELECT 1 AS n")
	require.ErrorContains(t, err, "can't ask connection 'pg' for a query's column types yet")
}

func TestSnowflakeAssetContextTagsOnlySnowflakeAssets(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, "default")
	p := &pipeline.Pipeline{Name: "my_pipeline"}
	tag := func(a *pipeline.Asset) any {
		return snowflakeAssetContext(ctx, p, a).Value(gosnowflake.ContextKey("QUERY_TAG"))
	}

	assert.JSONEq(t, `{"asset":"my.sf","pipeline":"my_pipeline","type":"main"}`,
		tag(&pipeline.Asset{Name: "my.sf", Type: pipeline.AssetTypeSnowflakeQuery}).(string))
	assert.Nil(t, tag(&pipeline.Asset{Name: "my.bq", Type: pipeline.AssetTypeBigqueryQuery}))
}

func TestColumnAdder(t *testing.T) {
	t.Parallel()
	adder := columnAdder(fakeConnections{
		"sf": &snowflake.DB{}, "pg": &postgres.Client{}, "mysql": &mysql.Client{}, "ch": &clickhouse.Client{}, "ms": &mssql.DB{}, "fabric": &fabric.DB{},
		"dbx": &databricks.DB{}, "spark": &spark.Client{},
		"trino": &trino.Client{}, "athena": &athena.DB{}, "dremio": &dremio.Client{},
		"oracle": &oracle.Client{}, "vertica": &vertica.DB{},
		"starrocks": &starrocks.Client{}, "doris": &doris.Client{},
		"other": struct{}{},
	})
	for _, conn := range []string{"sf", "pg", "mysql", "ch", "ms", "fabric", "dbx", "spark", "trino", "athena", "dremio", "oracle", "vertica", "starrocks", "doris"} {
		assert.NotNil(t, adder(conn), "%s's client writes ADD COLUMN", conn)
	}
	assert.Nil(t, adder("other"), "a client that can't add columns")
	assert.Nil(t, adder("missing"), "an unknown connection")
}
