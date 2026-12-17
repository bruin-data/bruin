package sqlparser

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/stretchr/testify/require"
)

func TestBatchDiagnostics(t *testing.T) {
	t.Parallel()
	const sql = "SELECT ';' WHERE;\nSELECT 2 WHERE; -- ;\nSELECT 3 WHERE"
	d := sqlengine.MustDialect("postgres")
	var parse *sqlengine.ParseError
	_, err := d.Parse(sql, nil)
	require.ErrorAs(t, err, &parse)
	require.Len(t, parse.Errors, 1)
	raise := sqlengine.ErrorLevelRaise
	_, err = d.Parse(sql, &sqlengine.ParseOptions{ErrorLevel: &raise, MaxErrors: 2})
	require.ErrorAs(t, err, &parse)
	require.Len(t, parse.Errors, 2)
	require.Equal(t, 2, parse.Errors[1].Line)
	partition := &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery, ExecutableFile: pipeline.ExecutableFile{Content: "CREATE TABLE child PARTITION OF parent"}}
	_, err = sharedSQLParser.GetMissingDependenciesForAsset(partition, &pipeline.Pipeline{}, jinja.NewRendererWithYesterday("test", "test"))
	var invalid *InvalidQueryError
	require.ErrorAs(t, err, &invalid)
	require.ErrorContains(t, err, "DEFAULT or FOR VALUES")
	for query, count := range map[string]int{sql: 3, "SELECT 1 + FROM t WHERE": 2} {
		asset := &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery, ExecutableFile: pipeline.ExecutableFile{Content: query}}
		_, err = sharedSQLParser.GetMissingDependenciesForAsset(asset, &pipeline.Pipeline{}, jinja.NewRendererWithYesterday("test", "test"))
		require.ErrorAs(t, err, &parse)
		require.Len(t, parse.Errors, count)
		require.Contains(t, err.Error(), "WHERE")
		if query == sql {
			require.Contains(t, err.Error(), "Line 3")
		}
	}
}
