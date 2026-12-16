package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWarnColumnsWithoutNames(t *testing.T) {
	t.Parallel()
	asset := func(typ pipeline.AssetType, strategy pipeline.MaterializationStrategy, q string) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.t",
			Type:            typ,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
			ExecutableFile:  pipeline.ExecutableFile{Content: q},
		}
	}
	fullRefresh := asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyAppend, "SELECT count(*) FROM t")
	fullRefresh.Parameters = pipeline.ParameterMap{"full_refresh": "true"}
	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  string
	}{
		{"no AS", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyAppend, "SELECT id, count(*) FROM t GROUP BY id"), "an expression without a name (add AS <name>)"},
		{"name twice", asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyDeleteInsert, "SELECT a.id, b.id FROM a JOIN b USING (x)"), `"id" appears twice`},
		{"jinja rendered first", asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyAppend, "SELECT {{ 'id' }}, sum(x) FROM t GROUP BY 1"), "without a name"},
		{"all named", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyAppend, "SELECT id, count(*) AS n FROM t GROUP BY id"), ""},
		{"create+replace makes its table from the query", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyCreateReplace, "SELECT count(*) FROM t"), ""},
		{"platform not switching yet", asset(pipeline.AssetTypeSnowflakeQuery, pipeline.MaterializationStrategyAppend, "SELECT count(*) FROM t"), ""},
		{"full_refresh recreates the table from the query", fullRefresh, ""},
	}
	validate := WarnColumnsWithoutNames(jinja.NewRendererWithYesterday("your-pipeline", "some-run-id"))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			issues, err := validate(t.Context(), &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}, tt.asset)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Empty(t, issues)
				return
			}
			require.Len(t, issues, 1)
			assert.Contains(t, issues[0].Description, tt.want)
			assert.Contains(t, issues[0].Description, "Bruin will insert this asset's rows by column name")
		})
	}
}
