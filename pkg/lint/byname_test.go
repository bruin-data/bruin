package lint

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const MoreInfoSuffix = "More info: https://getbruin.com/changelog/insert-by-column-name/"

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
	on := true
	evolvingMerge := asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyMerge, "SELECT id, count(*) FROM t GROUP BY id")
	evolvingMerge.Materialization.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: &on}
	fullRefresh := asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyAppend, "SELECT count(*) FROM t")
	fullRefresh.Parameters = pipeline.ParameterMap{"full_refresh": "true"}
	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  string
	}{
		{"no AS", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyAppend, "SELECT id, count(*) FROM t GROUP BY id"), "a column has no name. Add AS <name> to it, using the table's column name."},
		{"name twice", asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyDeleteInsert, "SELECT a.id, b.id FROM a JOIN b USING (x)"), `the column "id" appears twice. Alias one of them with the table's column name.`},
		{"jinja rendered first", asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyAppend, "SELECT {{ 'id' }}, sum(x) FROM t GROUP BY 1"), "a column has no name"},
		{"all named", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyAppend, "SELECT id, count(*) AS n FROM t GROUP BY id"), ""},
		{"create+replace makes its table from the query", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyCreateReplace, "SELECT count(*) FROM t"), ""},
		{"platform not switching yet", asset(pipeline.AssetTypeMotherduckQuery, pipeline.MaterializationStrategyAppend, "SELECT count(*) FROM t"), ""},
		{"full_refresh recreates the table from the query", fullRefresh, ""},
		{"merge with schema evolution on is checked at run time too", evolvingMerge, "a column has no name"},
		{"merge with schema evolution off: not checked", asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategyMerge, "SELECT id, count(*) FROM t GROUP BY id"), ""},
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
			assert.Contains(t, issues[0].Description, MoreInfoSuffix)
		})
	}
}
