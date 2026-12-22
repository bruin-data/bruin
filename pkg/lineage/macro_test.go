package lineage

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

func TestColumnLineagePipelineMacro(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Name: "result", Type: pipeline.AssetTypeBigqueryQuery, ExecutableFile: pipeline.ExecutableFile{Content: "SELECT {{ my_id() }} AS answer"}}
	pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}, Macros: []pipeline.Macro{"{% macro my_id() %}42{% endmacro %}helper-text"}}
	_, err := SQLParser.GetMissingDependenciesForAsset(asset, pl, jinja.NewRendererWithYesterday("test", "test"))
	require.NoError(t, err)
	issues := NewLineageExtractor(SQLParser).ColumnLineage(pl, asset, map[string]bool{})
	require.Empty(t, issues.Issues)
	require.Len(t, asset.Columns, 1)
	require.Equal(t, "answer", asset.Columns[0].Name)
}
