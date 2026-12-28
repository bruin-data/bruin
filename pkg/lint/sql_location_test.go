package lint

import (
	"encoding/json"
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func TestSQLFileLocations(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	rule := UsedTableValidatorRule{renderer: jinja.NewRendererWithYesterday("test", "test"), parser: parser}
	const header = "/* @bruin\nname: test\ntype: bq.sql\n@bruin */\n"
	for _, tc := range []struct{ source, location, rendered string }{
		{header + "\n{% for i in [1,2,3] %}\nSELECT {{ i }} AS id UNION ALL\n{% endfor %}\nSELECT 4 AS id WHERE", "9:16-9:21", "8:16-8:21"},
		{header + "  SELECT {{ my_id() }} WHERE", "5:24-5:29", "1:10-1:15"},
		{header + "SELECT 'é' {{ clause() }}", "5:12-5:26", "1:12-1:17"},
		{header + "{% for i in [1,2] %}SELECT {{ i }}{% if loop.last %} WHERE{% else %} UNION ALL {% endif %}{% endfor %}", "5:54-5:59", "1:29-1:34"},
		{"-- @bruin.name: test\n-- @bruin.type: bq.sql\nSELECT 1\n-- comment\n WHERE", "5:2-5:7", "2:2-2:7"},
	} {
		fs := afero.NewMemMapFs()
		require.NoError(t, afero.WriteFile(fs, "test.sql", []byte(tc.source), 0o600))
		asset, err := pipeline.CreateTaskFromFileComments(fs)("test.sql")
		require.NoError(t, err)
		pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}, Macros: []pipeline.Macro{"{% macro my_id() %}1{% endmacro %}\n{% macro clause() %}WHERE{% endmacro %}"}}
		result, err := RunLintRulesOnPipeline(t.Context(), pl, []Rule{rule}, parser)
		require.NoError(t, err)
		data, err := json.Marshal(result)
		require.NoError(t, err)
		assertion := string(data)
		require.Contains(t, assertion, "test.sql:"+tc.location)
		require.Contains(t, assertion, "rendered "+tc.rendered)
	}
}
