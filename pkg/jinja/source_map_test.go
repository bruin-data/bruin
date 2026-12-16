package jinja

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceMapPreservesRenderedSQL(t *testing.T) {
	t.Parallel()
	r := NewRendererWithMacros(Context{}, "{% macro val(i) %}{{ i }}{% endmacro %}ignored")
	for _, query := range []string{
		" SELECT 'é' AS id\n",
		"SELECT {{- ' 42' -}}  AS answer",
		"{% for i in [1,2,3] -%}\nSELECT {{ val(i) }} AS id{% if not loop.last %} UNION ALL {% endif %}{%- endfor %}",
		"{% for i in [] %}unused{% else %}SELECT {{ val(3) }}{% endfor %}",
	} {
		want, err := r.Render(query)
		require.NoError(t, err)
		var source SourceMap
		got, err := r.WithSourceMap(&source).Render(query)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, want, source.Rendered)
	}
}
