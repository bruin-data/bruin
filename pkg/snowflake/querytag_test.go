package snowflake

import (
	"context"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFitQueryTag(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", maxQueryTagLength)
	atLimit := `{"a":"` + strings.Repeat("x", maxQueryTagLength-8) + `"}`

	tests := []struct {
		name string
		tag  string
		want string
	}{
		{name: "a short tag is kept", tag: `{"asset":"a","team":"data"}`, want: `{"asset":"a","team":"data"}`},
		{name: "a tag at the limit is kept", tag: atLimit, want: atLimit},
		{
			name: "a long tag keeps only its attribution fields, with their types",
			tag:  `{"asset":"a","column_check_type":"not_null","note":"` + long + `","pipeline":"p","project":"pr","run_id":"r","try_number":2,"type":"column_check"}`,
			want: `{"asset":"a","column_check_type":"not_null","pipeline":"p","project":"pr","run_id":"r","try_number":2,"type":"column_check"}`,
		},
		{name: "a long tag without attribution fields is left out", tag: `{"note":"` + long + `"}`, want: ""},
		{name: "a long tag that isn't JSON is left out", tag: long + "x", want: ""},
		{name: "attribution fields that don't fit are left out", tag: `{"asset":"` + long + `"}`, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, FitQueryTag(tt.tag))
		})
	}
}

func TestWithAssetQueryTagShortensALongTag(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(t.Context(), pipeline.RunConfigQueryAnnotations, `{"project":"pr","note":"`+strings.Repeat("x", maxQueryTagLength)+`"}`)
	tagged, err := WithAssetQueryTag(ctx, &pipeline.Pipeline{Name: "p"}, &pipeline.Asset{Name: "a", Meta: map[string]string{"owner": "data"}})
	require.NoError(t, err)

	tag, ok := tagged.Value(gosnowflake.ContextKey("QUERY_TAG")).(string)
	require.True(t, ok)
	assert.JSONEq(t, `{"asset":"a","pipeline":"p","project":"pr","type":"main"}`, tag)
}
