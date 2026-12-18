package lint

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestByNameWarningAndExcludeWarnings(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name:            "ds.users",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
	}
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}
	fetch := func(context.Context, string, string) ([]string, error) { return []string{"city", "country"}, nil }
	ctx := byname.WithCache(t.Context(), byname.NewCache(fetch))
	const q = "SELECT country, city FROM raw.users"

	_, issue, _ := (&QueryValidatorRule{}).byName(ctx, p, asset, asset, q)
	require.NotNil(t, issue)
	assert.Contains(t, issue.Description, `"country" is written into "city"`)

	got, issue, _ := (&QueryValidatorRule{ExcludeWarnings: true}).byName(ctx, p, asset, asset, q)
	assert.Nil(t, issue)
	assert.Same(t, asset, got)
}
