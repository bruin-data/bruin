package doris

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An upstream built from declared columns holds those names (primary keys first), whatever its query calls them.
func TestStarOverTypedUpstreamReadsDeclaredColumns(t *testing.T) {
	t.Parallel()
	up := &pipeline.Asset{
		Name: "ds.up", Type: pipeline.AssetTypeDorisQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
		Doris:           pipeline.DorisConfig{TableModel: "unique_key"},
		Columns:         []pipeline.Column{{Name: "id", Type: "INT"}, {Name: "city", Type: "VARCHAR(20)", PrimaryKey: true}},
	}
	u := byname.Upstreams{
		Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{up}},
		Render: func(context.Context, *pipeline.Asset) (string, error) {
			return "SELECT 1 AS source_id, 'Rome' AS city", nil
		},
	}
	names, err := u.Columns(context.Background(), nil, "SELECT * FROM ds.up", "doris")
	require.NoError(t, err)
	assert.Equal(t, []string{"city", "id"}, names)

	swapped := *up
	swapped.Materialization.Strategy = pipeline.MaterializationStrategyTruncateInsert
	u.Pipeline = &pipeline.Pipeline{Assets: []*pipeline.Asset{&swapped}}
	names, err = u.Columns(context.Background(), nil, "SELECT * FROM ds.up", "doris")
	require.NoError(t, err)
	assert.Equal(t, []string{"source_id", "city"}, names, "truncate+insert swaps in a table built from the query")
}
