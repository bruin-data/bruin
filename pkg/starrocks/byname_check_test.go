package starrocks

import (
	"bytes"
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table built from declared columns puts its keys first (city, id, d), but main inserts into the declared list
// (id, city, d): the order check compares the query with that list.
func TestOrderCheckUsesDeclaredColumnsOfTypedTable(t *testing.T) {
	t.Parallel()
	off := false
	asset := &pipeline.Asset{
		Name: "ds.t", Type: pipeline.AssetTypeStarRocksQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key", Keys: []string{"city"}},
		Columns:         []pipeline.Column{{Name: "id", Type: "INT"}, {Name: "city", Type: "VARCHAR(20)"}, {Name: "d", Type: "DATE"}},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off},
	}
	ctx := byname.WithCache(context.Background(), byname.NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"city", "id", "d"}, nil
	}))
	check := func(query string) string {
		var out bytes.Buffer
		_, err := byname.Check(ctx, &out, byname.Upstreams{}, "sr", asset, func(context.Context) (string, error) { return query, nil })
		require.NoError(t, err)
		return out.String()
	}
	assert.Empty(t, check("SELECT 2 AS id, 'Oslo' AS city, DATE '2026-01-02' AS d"), "declared order: no warning")
	assert.Contains(t, check("SELECT 'Oslo' AS city, 2 AS id, DATE '2026-01-02' AS d"), `"city" is written into "id"`)

	plain := *asset
	plain.StarRocks = pipeline.StarRocksConfig{}
	asset = &plain
	assert.Contains(t, check("SELECT 2 AS id, 'Oslo' AS city, DATE '2026-01-02' AS d"), `"id" is written into "city"`, "a table from the query: its own order")
}

// An upstream built from declared columns holds those names (keys first), whatever its query calls them.
func TestStarOverTypedUpstreamReadsDeclaredColumns(t *testing.T) {
	t.Parallel()
	up := &pipeline.Asset{
		Name: "ds.up", Type: pipeline.AssetTypeStarRocksQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
		StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key", Keys: []string{"city"}},
		Columns:         []pipeline.Column{{Name: "id", Type: "INT"}, {Name: "city", Type: "VARCHAR(20)"}},
	}
	u := byname.Upstreams{
		Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{up}},
		Render: func(context.Context, *pipeline.Asset) (string, error) {
			return "SELECT 1 AS source_id, 'Rome' AS city", nil
		},
	}
	names, err := u.Columns(context.Background(), nil, "SELECT * FROM ds.up", "starrocks")
	require.NoError(t, err)
	assert.Equal(t, []string{"city", "id"}, names)

	plain := *up
	plain.StarRocks = pipeline.StarRocksConfig{}
	u.Pipeline = &pipeline.Pipeline{Assets: []*pipeline.Asset{&plain}}
	names, err = u.Columns(context.Background(), nil, "SELECT * FROM ds.up", "starrocks")
	require.NoError(t, err)
	assert.Equal(t, []string{"source_id", "city"}, names, "a table built from the query keeps its names")

	mv := *up
	mv.Materialization = pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView}
	mv.StarRocks = pipeline.StarRocksConfig{DistributedBy: []string{"city"}}
	u.Pipeline = &pipeline.Pipeline{Assets: []*pipeline.Asset{&mv}}
	names, err = u.Columns(context.Background(), nil, "SELECT * FROM ds.up", "starrocks")
	require.NoError(t, err)
	assert.Equal(t, []string{"source_id", "city"}, names, "a materialized view is built from its query")
}
