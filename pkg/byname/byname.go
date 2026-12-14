// Package byname holds the shared parts of inserting by column name instead of by position.
package byname

import (
	"context"

	"github.com/bruin-data/bruin/pkg/pipeline"
)

// AppliesTo reports whether the asset inserts into its existing table by position: every strategy that
// loads an existing table, except merge and SCD2, which already match columns by name.
func AppliesTo(asset *pipeline.Asset) bool {
	if asset == nil {
		return false
	}
	m := asset.Materialization
	return m.LoadsExistingTable() && m.Strategy != pipeline.MaterializationStrategyMerge && !m.IsSCD2()
}

// prefetchTypes are the asset types whose destinations the run prefetches.
var prefetchTypes = map[pipeline.AssetType]bool{
	pipeline.AssetTypeDuckDBQuery: true,
}

// Switching reports whether the run reads the asset's table: it inserts by position and it is not a
// full refresh (the table is recreated from the query then). In a dev run the asset's name is already prefixed.
func Switching(ctx context.Context, a *pipeline.Asset) bool {
	fullRefresh, _ := ctx.Value(pipeline.RunConfigFullRefresh).(bool)
	return AppliesTo(a) && !a.FullRefreshEnabled(fullRefresh)
}

// Prefetch starts reading, all at once, the destination table of every switching asset. It does not wait;
// tables behind a `*` are read when their asset runs.
func Prefetch(ctx context.Context, c *Cache, p *pipeline.Pipeline, assets []*pipeline.Asset) {
	if c == nil || p == nil {
		return
	}
	for _, a := range assets {
		if !prefetchTypes[a.Type] || !Switching(ctx, a) {
			continue
		}
		conn, err := p.GetConnectionNameForAsset(a)
		if err != nil {
			continue
		}
		c.Prefetch(ctx, conn, []string{a.Name})
	}
}
