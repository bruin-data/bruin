// Package byname holds the shared parts of inserting by column name instead of by position.
package byname

import (
	"context"

	"github.com/bruin-data/bruin/pkg/pipeline"
)

// AppliesTo reports whether the asset inserts into its existing table by position: every strategy that
// loads an existing table, except SCD2 and merge, which match columns by name; ClickHouse merge inserts by position.
// mergeInserts are the platforms whose merge is a positional INSERT (an upsert), not a MERGE that matches by name.
var mergeInserts = map[pipeline.AssetType]bool{
	pipeline.AssetTypeClickHouse:        true,
	pipeline.AssetTypeStarRocksQuery:    true,
	pipeline.AssetTypeFabricQuery:       true, // Fabric's merge is a delete+insert
	pipeline.AssetTypeFabricQueryLegacy: true,
}

func AppliesTo(asset *pipeline.Asset) bool {
	if asset == nil {
		return false
	}
	m := asset.Materialization
	merge := m.Strategy == pipeline.MaterializationStrategyMerge
	// Doris truncate+insert swaps in a table built from the query, so it inserts nothing into the existing one
	swaps := asset.Type == pipeline.AssetTypeDorisQuery && m.Strategy == pipeline.MaterializationStrategyTruncateInsert
	return m.LoadsExistingTable() && !m.IsSCD2() && !swaps && (!merge || mergeInserts[asset.Type])
}

// types are the asset types that switch: the run prefetches their destinations and their builders insert
// by column name. Each platform's PR adds its own.
var types = map[pipeline.AssetType]bool{
	pipeline.AssetTypeDuckDBQuery:       true,
	pipeline.AssetTypeBigqueryQuery:     true,
	pipeline.AssetTypeSnowflakeQuery:    true,
	pipeline.AssetTypeClickHouse:        true,
	pipeline.AssetTypePostgresQuery:     true,
	pipeline.AssetTypeRedshiftQuery:     true,
	pipeline.AssetTypeMsSQLQuery:        true,
	pipeline.AssetTypeSynapseQuery:      true,
	pipeline.AssetTypeFabricQuery:       true,
	pipeline.AssetTypeFabricQueryLegacy: true,
	pipeline.AssetTypeOracleQuery:       true,
	pipeline.AssetTypeAthenaQuery:       true,
	pipeline.AssetTypeDatabricksQuery:   true,
	pipeline.AssetTypeTrinoQuery:        true,
	pipeline.AssetTypeDremioQuery:       true,
	pipeline.AssetTypeVerticaQuery:      true,
	pipeline.AssetTypeSparkQuery:        true,
	pipeline.AssetTypeSailQuery:         true,
	pipeline.AssetTypeStarRocksQuery:    true,
	pipeline.AssetTypeDorisQuery:        true,
	pipeline.AssetTypeMySQLQuery:        true,
}

// Switches reports whether assets of this type insert by column name when the flag is on.
func Switches(t pipeline.AssetType) bool {
	return types[t]
}

// Switching reports whether the run reads the asset's table: it inserts by position and it is not a
// full refresh (the table is recreated from the query then). In a dev run the asset's name is already prefixed.
func Switching(ctx context.Context, a *pipeline.Asset) bool {
	fullRefresh, _ := ctx.Value(pipeline.RunConfigFullRefresh).(bool)
	return AppliesTo(a) && !a.FullRefreshEnabled(fullRefresh)
}

// Evolving reports whether the run reads the table of an asset with schema evolution on: every strategy
// that loads the existing table, merge and SCD2 included, as new columns are added to it.
func Evolving(ctx context.Context, a *pipeline.Asset) bool {
	if a == nil || !a.Materialization.SchemaEvolution.IsEnabled() {
		return false
	}
	fullRefresh, _ := ctx.Value(pipeline.RunConfigFullRefresh).(bool)
	m := a.Materialization
	// Doris truncate+insert swaps in a table built from the query, so there is nothing to alter
	swaps := a.Type == pipeline.AssetTypeDorisQuery && m.Strategy == pipeline.MaterializationStrategyTruncateInsert
	return m.LoadsExistingTable() && !swaps && !a.FullRefreshEnabled(fullRefresh)
}

// Prefetch starts reading, all at once, the destination table of every switching asset, or of every
// evolving one when schema evolution is on. It does not wait; tables behind a `*` are read when their asset runs.
func Prefetch(ctx context.Context, c *Cache, p *pipeline.Pipeline, assets []*pipeline.Asset) {
	if c == nil || p == nil {
		return
	}
	for _, a := range assets {
		reads := Switching(ctx, a)
		if a.Materialization.SchemaEvolution.IsEnabled() {
			reads = Evolving(ctx, a)
		}
		if !types[a.Type] || !reads {
			continue
		}
		conn, err := p.GetConnectionNameForAsset(a)
		if err != nil {
			continue
		}
		assetCtx := ctx
		if c.AssetContext != nil {
			assetCtx = c.AssetContext(ctx, p, a)
		}
		if a.Materialization.SchemaEvolution.IsEnabled() {
			c.prefetchFull(assetCtx, conn, a.Name)
			continue
		}
		c.Prefetch(assetCtx, conn, []string{a.Name})
	}
}
