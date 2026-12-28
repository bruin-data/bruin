package byname

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func duckAsset(name string, strategy pipeline.MaterializationStrategy, query string) *pipeline.Asset {
	return &pipeline.Asset{
		Name:            name,
		Type:            pipeline.AssetTypeDuckDBQuery,
		Connection:      "duck",
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
		ExecutableFile:  pipeline.ExecutableFile{Content: query},
	}
}

func fetchedTables(t *testing.T, f *countingFetcher, want int) []string {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.calls) == want
	}, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // nothing else arrives
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.calls))
	for k := range f.calls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestAppliesTo(t *testing.T) {
	t.Parallel()
	asset := func(typ pipeline.AssetType, mat pipeline.MaterializationType, strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{Type: typ, Materialization: pipeline.Materialization{Type: mat, Strategy: strategy}}
	}
	table := pipeline.MaterializationTypeTable
	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  bool
	}{
		{"append", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyAppend), true},
		{"delete+insert", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyDeleteInsert), true},
		{"truncate+insert", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyTruncateInsert), true},
		{"time_interval", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyTimeInterval), true},
		{"merge matches by name", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyMerge), false},
		{"clickhouse merge inserts by position", asset(pipeline.AssetTypeClickHouse, table, pipeline.MaterializationStrategyMerge), true},
		{"fabric merge is its delete+insert, by position", asset(pipeline.AssetTypeFabricQuery, table, pipeline.MaterializationStrategyMerge), true},
		{"sql server merge matches by name", asset(pipeline.AssetTypeMsSQLQuery, table, pipeline.MaterializationStrategyMerge), false},
		{"starrocks merge inserts by position", asset(pipeline.AssetTypeStarRocksQuery, table, pipeline.MaterializationStrategyMerge), true},
		{"doris merge matches by name", asset(pipeline.AssetTypeDorisQuery, table, pipeline.MaterializationStrategyMerge), false},
		{"doris truncate+insert swaps in a new table", asset(pipeline.AssetTypeDorisQuery, table, pipeline.MaterializationStrategyTruncateInsert), false},
		{"doris append", asset(pipeline.AssetTypeDorisQuery, table, pipeline.MaterializationStrategyAppend), true},
		{"starrocks truncate+insert overwrites by position", asset(pipeline.AssetTypeStarRocksQuery, table, pipeline.MaterializationStrategyTruncateInsert), true},
		{"scd2", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategySCD2ByColumn), false},
		{"create+replace", asset(pipeline.AssetTypeDuckDBQuery, table, pipeline.MaterializationStrategyCreateReplace), false},
		{"view", asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationTypeView, ""), false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, AppliesTo(tt.asset))
		})
	}
}

func TestPrefetch(t *testing.T) {
	t.Parallel()
	assets := []*pipeline.Asset{
		duckAsset("ds.named", pipeline.MaterializationStrategyAppend, "SELECT id, city FROM raw.src"),
		duckAsset("ds.star", pipeline.MaterializationStrategyDeleteInsert, "SELECT * FROM raw.events"),
		duckAsset("ds.counts", pipeline.MaterializationStrategyTimeInterval, "SELECT count(*) AS n FROM raw.x"),
		duckAsset("ds.replaced", pipeline.MaterializationStrategyCreateReplace, "SELECT 1 AS id"),
		{Name: "ds.view", Type: pipeline.AssetTypeDuckDBQuery, Connection: "duck", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}},
		{Name: "ds.bq", Type: pipeline.AssetTypeBigqueryQuery, Connection: "bq", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
		{Name: "ds.sf", Type: pipeline.AssetTypeSnowflakeQuery, Connection: "sf", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
		{Name: "ds.ch", Type: pipeline.AssetTypeClickHouse, Connection: "ch", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
		{Name: "ds.pg", Type: pipeline.AssetTypePostgresQuery, Connection: "pg", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
		{Name: "ds.md", Type: pipeline.AssetTypeMotherduckQuery, Connection: "md", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
	}
	p := &pipeline.Pipeline{Assets: assets}

	f := newFetcher()
	Prefetch(context.Background(), NewCache(f.fetch), p, assets)
	assert.Equal(t, []string{"bq/ds.bq", "ch/ds.ch", "duck/ds.counts", "duck/ds.named", "duck/ds.star", "pg/ds.pg", "sf/ds.sf"}, fetchedTables(t, f, 7),
		"only the destinations of the switching assets (not MotherDuck yet); not the tables behind a *")
}

func TestPrefetchReadsWithTheAssetContext(t *testing.T) {
	t.Parallel()
	type assetKey struct{}
	assets := []*pipeline.Asset{
		duckAsset("ds.a", pipeline.MaterializationStrategyAppend, "SELECT id FROM raw.src"),
		duckAsset("ds.b", pipeline.MaterializationStrategyAppend, "SELECT id FROM raw.src"),
	}
	got := make(chan string, len(assets))
	c := NewCache(func(ctx context.Context, connection, table string) ([]string, error) {
		got <- table + "=" + ctx.Value(assetKey{}).(string)
		return nil, nil
	})
	c.AssetContext = func(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset) context.Context {
		return context.WithValue(ctx, assetKey{}, a.Name)
	}

	Prefetch(context.Background(), c, &pipeline.Pipeline{Assets: assets}, assets)
	reads := []string{<-got, <-got}
	sort.Strings(reads)
	assert.Equal(t, []string{"ds.a=ds.a", "ds.b=ds.b"}, reads, "each table is read with its own asset's context")
}

func TestPrefetchDevRunReadsThePrefixedTable(t *testing.T) {
	t.Parallel()
	a := duckAsset("ds.cities", pipeline.MaterializationStrategyAppend, "SELECT * FROM raw.src")
	a.PrefixName(pipeline.NamePrefix{Schema: "dev_"})
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{a}}
	ctx := context.WithValue(context.Background(), config.EnvironmentContextKey, &config.Environment{SchemaPrefix: "dev_"})

	f := newFetcher()
	Prefetch(ctx, NewCache(f.fetch), p, p.Assets)
	assert.Equal(t, []string{"duck/dev_ds.cities"}, fetchedTables(t, f, 1))
}

func TestPrefetchSkipsFullRefresh(t *testing.T) {
	t.Parallel()
	assets := []*pipeline.Asset{duckAsset("ds.a", pipeline.MaterializationStrategyAppend, "SELECT * FROM raw.src")}
	ctx := context.WithValue(context.Background(), pipeline.RunConfigFullRefresh, true)
	f := newFetcher()
	Prefetch(ctx, NewCache(f.fetch), &pipeline.Pipeline{Assets: assets}, assets)
	time.Sleep(20 * time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Empty(t, f.calls)
	Prefetch(ctx, nil, &pipeline.Pipeline{Assets: assets}, assets)
}

func TestPrefetchSchemaEvolutionReadsEveryTableStrategy(t *testing.T) {
	t.Parallel()
	on := func(a *pipeline.Asset) *pipeline.Asset {
		enabled := true
		a.Materialization.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: &enabled}
		return a
	}
	bq := func(name string, strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{Name: name, Type: pipeline.AssetTypeBigqueryQuery, Connection: "bq", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy}}
	}
	assets := []*pipeline.Asset{
		on(bq("ds.merge", pipeline.MaterializationStrategyMerge)),
		on(bq("ds.scd2", pipeline.MaterializationStrategySCD2ByColumn)),
		on(bq("ds.append", pipeline.MaterializationStrategyAppend)),
		on(bq("ds.replaced", pipeline.MaterializationStrategyCreateReplace)),
		on(&pipeline.Asset{Name: "ds.view", Type: pipeline.AssetTypeBigqueryQuery, Connection: "bq", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}}),
		on(&pipeline.Asset{Name: "ds.swapped", Type: pipeline.AssetTypeDorisQuery, Connection: "doris", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTruncateInsert}}),
		bq("ds.merge_off", pipeline.MaterializationStrategyMerge),
		bq("ds.scd2_off", pipeline.MaterializationStrategySCD2ByTime),
	}
	f := newFetcher()
	Prefetch(context.Background(), NewCache(f.fetch), &pipeline.Pipeline{Assets: assets}, assets)
	assert.Equal(t, []string{"bq/ds.append", "bq/ds.merge", "bq/ds.scd2"}, fetchedTables(t, f, 3),
		"with schema evolution on, merge and SCD2 too; off stays as today")
}

func TestEvolving(t *testing.T) {
	t.Parallel()
	enabled, disabled := true, false
	merge := func(se *pipeline.SchemaEvolution) *pipeline.Asset {
		return &pipeline.Asset{Type: pipeline.AssetTypeBigqueryQuery, Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: se}}
	}
	ctx := context.Background()
	assert.True(t, Evolving(ctx, merge(&pipeline.SchemaEvolution{Enabled: &enabled})))
	assert.False(t, Evolving(ctx, merge(&pipeline.SchemaEvolution{Enabled: &disabled})))
	assert.False(t, Evolving(ctx, merge(nil)))
	assert.False(t, Evolving(ctx, nil))
	assert.False(t, Evolving(context.WithValue(ctx, pipeline.RunConfigFullRefresh, true), merge(&pipeline.SchemaEvolution{Enabled: &enabled})), "a full refresh recreates the table")
}
