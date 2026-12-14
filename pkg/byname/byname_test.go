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

func TestPrefetch(t *testing.T) {
	t.Parallel()
	assets := []*pipeline.Asset{
		duckAsset("ds.named", pipeline.MaterializationStrategyAppend, "SELECT id, city FROM raw.src"),
		duckAsset("ds.star", pipeline.MaterializationStrategyDeleteInsert, "SELECT * FROM raw.events"),
		duckAsset("ds.counts", pipeline.MaterializationStrategyTimeInterval, "SELECT count(*) AS n FROM raw.x"),
		duckAsset("ds.replaced", pipeline.MaterializationStrategyCreateReplace, "SELECT 1 AS id"),
		{Name: "ds.view", Type: pipeline.AssetTypeDuckDBQuery, Connection: "duck", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}},
		{Name: "ds.bq", Type: pipeline.AssetTypeBigqueryQuery, Connection: "bq", Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend}},
	}
	p := &pipeline.Pipeline{Assets: assets}

	f := newFetcher()
	Prefetch(context.Background(), NewCache(f.fetch), p, assets)
	assert.Equal(t, []string{"duck/ds.counts", "duck/ds.named", "duck/ds.star"}, fetchedTables(t, f, 3),
		"only the destinations of the switching DuckDB assets; not the tables behind a *")
}

func TestPrefetchDevRunReadsThePrefixedTable(t *testing.T) {
	t.Parallel()
	a := duckAsset("ds.cities", pipeline.MaterializationStrategyAppend, "SELECT * FROM raw.src")
	a.PrefixSchema("dev_")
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
