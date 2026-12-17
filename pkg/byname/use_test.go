package byname

import (
	"context"
	"sync"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spark keeps USE for the session: the query's one-part table names are read in that namespace.
func TestCheckReadsTablesInUseNamespace(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name: "lake.ds.t", Type: pipeline.AssetTypeSparkQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
	}
	tables := map[string][]string{
		"lake.ds.t":           {"id", "city", "day"},
		"lake.sales.events":   {"city", "id"},
		"lake.other.calendar": {"day"},
	}
	tests := []struct {
		name, query string
		want        []string
		wantErr     string
		read        []string
	}{
		{"one-part name read in the USE namespace", "USE lake.sales;\nSELECT * FROM events", []string{"city", "id"}, "", []string{"lake.ds.t", "lake.sales.events"}},
		{"the last USE wins; a two-part name is left alone", "USE lake.x;\nUSE SCHEMA lake.sales;\nSELECT e.*, c.* FROM events AS e CROSS JOIN other.calendar AS c", nil, "", nil},
		{"USE CATALOG: the namespace is unknown", "USE CATALOG lake;\nSELECT * FROM events", nil, "couldn't read the query's USE statement", nil},
		{"no USE: as before", "SELECT 1 AS id", []string{"id"}, "", []string{"lake.ds.t"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var read []string
			ctx := WithCache(context.Background(), NewCache(func(_ context.Context, _, table string) ([]string, error) {
				mu.Lock()
				defer mu.Unlock()
				read = append(read, table)
				return tables[table], nil
			}))
			names, err := Check(ctx, nil, Upstreams{}, "sp", asset, func(context.Context) (string, error) { return tt.query, nil })
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			if tt.want == nil {
				// other.calendar is not in USE's namespace: it is read as written, so the star can't be expanded
				require.Error(t, err)
				assert.Contains(t, read, "lake.sales.events")
				assert.Contains(t, read, "other.calendar")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, names)
			assert.ElementsMatch(t, tt.read, read)
		})
	}
}
