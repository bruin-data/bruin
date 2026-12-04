package athena

import (
	"context"
	"sync"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// workgroupRecordingClient records the queries it runs and hands out per-workgroup children.
type workgroupRecordingClient struct {
	mu       sync.Mutex
	queries  []string
	children map[string]*workgroupRecordingClient
}

func newWorkgroupRecordingClient() *workgroupRecordingClient {
	return &workgroupRecordingClient{children: map[string]*workgroupRecordingClient{}}
}

func (c *workgroupRecordingClient) ForWorkgroup(workgroup string) Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	child, ok := c.children[workgroup]
	if !ok {
		child = newWorkgroupRecordingClient()
		c.children[workgroup] = child
	}
	return child
}

func (c *workgroupRecordingClient) record(q string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, q)
}

func (c *workgroupRecordingClient) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.queries...)
}

func (c *workgroupRecordingClient) RunQueryWithoutResult(_ context.Context, q *query.Query) error {
	c.record(q.Query)
	return nil
}

func (c *workgroupRecordingClient) Select(_ context.Context, q *query.Query) ([][]interface{}, error) {
	c.record(q.Query)
	return [][]interface{}{{0}}, nil
}

func (c *workgroupRecordingClient) SelectWithSchema(_ context.Context, q *query.Query) (*query.QueryResult, error) {
	c.record(q.Query)
	return &query.QueryResult{}, nil
}

func (c *workgroupRecordingClient) GetResultsLocation() string { return "s3://bucket/results" }

func (c *workgroupRecordingClient) Ping(context.Context) error { return nil }

type staticConnectionGetter map[string]any

func (g staticConnectionGetter) GetConnection(name string) any { return g[name] }

func athenaCheckAssetInstance(workgroup string) *scheduler.AssetInstance {
	return &scheduler.AssetInstance{
		Asset: &pipeline.Asset{
			Name:       "analytics.orders",
			Type:       pipeline.AssetTypeAthenaQuery,
			Connection: "athena-conn",
			Athena:     pipeline.AthenaConfig{Workgroup: workgroup},
		},
		Pipeline: &pipeline.Pipeline{Name: "p"},
	}
}

func TestAthenaChecksRunInAssetWorkgroup(t *testing.T) {
	t.Parallel()

	runColumnCheck := func(t *testing.T, base *workgroupRecordingClient, workgroup string) {
		t.Helper()
		op := NewColumnCheckOperator(staticConnectionGetter{"athena-conn": base})
		err := op.Run(t.Context(), &scheduler.ColumnCheckInstance{
			AssetInstance: athenaCheckAssetInstance(workgroup),
			Column:        &pipeline.Column{Name: "id"},
			Check:         &pipeline.ColumnCheck{Name: "not_null"},
		})
		require.NoError(t, err)
	}

	runCustomCheck := func(t *testing.T, base *workgroupRecordingClient, workgroup string) {
		t.Helper()
		op := NewCustomCheckOperator(staticConnectionGetter{"athena-conn": base}, nil)
		err := op.Run(t.Context(), &scheduler.CustomCheckInstance{
			AssetInstance: athenaCheckAssetInstance(workgroup),
			Check: &pipeline.CustomCheck{
				Name:  "row_count",
				Query: "SELECT 0",
			},
		})
		require.NoError(t, err)
	}

	for name, run := range map[string]func(*testing.T, *workgroupRecordingClient, string){
		"column check": runColumnCheck,
		"custom check": runCustomCheck,
	} {
		t.Run(name+" uses asset workgroup", func(t *testing.T) {
			t.Parallel()
			base := newWorkgroupRecordingClient()
			run(t, base, "heavy_wg")
			assert.Empty(t, base.recorded())
			require.Contains(t, base.children, "heavy_wg")
			assert.Len(t, base.children["heavy_wg"].recorded(), 1)
		})

		t.Run(name+" uses connection workgroup without override", func(t *testing.T) {
			t.Parallel()
			base := newWorkgroupRecordingClient()
			run(t, base, "")
			assert.Len(t, base.recorded(), 1)
			assert.Empty(t, base.children)
		})
	}
}
