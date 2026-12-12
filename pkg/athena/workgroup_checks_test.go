package athena

import (
	"context"
	"strings"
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

// relationCheckingClient reports whether a table exists, and only finds it missing in the
// workgroups listed in missingIn.
type relationCheckingClient struct {
	*workgroupRecordingClient
	workgroup string
	missingIn map[string]bool
}

func (c *relationCheckingClient) ForWorkgroup(workgroup string) Client {
	return &relationCheckingClient{workgroupRecordingClient: newWorkgroupRecordingClient(), workgroup: workgroup, missingIn: c.missingIn}
}

func (c *relationCheckingClient) RelationExists(context.Context, string) (bool, error) {
	return !c.missingIn[c.workgroup], nil
}

type recordingOperator struct {
	assets []*pipeline.Asset
}

func (o *recordingOperator) Run(_ context.Context, ti scheduler.TaskInstance) error {
	o.assets = append(o.assets, ti.GetAsset())
	return nil
}

func TestAthenaAutocreateChecksTableInAssetWorkgroup(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		workgroup     string
		wantFirstRun  bool
		missingInWork map[string]bool
	}{
		// The table is only reported missing by the asset's workgroup, so a lookup through the
		// connection's own workgroup would keep the incremental load.
		"asset workgroup":      {workgroup: "heavy_wg", wantFirstRun: true, missingInWork: map[string]bool{"heavy_wg": true}},
		"connection workgroup": {workgroup: "", wantFirstRun: false, missingInWork: map[string]bool{"heavy_wg": true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inner := &recordingOperator{}
			conn := &relationCheckingClient{workgroupRecordingClient: newWorkgroupRecordingClient(), missingIn: tc.missingInWork}
			op := WrapAutocreate(inner, staticConnectionGetter{"athena-conn": conn})

			instance := athenaCheckAssetInstance(tc.workgroup)
			instance.Asset.Name = "analytics.autocreate_" + strings.ReplaceAll(name, " ", "_")
			instance.Asset.Materialization = pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyAppend,
			}
			require.NoError(t, op.Run(t.Context(), instance))
			require.Len(t, inner.assets, 1)
			assert.Equal(t, tc.wantFirstRun, inner.assets[0].IsFirstRun())
		})
	}
}

type recordingDevEnv struct {
	modifyCalls int
	withConn    []any
}

func (d *recordingDevEnv) Modify(_ context.Context, _ *pipeline.Pipeline, _ *pipeline.Asset, q *query.Query) (*query.Query, error) {
	d.modifyCalls++
	return q, nil
}

func (d *recordingDevEnv) ModifyWithConnection(_ context.Context, _ *pipeline.Pipeline, _ *pipeline.Asset, conn any, q *query.Query) (*query.Query, error) {
	d.withConn = append(d.withConn, conn)
	return q, nil
}

func (d *recordingDevEnv) RegisterAssetForSchemaCache(context.Context, *pipeline.Pipeline, *pipeline.Asset, *query.Query) error {
	return nil
}

func TestAthenaDevEnvUsesAssetWorkgroupClient(t *testing.T) {
	t.Parallel()

	base := newWorkgroupRecordingClient()
	wgClient := base.ForWorkgroup("heavy_wg")

	withWorkgroup := &recordingDevEnv{}
	op := BasicOperator{devEnv: withWorkgroup}
	asset := athenaCheckAssetInstance("heavy_wg").Asset
	_, err := op.modifyForDevEnv(t.Context(), &pipeline.Pipeline{}, asset, wgClient, &query.Query{Query: "SELECT 1"})
	require.NoError(t, err)
	assert.Equal(t, 0, withWorkgroup.modifyCalls)
	require.Len(t, withWorkgroup.withConn, 1)
	assert.Same(t, wgClient, withWorkgroup.withConn[0])

	withoutWorkgroup := &recordingDevEnv{}
	op = BasicOperator{devEnv: withoutWorkgroup}
	_, err = op.modifyForDevEnv(t.Context(), &pipeline.Pipeline{}, athenaCheckAssetInstance("").Asset, base, &query.Query{Query: "SELECT 1"})
	require.NoError(t, err)
	assert.Equal(t, 1, withoutWorkgroup.modifyCalls)
	assert.Empty(t, withoutWorkgroup.withConn)
}
