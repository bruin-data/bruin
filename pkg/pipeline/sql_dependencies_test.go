package pipeline

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFormatKeepsDeclarationForImplicitUpstream(t *testing.T) {
	t.Parallel()
	a := Asset{Upstreams: []Upstream{
		{Type: "asset", Value: "raw", Implicit: true},
		{Type: "asset", Value: "raw", Mode: UpstreamModeSymbolic},
	}}
	content, err := a.FormatContent()
	require.NoError(t, err)
	require.YAMLEq(t, "depends: [{asset: raw, mode: symbolic}]", string(content))
}

func TestPatchClearingUpstreams(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		initial   []Upstream
		body      string
		wantEmpty bool
	}{
		{"clear last declaration", []Upstream{{Type: "asset", Value: "raw"}}, `{"description":"edited","upstreams":[]}`, true},
		{"preserve omission on editor round trip", nil, `{"description":"edited","upstreams":[]}`, false},
		{"opt out alongside another edit", nil, `{"description":"edited","upstreams":[],"explicit_empty_depends":true}`, true},
		{"explicit opt out", nil, `{"upstreams":[]}`, true},
		{"resume inference", []Upstream{{Type: "asset", Value: "raw"}}, `{"upstreams":null}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := Asset{Upstreams: tc.initial}
			require.NoError(t, a.ApplyJSONPatch([]byte(tc.body)))
			data, err := a.FormatContent()
			require.NoError(t, err)
			require.Equal(t, tc.wantEmpty, strings.Contains(string(data), "depends: []"))
		})
	}
}

func TestUpstreamsOnlyPatchDeclaresSentImplicitEntries(t *testing.T) {
	t.Parallel()
	inferred := []Upstream{
		{Type: "asset", Value: "raw.orders", Mode: UpstreamModeFull, Columns: []DependsColumn{}, Implicit: true},
		{Type: "asset", Value: "raw.customers", Mode: UpstreamModeFull, Columns: []DependsColumn{}, Implicit: true},
	}
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"resend inferred list", `{"upstreams":[{"type":"asset","value":"raw.orders","columns":[],"mode":"full","implicit":true},{"type":"asset","value":"raw.customers","columns":[],"mode":"full","implicit":true}]}`, "depends: [raw.orders, raw.customers]"},
		{"drop one inferred edge", `{"upstreams":[{"type":"asset","value":"raw.orders","columns":[],"mode":"full","implicit":true}]}`, "depends: [raw.orders]"},
		{"add an edge", `{"upstreams":[{"type":"asset","value":"raw.orders","columns":[],"mode":"full","implicit":true},{"type":"asset","value":"raw.items","columns":[],"mode":"full"}]}`, "depends: [raw.orders, raw.items]"},
		{"full payload keeps inference", `{"description":"edited","upstreams":[{"type":"asset","value":"raw.orders","columns":[],"mode":"full","implicit":true}]}`, "description: edited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := Asset{Upstreams: slices.Clone(inferred)}
			require.NoError(t, a.ApplyJSONPatch([]byte(tc.body)))
			data, err := a.FormatContent()
			require.NoError(t, err)
			require.YAMLEq(t, tc.want, string(data))
		})
	}
}

func TestInferSQLDependenciesHandlesPreExistingDeclaredCycles(t *testing.T) {
	t.Parallel()
	raw := &Asset{Name: "raw", Type: AssetTypeEmpty}
	view := &Asset{
		Name:           "control_view",
		Type:           AssetTypeDuckDBQuery,
		ExecutableFile: ExecutableFile{Path: "control_view.sql", Content: "SELECT * FROM raw JOIN cyc_b ON true"},
	}
	cycA := &Asset{
		Name:      "cyc_a",
		Type:      AssetTypeEmpty,
		Upstreams: []Upstream{{Type: selectorAssetDependencyType, Value: "control_view"}, {Type: selectorAssetDependencyType, Value: "cyc_b"}},
	}
	cycB := &Asset{
		Name:      "cyc_b",
		Type:      AssetTypeEmpty,
		Upstreams: []Upstream{{Type: selectorAssetDependencyType, Value: "cyc_a"}},
	}
	p := &Pipeline{Assets: []*Asset{raw, view, cycA, cycB}}
	(&Builder{}).InferSQLDependencies(context.Background(), p)
	require.Len(t, view.Upstreams, 1)
	require.Equal(t, "raw", view.Upstreams[0].Value)
	require.True(t, view.Upstreams[0].Implicit)
}

func TestInferSQLDependenciesIncludesCustomCheckTables(t *testing.T) {
	t.Parallel()
	report := &Asset{
		Name:           "mart.report",
		Type:           AssetTypeDuckDBQuery,
		ExecutableFile: ExecutableFile{Path: "report.sql", Content: "SELECT * FROM raw.events"},
		CustomChecks: []CustomCheck{
			{Name: "orders_match", Query: "SELECT count(*) FROM mart.report r LEFT JOIN raw.orders o ON r.id = o.id WHERE o.id IS NULL"},
			{Name: "templated", Query: "SELECT count(*) FROM {{ missing_macro() }}"},
			{Name: "broken", Query: "SELECT 'unterminated"},
		},
	}
	p := &Pipeline{Assets: []*Asset{report, {Name: "raw.events"}, {Name: "raw.orders"}}}
	(&Builder{}).InferSQLDependencies(context.Background(), p)
	require.Equal(t, []string{"raw.events", "raw.orders"}, []string{report.Upstreams[0].Value, report.Upstreams[1].Value})
	require.Len(t, report.Upstreams, 2)
}

func TestApplyJSONPatchWithPipelineContext(t *testing.T) {
	t.Parallel()
	gate := Upstream{Type: "uri", Value: "other/gate", Mode: UpstreamModeFull}
	rawOrders := Upstream{Type: "asset", Value: "raw.orders", Mode: UpstreamModeFull}
	rawCustomers := Upstream{Type: "asset", Value: "raw.customers", Mode: UpstreamModeFull}
	ctx := JSONPatchContext{
		DefaultUpstreams:  []Upstream{gate},
		InferredUpstreams: []Upstream{rawOrders, rawCustomers},
		HasInferredSet:    true,
	}

	tests := []struct {
		name    string
		initial []Upstream
		body    string
		want    string
	}{
		{
			name: "upstreams-only add skips pipeline default",
			body: `{"upstreams":[{"type":"uri","value":"other/gate","mode":"full","implicit":true},{"type":"asset","value":"raw.orders","mode":"full","implicit":true},{"type":"asset","value":"raw.items","mode":"full"}]}`,
			want: "depends: [raw.orders, raw.items]",
		},
		{
			name: "upstreams-only removing non-defaults writes empty depends without default",
			body: `{"upstreams":[{"type":"uri","value":"other/gate","mode":"full"}]}`,
			want: "depends: []",
		},
		{
			name: "upstreams-only overriding default mode persists override",
			body: `{"upstreams":[{"type":"uri","value":"other/gate","mode":"symbolic"}]}`,
			want: "depends: [{uri: other/gate, mode: symbolic}]",
		},
		{
			name:    "multi-field renaming inherited URI with existing declaration",
			initial: []Upstream{rawOrders},
			body:    `{"description":"edited","upstreams":[{"type":"asset","value":"raw.orders"},{"type":"uri","value":"other/new_gate","mode":"full","implicit":true}]}`,
			want:    "description: edited\ndepends: [raw.orders, {uri: other/new_gate}]",
		},
		{
			name:    "multi-field overriding inherited mode with existing declaration",
			initial: []Upstream{rawOrders},
			body:    `{"description":"edited","upstreams":[{"type":"asset","value":"raw.orders","mode":"full"},{"type":"uri","value":"other/gate","mode":"symbolic","implicit":true}]}`,
			want:    "description: edited\ndepends: [raw.orders, {uri: other/gate, mode: symbolic}]",
		},
		{
			name:    "existing explicit declaration matching default is preserved",
			initial: []Upstream{gate},
			body:    `{"upstreams":[{"type":"uri","value":"other/gate","mode":"full"}]}`,
			want:    "depends: [{uri: other/gate}]",
		},
		{
			name: "multi-field round trip with implicit stripped preserves omission",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full","columns":[]},{"type":"asset","value":"raw.customers","mode":"full","columns":[]},{"type":"asset","value":"raw.orders","mode":"full","columns":[]}]}`,
			want: "description: edited",
		},
		{
			name: "multi-field add with implicit stripped keeps inferred and skips default",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full"},{"type":"asset","value":"raw.orders","mode":"full"},{"type":"asset","value":"raw.items","mode":"full"}]}`,
			want: "description: edited\ndepends: [raw.orders, raw.items]",
		},
		{
			name: "multi-field add with implicit kept promotes non-default inferred and skips default",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full","implicit":true},{"type":"asset","value":"raw.orders","mode":"full","implicit":true},{"type":"asset","value":"raw.items","mode":"full"}]}`,
			want: "description: edited\ndepends: [raw.orders, raw.items]",
		},
		{
			name: "multi-field dropping one inferred edge with implicit stripped persists remaining",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full"},{"type":"asset","value":"raw.orders","mode":"full"}]}`,
			want: "description: edited\ndepends: [raw.orders]",
		},
		{
			name: "multi-field dropping one inferred edge with implicit kept persists remaining",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full","implicit":true},{"type":"asset","value":"raw.orders","mode":"full","implicit":true}]}`,
			want: "description: edited\ndepends: [raw.orders]",
		},
		{
			name: "multi-field clearing all inferred edges leaves default out and writes empty depends",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full"}]}`,
			want: "description: edited\ndepends: []",
		},
		{
			name: "explicit_empty_depends still skips pipeline default",
			body: `{"description":"edited","upstreams":[{"type":"uri","value":"other/gate","mode":"full"}],"explicit_empty_depends":true}`,
			want: "description: edited\ndepends: []",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := Asset{Upstreams: slices.Clone(tc.initial)}
			require.NoError(t, a.ApplyJSONPatch([]byte(tc.body), ctx))
			data, err := a.FormatContent()
			require.NoError(t, err)
			require.YAMLEq(t, tc.want, string(data))
		})
	}
}

func TestStronglyConnectedComponents(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // Reproducible test input.
	for range 300 {
		nodes := 1 + rng.IntN(9)
		graph := map[string][]string{}
		reach := make([][]bool, nodes)
		for i := range reach {
			reach[i] = make([]bool, nodes)
			reach[i][i] = true
		}
		for range rng.IntN(2 * nodes) {
			from, to := rng.IntN(nodes), rng.IntN(nodes)
			graph[strconv.Itoa(from)] = append(graph[strconv.Itoa(from)], strconv.Itoa(to))
			reach[from][to] = true
		}
		for k := range nodes {
			for i := range nodes {
				for j := range nodes {
					reach[i][j] = reach[i][j] || reach[i][k] && reach[k][j]
				}
			}
		}
		component := stronglyConnectedComponents(graph)
		for i := range nodes {
			for j := range nodes {
				a, b := component[strconv.Itoa(i)], component[strconv.Itoa(j)]
				if a != 0 && b != 0 {
					require.Equal(t, reach[i][j] && reach[j][i], a == b, "%v: %d %d", graph, i, j)
				}
			}
		}
	}
}
