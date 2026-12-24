package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// Exercise the same readers, mutators and template renderer as the CLI.
func sqlDependencyPipeline(t *testing.T, files map[string]string) (string, *pipeline.Builder) {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	for name, content := range files {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	}
	fs := afero.NewOsFs()
	return dir, pipeline.NewBuilder(builderConfig, pipeline.CreateTaskFromYamlDefinition(fs), pipeline.CreateTaskFromFileComments(fs), fs, nil, jinja.VariantRendererFactory)
}

func TestSQLDependencyInference(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":            "name: sql-deps\ndefault:\n  type: duckdb.sql\n",
		"assets/raw.asset.yml":    "name: Raw.Orders\ntype: empty\n",
		"assets/manual.asset.yml": "name: manual\ntype: empty\n",
		"assets/report.sql":       "/* @bruin\nname: Report\n@bruin */\nWITH orders AS (SELECT * FROM RAW.orders) SELECT * FROM orders UNION ALL SELECT * FROM raw.orders UNION ALL SELECT * FROM report UNION ALL SELECT * FROM elsewhere",
		"assets/chained.sql":      "-- @bruin.name: chained\nSELECT * FROM REPORT",
		"assets/explicit.sql":     "/* @bruin\nname: explicit\ndepends:\n  - asset: manual\n    mode: symbolic\n@bruin */\nSELECT * FROM report",
		"assets/line.sql":         "-- @bruin.name: line\n-- @bruin.depends: manual\nSELECT * FROM report",
		"assets/empty.sql":        "/* @bruin\nname: opted_out\ndepends: []\n@bruin */\nSELECT * FROM report",
		"assets/lineempty.sql":    "-- @bruin.name: line_empty\n-- @bruin.depends: []\nSELECT * FROM report",
		"assets/broken.sql":       "-- @bruin.name: broken\nSELECT * FROM",
		"assets/unrenderable.sql": "-- @bruin.name: unrenderable\nSELECT * FROM {{ missing_function() }}",
		"assets/script.py":        "# @bruin.name: script\nSELECT * FROM report",
	})
	load := func() *pipeline.Pipeline {
		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
		require.NoError(t, err)
		return pl
	}
	pl := load()
	parent := pl.GetAssetByName("Raw.Orders")
	report := pl.GetAssetByName("Report")
	require.Equal(t, []*pipeline.Asset{parent}, report.GetUpstream())
	require.Equal(t, []*pipeline.Asset{report}, parent.GetDownstream())
	require.Equal(t, []*pipeline.Asset{report, parent}, pl.GetAssetByName("chained").GetFullUpstream())
	for _, name := range []string{"explicit", "line"} {
		require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("manual")}, pl.GetAssetByName(name).GetUpstream())
	}
	require.Equal(t, pipeline.UpstreamModeSymbolic, pl.GetAssetByName("explicit").Upstreams[0].Mode)
	for _, name := range []string{"opted_out", "line_empty", "broken", "unrenderable", "script"} {
		require.Empty(t, pl.GetAssetByName(name).Upstreams, name)
	}
	instances := map[string]scheduler.TaskInstance{}
	for _, i := range scheduler.NewScheduler(nil, pl, "test").GetTaskInstances() {
		instances[i.GetHumanID()] = i
	}
	require.Equal(t, []scheduler.TaskInstance{instances["Raw.Orders"]}, instances["Report"].GetUpstream())
	require.Empty(t, instances["explicit"].GetUpstream())

	for _, name := range []string{"Report", "opted_out", "line_empty"} {
		a := pl.GetAssetByName(name)
		require.NoError(t, a.Persist(afero.NewOsFs(), pl))
		content, err := os.ReadFile(a.ExecutableFile.Path)
		require.NoError(t, err)
		if name == "Report" {
			require.NotContains(t, string(content), "depends:")
		} else {
			require.Contains(t, string(content), "depends: []")
		}
	}
	require.Empty(t, load().GetAssetByName("opted_out").Upstreams)
	editable, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate(), pipeline.WithoutSQLDependencyInference())
	require.NoError(t, err)
	fill := func(a *pipeline.Asset) error {
		p, err := sqlparser.NewSQLParserCached()
		require.NoError(t, err)
		return updateAssetDependencies(t.Context(), a, editable, p, jinja.NewRendererWithYesterday("test", "test"))
	}
	require.NoError(t, fill(editable.GetAssetByName("Report")))
	fileAsset, err := builder.CreateAssetFromFile(report.ExecutableFile.Path, nil)
	require.NoError(t, err)
	require.Len(t, fileAsset.Upstreams, 1)
	require.Equal(t, "Raw.Orders", fileAsset.Upstreams[0].Value)

	// `depends: []` also opts out of the used-tables warning and of fill-asset-dependencies.
	parser, err := sqlparser.NewSQLParserCached()
	require.NoError(t, err)
	rules, err := lint.GetRules(afero.NewOsFs(), nil, false, parser, false)
	require.NoError(t, err)
	var usedTables lint.Rule
	for _, rule := range rules {
		if rule.Name() == "sql-syntax" {
			usedTables = rule
		}
	}
	require.NotNil(t, usedTables)
	issues, err := usedTables.ValidateAsset(t.Context(), editable, editable.GetAssetByName("chained"))
	require.NoError(t, err)
	require.Len(t, issues, 1)
	result, err := lint.RunLintRulesOnPipeline(t.Context(), editable, []lint.Rule{usedTables}, parser)
	require.NoError(t, err)
	warnings := 0
	for rule, issues := range result.Issues {
		if rule.Name() == "used-tables" {
			warnings += len(issues)
		}
	}
	require.NotZero(t, warnings)
	for _, name := range []string{"opted_out", "line_empty"} {
		a := editable.GetAssetByName(name)
		issues, err := usedTables.ValidateAsset(t.Context(), editable, a)
		require.NoError(t, err)
		require.Empty(t, issues, name)
		before, err := os.ReadFile(a.ExecutableFile.Path)
		require.NoError(t, err)
		require.NoError(t, fill(a))
		after, err := os.ReadFile(a.ExecutableFile.Path)
		require.NoError(t, err)
		require.Equal(t, string(before), string(after), name)
		require.Empty(t, a.Upstreams, name)
	}
}

// The editor can submit the whole parse response's asset when saving a metadata edit.
func TestInternalParsePatchKeepsDependencyDeclarations(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":            "ref: refs/heads/main",
		"pipeline.yml":         "name: deps\ndefault:\n  type: duckdb.sql\n  depends: [{uri: other/gate}]",
		"assets/raw.sql":       "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/report.sql":    "-- @bruin.name: report\nSELECT id FROM raw",
		"assets/explicit.sql":  "-- @bruin.name: explicit\n-- @bruin.depends: raw\nSELECT id FROM raw",
		"assets/opted_out.sql": "-- @bruin.name: opted_out\n-- @bruin.depends: []\nSELECT id FROM raw",
	})
	for _, tc := range []struct { //nolint:paralleltest // Subtests share stdout.
		name        string
		wantDepends string
		wantEdges   int
	}{
		{"report", "", 2},
		{"explicit", "depends:\n  - raw", 2},
		{"opted_out", "depends: []", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, "assets", tc.name+".sql")
			out, err := captureStdout(t, func() error {
				return ParseAsset().Run(t.Context(), []string{"parse-asset", "--column-lineage", path})
			})
			require.NoError(t, err, out)
			var parsed struct {
				Asset map[string]json.RawMessage `json:"asset"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &parsed))
			var edges []pipeline.Upstream
			require.NoError(t, json.Unmarshal(parsed.Asset["upstreams"], &edges))
			require.Len(t, edges, tc.wantEdges)

			parsed.Asset["description"] = json.RawMessage(`"Edited in the UI"`)
			body, err := json.Marshal(parsed.Asset)
			require.NoError(t, err)
			require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", string(body), path}))
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Contains(t, string(content), "Edited in the UI")
			require.NotContains(t, string(content), "other/gate")
			if tc.wantDepends == "" {
				require.NotContains(t, string(content), "depends:")
			} else {
				require.Contains(t, string(content), tc.wantDepends)
			}
			pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
			require.NoError(t, err)
			reloaded := pl.GetAssetByName(tc.name).Upstreams
			require.Len(t, reloaded, len(edges))
			for i, dep := range reloaded {
				require.Equal(t, edges[i].Value, dep.Value)
				require.Equal(t, edges[i].Implicit, dep.Implicit)
			}
		})
	}
}

// Even if an editor strips `implicit` from parse-asset's upstreams, metadata saves
// must not persist pipeline defaults or unchanged SQL-inferred dependencies, and
// upstreams-only edits must not persist pipeline defaults either.
func TestInternalParsePatchStrippedImplicitAndUpstreamsOnly(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":            "ref: refs/heads/main",
		"pipeline.yml":         "name: deps\ndefault:\n  type: duckdb.sql\n  depends: [{uri: other/gate}]",
		"assets/raw.sql":       "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/extra.sql":     "-- @bruin.name: extra\nSELECT 1 AS id",
		"assets/report.sql":    "-- @bruin.name: report\nSELECT id FROM raw",
		"assets/explicit.sql":  "-- @bruin.name: explicit\n-- @bruin.depends: raw\nSELECT id FROM raw",
		"assets/opted_out.sql": "-- @bruin.name: opted_out\n-- @bruin.depends: []\nSELECT id FROM raw",
	})

	stripImplicit := func(raw json.RawMessage) json.RawMessage {
		var items []map[string]any
		require.NoError(t, json.Unmarshal(raw, &items))
		for i := range items {
			delete(items[i], "implicit")
		}
		out, err := json.Marshal(items)
		require.NoError(t, err)
		return out
	}

	for _, tc := range []struct { //nolint:paralleltest // Subtests share stdout.
		name        string
		wantDepends string
		wantEdges   int
	}{
		{"report", "", 2},
		{"explicit", "depends:\n  - raw", 2},
		{"opted_out", "depends: []", 1},
	} {
		t.Run("stripped_implicit_"+tc.name, func(t *testing.T) {
			path := filepath.Join(dir, "assets", tc.name+".sql")
			out, err := captureStdout(t, func() error {
				return ParseAsset().Run(t.Context(), []string{"parse-asset", path})
			})
			require.NoError(t, err, out)
			var parsed struct {
				Asset map[string]json.RawMessage `json:"asset"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &parsed))
			parsed.Asset["upstreams"] = stripImplicit(parsed.Asset["upstreams"])
			parsed.Asset["description"] = json.RawMessage(`"Edited without implicit"`)
			body, err := json.Marshal(parsed.Asset)
			require.NoError(t, err)

			require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", string(body), path}))
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Contains(t, string(content), "Edited without implicit")
			require.NotContains(t, string(content), "other/gate")
			if tc.wantDepends == "" {
				require.NotContains(t, string(content), "depends:")
			} else {
				require.Contains(t, string(content), tc.wantDepends)
			}
			pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
			require.NoError(t, err)
			require.Len(t, pl.GetAssetByName(tc.name).Upstreams, tc.wantEdges)
		})
	}

	t.Run("upstreams_only_add_skips_pipeline_default", func(t *testing.T) { //nolint:paralleltest // Mutates shared pipeline files sequentially.
		path := filepath.Join(dir, "assets", "report.sql")
		body := `{"upstreams":[{"type":"uri","value":"other/gate","mode":"full","implicit":true},{"type":"asset","value":"raw","mode":"full","implicit":true},{"type":"asset","value":"extra","mode":"full"}]}`
		require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", body, path}))
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NotContains(t, string(content), "other/gate")
		require.Contains(t, string(content), "- raw")
		require.Contains(t, string(content), "- extra")

		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
		require.NoError(t, err)
		reloaded := pl.GetAssetByName("report").Upstreams
		require.Len(t, reloaded, 3)
	})

	t.Run("upstreams_only_clear_leaves_only_default_and_writes_empty_depends", func(t *testing.T) { //nolint:paralleltest // Mutates shared pipeline files sequentially.
		path := filepath.Join(dir, "assets", "report.sql")
		body := `{"upstreams":[{"type":"uri","value":"other/gate","mode":"full"}]}`
		require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", body, path}))
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NotContains(t, string(content), "other/gate")
		require.Contains(t, string(content), "depends: []")

		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
		require.NoError(t, err)
		reloaded := pl.GetAssetByName("report").Upstreams
		require.Len(t, reloaded, 1)
		require.Equal(t, "other/gate", reloaded[0].Value)
		require.True(t, reloaded[0].Implicit)
	})

	t.Run("multi_field_clearing_last_inferred_writes_empty_depends", func(t *testing.T) { //nolint:paralleltest // Mutates shared pipeline files sequentially.
		path := filepath.Join(dir, "assets", "report_clear.sql")
		require.NoError(t, os.WriteFile(path, []byte("-- @bruin.name: report_clear\nSELECT id FROM raw\n"), 0o644))
		body := `{"description":"cleared","upstreams":[{"type":"uri","value":"other/gate","mode":"full"}]}`
		require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", body, path}))
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Contains(t, string(content), "cleared")
		require.NotContains(t, string(content), "other/gate")
		require.Contains(t, string(content), "depends: []")

		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
		require.NoError(t, err)
		reloaded := pl.GetAssetByName("report_clear").Upstreams
		require.Len(t, reloaded, 1)
		require.Equal(t, "other/gate", reloaded[0].Value)
		require.True(t, reloaded[0].Implicit)
	})
}

func TestInternalPatchKeepsInferenceAfterGraphChange(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":         "ref: refs/heads/main",
		"pipeline.yml":      "name: p\ndefault: {type: duckdb.sql}",
		"assets/report.sql": "-- @bruin.name: report\nSELECT * FROM raw",
	})
	path := filepath.Join(dir, "assets", "report.sql")
	out, err := captureStdout(t, func() error {
		return ParseAsset().Run(t.Context(), []string{"parse-asset", path})
	})
	require.NoError(t, err, out)
	var parsed struct {
		Asset map[string]json.RawMessage `json:"asset"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	parsed.Asset["description"] = json.RawMessage(`"Edited"`)
	body, err := json.Marshal(parsed.Asset)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "assets", "raw.sql"), []byte("-- @bruin.name: raw\nSELECT 1"), 0o644))
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", string(body), path}))
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("raw")}, pl.GetAssetByName("report").GetUpstream())
}

func TestInternalPatchWithColumnLineageKeepsInference(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, _ := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":         "ref: refs/heads/main",
		"pipeline.yml":      "name: p\ndefault: {type: duckdb.sql}",
		"assets/orders.sql": "/* @bruin\nname: raw.orders\ncolumns: [{name: id, type: integer}]\n@bruin */\nSELECT 1 AS id",
		"assets/report.sql": "-- @bruin.name: report\nSELECT id FROM raw.orders",
	})
	path := filepath.Join(dir, "assets", "report.sql")
	out, err := captureStdout(t, func() error {
		return ParseAsset().Run(t.Context(), []string{"parse-asset", "--column-lineage", path})
	})
	require.NoError(t, err, out)
	var parsed struct {
		Asset map[string]json.RawMessage `json:"asset"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	require.Contains(t, string(parsed.Asset["upstreams"]), `"name":"id"`)
	parsed.Asset["description"] = json.RawMessage(`"Edited"`)
	body, err := json.Marshal(parsed.Asset)
	require.NoError(t, err)
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", string(body), path}))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), "description: Edited")
	require.NotContains(t, string(content), "depends:")
}

func TestInternalPatchPreservesVariantNames(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":                        "ref: refs/heads/main",
		"pipeline.yml":                     "name: p\ndefault: {type: duckdb.sql}\nvariables:\n  schema: {type: string, default: base}\nvariants:\n  preview: {schema: preview}\n  prod: {schema: prod}",
		"assets/orders.sql":                "-- @bruin.name: {{ var.schema }}.orders\nSELECT 1",
		"assets/manual.asset.yml":          "name: manual\ntype: empty",
		"assets/report.sql":                "-- @bruin.name: {{ var.schema }}.report\nSELECT * FROM {{ var.schema }}.orders",
		"assets/explicit.sql":              "-- @bruin.name: {{ var.schema }}.explicit\n-- @bruin.depends: manual\nSELECT 1",
		"assets/opted_out.sql":             "-- @bruin.name: {{ var.schema }}.opted_out\n-- @bruin.depends: []\nSELECT 1",
		"assets/{{ variant }}/derived.sql": "-- @bruin.type: duckdb.sql\nSELECT * FROM {{ variant }}.orders",
	})
	files := map[string]string{"report": "report.sql", "explicit": "explicit.sql", "opted_out": "opted_out.sql", "derived": "{{ variant }}/derived.sql"}
	for name, file := range files {
		path := filepath.Join(dir, "assets", file)
		body := `{"name":"preview.` + name + `","upstreams":[{"type":"asset","value":"preview.orders"},{"type":"asset","value":"manual"}]}`
		require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--variant", "preview", "--body", body, path}))
	}
	for _, variant := range []string{"preview", "prod"} {
		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithVariant(variant), pipeline.WithMutate())
		require.NoError(t, err)
		for name := range files {
			report := pl.GetAssetByName(variant + "." + name)
			require.NotNil(t, report)
			require.ElementsMatch(t, []*pipeline.Asset{pl.GetAssetByName(variant + ".orders"), pl.GetAssetByName("manual")}, report.GetUpstream(), name)
		}
	}
}

func TestInternalParsePatchNonDefaultVariantKeepsInference(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":         "ref: refs/heads/main",
		"pipeline.yml":      "name: p\ndefault:\n  type: duckdb.sql\n  depends: [{uri: 'other/gate-{{ variant }}'}]\nvariables:\n  source: {type: string, default: a}\nvariants:\n  one: {source: a}\n  two: {source: b}",
		"assets/report.sql": "-- @bruin.name: report\nSELECT * FROM {{ var.source }}",
		"assets/a.sql":      "-- @bruin.name: a\nSELECT 1",
		"assets/b.sql":      "-- @bruin.name: b\nSELECT 1",
	})
	path := filepath.Join(dir, "assets", "report.sql")
	out, err := captureStdout(t, func() error {
		return ParseAsset().Run(t.Context(), []string{"parse-asset", "--variant", "two", path})
	})
	require.NoError(t, err, out)
	var parsed struct {
		Asset map[string]json.RawMessage `json:"asset"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	parsed.Asset["description"] = json.RawMessage(`"Edited from variant two"`)
	body, err := json.Marshal(parsed.Asset)
	require.NoError(t, err)

	// Patching upstreams without --variant must be rejected when variants have different dependencies.
	patchCmd := PatchAsset()
	patchCmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	_, err = captureStdout(t, func() error {
		return patchCmd.Run(t.Context(), []string{"patch-asset", "--body", string(body), path})
	})
	require.Error(t, err)

	// Patching a non-upstreams field still works without --variant.
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--body", `{"description":"metadata only"}`, path}))

	// Patching with --variant two keeps omission and preserves both variants' inference.
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--variant", "two", "--body", string(body), path}))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), "Edited from variant two")
	require.NotContains(t, string(content), "depends:")
	require.NotContains(t, string(content), "other/gate-two")

	for variant, wantUpstream := range map[string]string{"one": "a", "two": "b"} {
		pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithVariant(variant), pipeline.WithMutate())
		require.NoError(t, err)
		require.Equal(t, []*pipeline.Asset{pl.GetAssetByName(wantUpstream)}, pl.GetAssetByName("report").GetUpstream())
	}

	// Adding another variant's default via upstreams-only patch under --variant one keeps it (does not treat variant two's default as inherited).
	addBody := `{"upstreams":[{"type":"uri","value":"other/gate-one","mode":"full","implicit":true},{"type":"uri","value":"other/gate-two","mode":"full"},{"type":"asset","value":"a","mode":"full","implicit":true}]}`
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--variant", "one", "--body", addBody, path}))
	content, err = os.ReadFile(path)
	require.NoError(t, err)
	require.NotContains(t, string(content), "other/gate-one")
	require.Contains(t, string(content), "other/gate-two")
	require.Contains(t, string(content), "- a")

	// A standalone SQL asset outside assets/ or tasks/ can still be patched in a variant pipeline.
	standalonePath := filepath.Join(dir, "standalone.sql")
	require.NoError(t, os.WriteFile(standalonePath, []byte("-- @bruin.name: standalone\nSELECT * FROM {{ var.source }}\n"), 0o644))
	require.NoError(t, PatchAsset().Run(t.Context(), []string{"patch-asset", "--variant", "one", "--body", `{"upstreams":[]}`, standalonePath}))
	content, err = os.ReadFile(standalonePath)
	require.NoError(t, err)
	require.Contains(t, string(content), "depends: []")
}

func TestSQLDependencyInferenceWithVariantAndDefaults(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml": `name: deps
default:
  type: duckdb.sql
  depends: [{uri: upstream-pipeline/gate}]
variables:
  schema:
    type: string
    default: raw
variants:
  preview:
    schema: preview
`,
		"assets/raw.asset.yml": "name: '{{ var.schema }}.Orders'\ntype: empty",
		"assets/report.sql":    "-- @bruin.name: fact.report\nSELECT * FROM {{ orders() }}",
		"assets/optout.sql":    "-- @bruin.name: optout\n-- @bruin.depends: []\nSELECT * FROM {{ orders() }}",
		"macros/orders.sql":    "{% macro orders() %}{{ var.schema }}.orders{% endmacro %}",
	})
	// A development run prefixes asset names while the SQL still uses the original ones.
	builder.AddAssetMutator(func(ctx context.Context, a *pipeline.Asset, p *pipeline.Pipeline) (*pipeline.Asset, error) {
		prefix := pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}
		a.PrefixName(prefix)
		a.PrefixUpstreams(prefix)
		return a, nil
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithVariant("preview"), pipeline.WithMutate())
	require.NoError(t, err)
	report := pl.GetAssetByName("dev_fact.tp_report")
	require.NotNil(t, report)
	require.Len(t, report.Upstreams, 2)
	require.Equal(t, "upstream-pipeline/gate", report.Upstreams[0].Value)
	require.Equal(t, "dev_preview.tp_Orders", report.Upstreams[1].Value)
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("dev_preview.tp_Orders")}, report.GetUpstream())
	formatted, err := report.FormatContent()
	require.NoError(t, err)
	require.NotContains(t, string(formatted), "depends:")
	require.Len(t, pl.GetAssetByName("tp_optout").Upstreams, 1)
	formatted, err = pl.GetAssetByName("tp_optout").FormatContent()
	require.NoError(t, err)
	require.Contains(t, string(formatted), "depends: []")
}

// Validation keeps the declared asset names, while the SQL can use either form.
func TestSQLDependencyInferenceWithValidationPrefix(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":         "name: deps\ndefault: {type: duckdb.sql}",
		"assets/raw.asset.yml": "name: raw.orders\ntype: empty",
		"assets/plain.sql":     "-- @bruin.name: mart.plain\nSELECT * FROM raw.orders",
		"assets/templated.sql": "-- @bruin.name: mart.templated\nSELECT * FROM {{ schema_prefix }}raw.{{ table_prefix }}orders",
	})
	for _, prefix := range []pipeline.NamePrefix{{Schema: "dev_"}, {Table: "tp_"}, {Schema: "dev_", Table: "tp_"}} {
		ctx := context.WithValue(t.Context(), pipeline.RunConfigValidationNamePrefix, prefix)
		pl, err := builder.CreatePipelineFromPath(ctx, dir, pipeline.WithMutate())
		require.NoError(t, err)
		for _, name := range []string{"mart.plain", "mart.templated"} {
			require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("raw.orders")}, pl.GetAssetByName(name).GetUpstream(), "%s with %+v", name, prefix)
		}
	}
}

func TestSQLDependencyInferenceMatchesCommentRendering(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"pipeline.yml":             "name: deps",
		"assets/live.asset.yml":    "name: live\ntype: empty",
		"assets/archive.asset.yml": "name: archive\ntype: empty",
	}
	want := map[string]string{"trino": "live", "dremio": "live", "sail": "live", "spark": "live", "fabric.spark_sql": "live", "duckdb": "archive"}
	for platform := range want {
		typ := platform + ".sql"
		if platform == "fabric.spark_sql" {
			typ = platform
		}
		files["assets/"+platform+".sql"] = "/* @bruin\nname: " + platform + "\ntype: " + typ + "\n@bruin */\n{% set src = 'live' %}\n-- {% set src = 'archive' %}\nSELECT * FROM {{ src }}"
	}
	dir, builder := sqlDependencyPipeline(t, files)
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	for name, source := range want {
		deps := pl.GetAssetByName(name).Upstreams
		require.Len(t, deps, 1, name)
		require.Equal(t, source, deps[0].Value, name)
	}
}

func TestInternalClearVariantUpstreamsWithBrokenSibling(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, _ := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":               "ref: refs/heads/main",
		"pipeline.yml":            "name: deps\nvariants:\n  one: {}\n  two: {}",
		"assets/report.sql":       "-- @bruin.name: report\n-- @bruin.type: duckdb.sql\nSELECT * FROM raw",
		"assets/broken.asset.yml": "name: [",
	})
	path := filepath.Join(dir, "assets", "report.sql")
	cmd := PatchAsset()
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	require.NoError(t, cmd.Run(t.Context(), []string{"patch-asset", "--variant", "one", "--body", `{"upstreams":[]}`, path}))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), "depends: []")
}

func TestConditionalSQLDependencyInference(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":             "name: deps\ndefault:\n  type: duckdb.sql",
		"assets/live.asset.yml":    "name: raw.live\ntype: empty",
		"assets/history.asset.yml": "name: raw.history\ntype: empty",
		"assets/consumer.sql":      "-- @bruin.name: result\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/forced.sql":        "/* @bruin\nname: forced\nparameters: {full_refresh: true}\nmaterialization: {type: table, strategy: append}\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/incremental.sql":   "/* @bruin\nname: incremental\nmaterialization: {type: table, strategy: append}\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/pg.sql":            "/* @bruin\nname: pg_incremental\ntype: pg.sql\nmaterialization: {type: table, strategy: append}\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/starrocks.sql":     "/* @bruin\nname: starrocks_incremental\ntype: starrocks.sql\nmaterialization: {type: table, strategy: append}\nhooks:\n  pre:\n    - query: SET insert_timeout = 28800\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/pg_hooked.sql":     "/* @bruin\nname: pg_hooked\ntype: pg.sql\nmaterialization: {type: table, strategy: append}\nhooks:\n  pre:\n    - query: SET search_path = staging\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/dremio.sql":        "/* @bruin\nname: dremio_incremental\ntype: dremio.sql\nmaterialization: {type: table, strategy: append}\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/dremio_path.sql":   "/* @bruin\nname: analytics.orders\ntype: dremio.sql\nmaterialization: {type: table, strategy: append}\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/spark.sql":         "/* @bruin\nname: analytics.sales\ntype: spark.sql\nmaterialization: {type: table, strategy: append}\n@bruin */\nSET spark.sql.shuffle.partitions = 8; SELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/fabric_spark.sql":  "/* @bruin\nname: analytics.events\ntype: fabric.spark_sql\nmaterialization: {type: table, strategy: append}\n@bruin */\n{% if full_refresh %}SET spark.sql.shuffle.partitions = 8; SELECT * FROM raw.history{% else %}SELECT * FROM raw.live{% endif %}",
		"assets/spark_catalog.sql": "/* @bruin\nname: lake.analytics.sales\ntype: spark.sql\nmaterialization: {type: table, strategy: append}\n@bruin */\nSET spark.sql.shuffle.partitions = 8; SELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
		"assets/starrocks_use.sql": "/* @bruin\nname: starrocks_use\ntype: starrocks.sql\nmaterialization: {type: table, strategy: append}\nhooks:\n  pre:\n    - query: USE staging\n@bruin */\nSELECT * FROM {% if full_refresh %}raw.history{% else %}raw.live{% endif %}",
	})
	for _, tc := range []struct {
		fullRefresh bool
		want        string
	}{{false, "raw.live"}, {true, "raw.history"}} {
		ctx := context.WithValue(t.Context(), pipeline.RunConfigFullRefresh, tc.fullRefresh)
		pl, err := builder.CreatePipelineFromPath(ctx, dir, pipeline.WithMutate())
		require.NoError(t, err)
		require.Equal(t, []*pipeline.Asset{pl.GetAssetByName(tc.want)}, pl.GetAssetByName("result").GetUpstream())
		want := []*pipeline.Asset{pl.GetAssetByName("raw.history")}
		if !tc.fullRefresh {
			want = append(want, pl.GetAssetByName("raw.live"))
		}
		require.Equal(t, want, pl.GetAssetByName("incremental").GetUpstream())
		require.Equal(t, want, pl.GetAssetByName("pg_incremental").GetUpstream())
		require.Equal(t, want, pl.GetAssetByName("starrocks_incremental").GetUpstream())
		require.Equal(t, want, pl.GetAssetByName("analytics.orders").GetUpstream())
		require.Equal(t, want, pl.GetAssetByName("lake.analytics.sales").GetUpstream())
		// Session changes can block automatic creation, and Dremio cannot
		// check a table without its folder.
		for _, name := range []string{"pg_hooked", "dremio_incremental", "analytics.sales", "analytics.events", "starrocks_use"} {
			require.Equal(t, []*pipeline.Asset{pl.GetAssetByName(tc.want)}, pl.GetAssetByName(name).GetUpstream(), name)
		}
	}
}

func TestSQLDependencyInferenceWithPreHooks(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":     "name: deps\ndefault: {type: duckdb.sql}",
		"assets/raw.sql":   "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/stage.sql": "-- @bruin.name: stage\nSELECT * FROM report",
		"assets/report.sql": `/* @bruin
name: report
hooks:
  pre:
    - query: CREATE TEMP TABLE stage AS SELECT * FROM raw
@bruin */
SELECT * FROM stage`,
		"assets/templated.sql": `/* @bruin
name: templated
hooks:
  pre:
    - query: CREATE TEMP TABLE {{ 'stage' }} AS SELECT * FROM raw
    - query: CREATE TEMP VIEW intermediate AS SELECT * FROM stage
@bruin */
SELECT * FROM intermediate JOIN stage USING (id)`,
		"assets/extensions.sql": `/* @bruin
name: extensions
hooks:
  pre:
    - query: INSTALL httpfs
    - query: LOAD httpfs
@bruin */
SELECT * FROM raw`,
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	for _, name := range []string{"report", "templated", "extensions"} {
		deps := pl.GetAssetByName(name).Upstreams
		require.Len(t, deps, 1, name)
		require.Equal(t, "raw", deps[0].Value, name)
	}
	issues, err := lint.EnsurePipelineHasNoCycles(t.Context(), pl)
	require.NoError(t, err)
	require.Empty(t, issues)
}

func TestSQLInferenceRespectsConnections(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml": "name: deps\ndefault: {type: duckdb.sql}\ndefault_connections: {duckdb: local}",
		"assets/a.sql": "-- @bruin.name: a\nSELECT * FROM b",
		"assets/b.sql": "-- @bruin.name: b\n-- @bruin.connection: other\nSELECT * FROM a",
		"assets/c.sql": "-- @bruin.name: c\n-- @bruin.connection: local\nSELECT * FROM a JOIN b ON true",
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	require.Empty(t, pl.GetAssetByName("a").Upstreams)
	require.Empty(t, pl.GetAssetByName("b").Upstreams)
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("a")}, pl.GetAssetByName("c").GetUpstream())
}

func TestSQLInferenceSkipsCycleWithDeclaredDependencies(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":        "name: deps\ndefault:\n  type: duckdb.sql",
		"assets/raw.sql":      "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/direct_a.sql": "-- @bruin.name: direct_a\nSELECT * FROM raw JOIN direct_b ON true",
		"assets/direct_b.sql": "-- @bruin.name: direct_b\n-- @bruin.depends: direct_a\nSELECT 1",
		"assets/floor.sql":    "-- @bruin.name: floor\nSELECT * FROM raw WHERE NOT EXISTS (SELECT 1 FROM snapshot)",
		"assets/mid.sql":      "-- @bruin.name: mid\n-- @bruin.depends: floor\nSELECT * FROM floor",
		"assets/snapshot.sql": "-- @bruin.name: snapshot\n-- @bruin.depends: mid\nSELECT * FROM mid",
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)

	issues, err := lint.EnsurePipelineHasNoCycles(t.Context(), pl)
	require.NoError(t, err)
	require.Empty(t, issues)

	raw := pl.GetAssetByName("raw")
	require.Equal(t, []*pipeline.Asset{raw}, pl.GetAssetByName("direct_a").GetUpstream())
	require.Equal(t, []*pipeline.Asset{raw}, pl.GetAssetByName("floor").GetUpstream())
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("floor"), raw}, pl.GetAssetByName("mid").GetFullUpstream())
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("mid"), pl.GetAssetByName("floor"), raw}, pl.GetAssetByName("snapshot").GetFullUpstream())
}

// A pipeline that runs without inference must not start failing validation or
// waiting forever because of it, so no inferred edge may be part of a cycle.
func TestSQLInferenceNeverCreatesCycles(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":   "name: deps\ndefault:\n  type: duckdb.sql",
		"assets/raw.sql": "-- @bruin.name: raw\nSELECT 1 AS id",
		// Neither side of this pair declares anything.
		"assets/a.sql":      "-- @bruin.name: a\nSELECT * FROM b JOIN raw USING (id)",
		"assets/b.sql":      "-- @bruin.name: b\nSELECT * FROM a",
		"assets/reader.sql": "-- @bruin.name: reader\nSELECT * FROM a",
		// Validation and lineage follow symbolic edges as well.
		"assets/c.sql": "-- @bruin.name: c\nSELECT * FROM d",
		"assets/d.sql": "/* @bruin\nname: d\ndepends:\n  - asset: c\n    mode: symbolic\n@bruin */\nSELECT 1",
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	issues, err := lint.EnsurePipelineHasNoCycles(t.Context(), pl)
	require.NoError(t, err)
	require.Empty(t, issues)
	upstreams := func(name string) []*pipeline.Asset { return pl.GetAssetByName(name).GetUpstream() }
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("raw")}, upstreams("a"))
	require.Empty(t, upstreams("b"))
	require.Equal(t, []*pipeline.Asset{pl.GetAssetByName("a")}, upstreams("reader"))
	require.Empty(t, upstreams("c"))
}

func TestSQLInferenceLeavesDeclaredAssetsAlone(t *testing.T) {
	t.Parallel()
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":        "name: deps\ndefault:\n  type: duckdb.sql\n  depends: [{uri: other/gate}]",
		"assets/raw.sql":      "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/other.sql":    "-- @bruin.name: other\nSELECT 1 AS id",
		"assets/partial.sql":  "/* @bruin\nname: partial\ndepends: [other]\n@bruin */\nSELECT * FROM raw JOIN other USING (id)",
		"assets/uri.sql":      "/* @bruin\nname: uri\ndepends: [{uri: x/y}]\n@bruin */\nSELECT * FROM raw",
		"assets/symbolic.sql": "/* @bruin\nname: symbolic\ndepends: [{asset: other, mode: symbolic}]\n@bruin */\nSELECT * FROM raw",
		"assets/missing.sql":  "/* @bruin\nname: missing\ndepends: [not_here]\n@bruin */\nSELECT * FROM raw",
		"assets/empty.sql":    "/* @bruin\nname: empty\ndepends: []\n@bruin */\nSELECT * FROM raw",
		"assets/comment.sql":  "-- @bruin.name: comment\n-- @bruin.depends: other\nSELECT * FROM raw",
		"assets/inferred.sql": "-- @bruin.name: inferred\nSELECT * FROM raw",
	})
	with, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	without, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate(), pipeline.WithoutSQLDependencyInference())
	require.NoError(t, err)
	for _, a := range without.Assets {
		if a.Name != "inferred" {
			require.Equal(t, a.Upstreams, with.GetAssetByName(a.Name).Upstreams, a.Name)
		}
	}
	require.Len(t, without.GetAssetByName("inferred").Upstreams, 1)
	require.Len(t, with.GetAssetByName("inferred").Upstreams, 2)
}

func TestSQLInferenceCanBeDisabled(t *testing.T) {
	t.Setenv(pipeline.DisableSQLDependencyInferenceEnv, "true")
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":      "name: deps\ndefault:\n  type: duckdb.sql",
		"assets/raw.sql":    "-- @bruin.name: raw\nSELECT 1 AS id",
		"assets/report.sql": "-- @bruin.name: report\nSELECT * FROM raw",
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	require.Empty(t, pl.GetAssetByName("report").Upstreams)
}

// The editor can save an asset with declared dependencies even when the
// pipeline's variants can't be resolved.
func TestInternalPatchDeclaredUpstreamsWithBrokenSibling(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	dir, _ := sqlDependencyPipeline(t, map[string]string{
		".git/HEAD":               "ref: refs/heads/main",
		"pipeline.yml":            "name: deps\nvariants:\n  one: {}\n  two: {}",
		"assets/report.sql":       "-- @bruin.name: report\n-- @bruin.type: duckdb.sql\n-- @bruin.depends: raw\nSELECT * FROM raw",
		"assets/broken.asset.yml": "name: [",
	})
	path := filepath.Join(dir, "assets", "report.sql")
	cmd := PatchAsset()
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	require.NoError(t, cmd.Run(t.Context(), []string{"patch-asset", "--body", `{"upstreams":[{"type":"asset","value":"raw"},{"type":"asset","value":"extra"}]}`, path}))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), "- extra")
}

func TestSQLInferenceReadsPostHooks(t *testing.T) {
	t.Parallel()
	const header = "/* @bruin\nname: %s\nhooks:\n  post:\n    - query: %s\n@bruin */\n%s"
	dir, builder := sqlDependencyPipeline(t, map[string]string{
		"pipeline.yml":         "name: deps\ndefault: {type: duckdb.sql}",
		"assets/orders.sql":    "-- @bruin.name: raw.orders\nSELECT 1 AS id",
		"assets/events.sql":    "-- @bruin.name: raw.events\nSELECT 1 AS id",
		"assets/stage.sql":     "-- @bruin.name: stage\nSELECT 1 AS id",
		"assets/plain.sql":     fmt.Sprintf(header, "plain", "INSERT INTO audit SELECT * FROM raw.orders", "SELECT * FROM raw.events"),
		"assets/templated.sql": fmt.Sprintf(header, "templated", "\"INSERT INTO audit SELECT * FROM {{ 'raw.orders' }}\"", "SELECT * FROM raw.events"),
		"assets/local.sql":     fmt.Sprintf(header, "local", "INSERT INTO audit SELECT * FROM stage", "CREATE TEMP TABLE stage AS SELECT * FROM raw.events; SELECT * FROM stage"),
		"assets/broken.sql":    fmt.Sprintf(header, "broken", "SELECT 'unterminated", "SELECT * FROM raw.events"),
		"assets/undefined.sql": fmt.Sprintf(header, "undefined", "\"SELECT * FROM {{ missing() }}\"", "SELECT * FROM raw.events"),
	})
	pl, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	orders, events := pl.GetAssetByName("raw.orders"), pl.GetAssetByName("raw.events")
	for name, want := range map[string][]*pipeline.Asset{
		"plain": {events, orders}, "templated": {events, orders}, "local": {events}, "broken": {events}, "undefined": {events},
	} {
		require.Equal(t, want, pl.GetAssetByName(name).GetUpstream(), name)
	}
}

// An editor that doesn't pass --variant must not write one variant's rendered
// values into the definition all variants share.
func TestInternalPatchWithoutVariantKeepsTemplates(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	for name, tc := range map[string]struct { //nolint:paralleltest // Subtests share stdout.
		defaults string
		broken   bool
	}{
		"different defaults": {defaults: "\n  depends: [{uri: 'other/gate-{{ variant }}'}]"},
		"same defaults":      {},
		"broken sibling":     {defaults: "\n  depends: [{uri: 'other/gate-{{ variant }}'}]", broken: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir, _ := sqlDependencyPipeline(t, map[string]string{
				".git/HEAD":         "ref: refs/heads/main",
				"pipeline.yml":      "name: p\ndefault:\n  type: duckdb.sql" + tc.defaults + "\nvariants:\n  one: {}\n  two: {}",
				"assets/raw.sql":    "-- @bruin.name: {{ variant }}.raw\nSELECT 1",
				"assets/report.sql": "/* @bruin\nname: '{{ variant }}.report'\ndepends: ['{{ variant }}.raw']\n@bruin */\nSELECT 1",
			})
			path := filepath.Join(dir, "assets", "report.sql")
			out, err := captureStdout(t, func() error {
				return ParseAsset().Run(t.Context(), []string{"parse-asset", "--variant", "two", path})
			})
			require.NoError(t, err, out)
			var parsed struct {
				Asset map[string]json.RawMessage `json:"asset"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &parsed))
			require.Contains(t, string(parsed.Asset["name"]), "two.report")
			parsed.Asset["description"] = json.RawMessage(`"Edited"`)
			body, err := json.Marshal(parsed.Asset)
			require.NoError(t, err)
			if tc.broken {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "assets", "broken.asset.yml"), []byte("name: ["), 0o644))
			}
			cmd := PatchAsset()
			cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			require.NoError(t, cmd.Run(t.Context(), []string{"patch-asset", "--body", string(body), path}))
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Contains(t, string(content), "Edited")
			require.Contains(t, string(content), "{{ variant }}.report")
			require.Contains(t, string(content), "{{ variant }}.raw")
			require.NotContains(t, string(content), "two.")
			require.NotContains(t, string(content), "other/gate")
		})
	}
}

// The payload says which dependencies were inferred, so saving other fields
// must work with a broken sibling. Changed dependencies still need the whole
// pipeline, to write templates instead of rendered names.
func TestInternalPatchInferredUpstreamsWithBrokenSibling(t *testing.T) { //nolint:paralleltest // Writes to the shared process stdout.
	for name, tc := range map[string]struct { //nolint:paralleltest // Subtests share stdout.
		args []string
		gate string
		edit func(asset map[string]any)
		err  string
	}{
		"metadata":                        {args: []string{"--variant", "two"}, gate: "gate-{{ variant }}"},
		"metadata without a variant":      {gate: "gate"},
		"variant-specific, no variant":    {gate: "gate-{{ variant }}", err: "pass --variant"},
		"added dependency":                {args: []string{"--variant", "two"}, gate: "gate", err: "failed to resolve variant", edit: addUpstream},
		"added dependency, no variant":    {gate: "gate", err: "failed to resolve variant", edit: addUpstream},
		"removed dependencies":            {args: []string{"--variant", "two"}, gate: "gate", err: "failed to resolve variant", edit: func(a map[string]any) { a["upstreams"] = []any{} }},
		"older editor without a snapshot": {args: []string{"--variant", "two"}, gate: "gate", err: "failed to resolve variant", edit: func(a map[string]any) { delete(a, "inferred_upstreams") }},
	} {
		t.Run(name, func(t *testing.T) {
			dir, _ := sqlDependencyPipeline(t, map[string]string{
				".git/HEAD":         "ref: refs/heads/main",
				"pipeline.yml":      "name: p\ndefault:\n  type: duckdb.sql\n  depends: [{uri: 'other/" + tc.gate + "'}]\nvariants:\n  one: {}\n  two: {}",
				"assets/raw.sql":    "-- @bruin.name: {{ variant }}.raw\nSELECT 1",
				"assets/report.sql": "/* @bruin\nname: '{{ variant }}.report'\n@bruin */\nSELECT * FROM {{ variant }}.raw",
			})
			path := filepath.Join(dir, "assets", "report.sql")
			out, err := captureStdout(t, func() error {
				return ParseAsset().Run(t.Context(), []string{"parse-asset", "--variant", "two", path})
			})
			require.NoError(t, err, out)
			var parsed struct {
				Asset map[string]any `json:"asset"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &parsed))
			require.Equal(t, []any{"two.raw"}, parsed.Asset["inferred_upstreams"])
			parsed.Asset["description"] = "Edited"
			if tc.edit != nil {
				tc.edit(parsed.Asset)
			}
			body, err := json.Marshal(parsed.Asset)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "assets", "broken.asset.yml"), []byte("name: ["), 0o644))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			cmd := PatchAsset()
			cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			out, err = captureStdout(t, func() error {
				return cmd.Run(t.Context(), append(append([]string{"patch-asset"}, tc.args...), "--body", string(body), path))
			})
			after, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			if tc.err != "" {
				require.Error(t, err)
				require.Contains(t, out, tc.err)
				require.Equal(t, string(before), string(after))
				return
			}
			require.NoError(t, err, out)
			require.Contains(t, string(after), "Edited")
			require.Contains(t, string(after), "{{ variant }}.report")
			require.NotContains(t, string(after), "depends")
			require.NotContains(t, string(after), "two.")
		})
	}
}

func addUpstream(asset map[string]any) {
	upstreams, _ := asset["upstreams"].([]any)
	asset["upstreams"] = append(upstreams, map[string]any{"type": "asset", "value": "two.extra", "mode": "full"})
}

func TestSQLInferenceReadsMaterializationExpressions(t *testing.T) {
	t.Parallel()
	const watermark = "target.dt >= (SELECT min(dt) FROM raw.watermark)"
	asset := func(name, materialization, extra string) string {
		return "/* @bruin\nname: " + name + "\nmaterialization:\n  type: table\n" + materialization + "\n" + extra + "\n@bruin */\nSELECT 1 AS id, dt FROM raw.events"
	}
	predicate := func(sql string) string { return "\n  incremental_predicate: \"" + sql + "\"" }
	files := map[string]string{
		"pipeline.yml":         "name: deps\ndefault: {type: duckdb.sql}",
		"assets/events.sql":    "-- @bruin.name: raw.events\nSELECT 1 AS id",
		"assets/watermark.sql": "-- @bruin.name: raw.watermark\nSELECT 1 AS dt",
		"assets/scores.sql":    "-- @bruin.name: raw.scores\nSELECT 1 AS dt",
		"assets/delete.sql":    asset("delete", "  strategy: delete+insert\n  incremental_key: id"+predicate(watermark), ""),
		"assets/comment.sql":   asset("comment", "  strategy: delete+insert\n  incremental_key: id"+predicate(watermark+" -- recent"), ""),
		"assets/templated.sql": asset("templated", "  strategy: delete+insert\n  incremental_key: id"+predicate("dt >= (SELECT min(dt) FROM {{ 'raw.watermark' }})"), ""),
		"assets/merge.sql": asset("merge", "  strategy: merge"+predicate(watermark),
			"columns:\n  - {name: id, primary_key: true}\n  - {name: dt, merge_sql: '(SELECT max(dt) FROM raw.scores)'}"),
		"assets/key.sql": asset("key", "  strategy: merge",
			"columns:\n  - {name: id, primary_key: true, merge_sql: '(SELECT max(id) FROM raw.scores)'}\n  - {name: dt, update_on_merge: true}"),
		"assets/clickhouse_events.sql": "-- @bruin.name: ch.events\n-- @bruin.type: clickhouse.sql\nSELECT 1 AS id",
		"assets/clickhouse_scores.sql": "-- @bruin.name: ch.scores\n-- @bruin.type: clickhouse.sql\nSELECT 1 AS id",
		"assets/ignored.sql": strings.ReplaceAll(asset("ignored", "  strategy: merge",
			"type: clickhouse.sql\ncolumns:\n  - {name: id, primary_key: true}\n  - {name: dt, merge_sql: '(SELECT max(dt) FROM ch.scores)'}"), "raw.events", "ch.events"),
		"assets/local.sql": asset("local", "  strategy: delete+insert\n  incremental_key: id"+predicate("dt >= (SELECT min(dt) FROM scores)"),
			"hooks:\n  pre:\n    - query: CREATE TEMP TABLE scores AS SELECT * FROM raw.watermark"),
		"assets/shadow.sql": "-- @bruin.name: scores\nSELECT 1 AS dt",
		"assets/broken.sql": asset("broken", "  strategy: delete+insert\n  incremental_key: id"+predicate("dt >= (SELECT"), ""),
		"assets/append.sql": asset("append", "  strategy: append"+predicate(watermark), ""),
	}
	dir, builder := sqlDependencyPipeline(t, files)
	upstreams := func(ctx context.Context) map[string][]string {
		pl, err := builder.CreatePipelineFromPath(ctx, dir, pipeline.WithMutate())
		require.NoError(t, err)
		got := map[string][]string{}
		for _, a := range pl.Assets {
			for _, up := range a.GetUpstream() {
				got[a.Name] = append(got[a.Name], up.Name)
			}
		}
		return got
	}
	require.Equal(t, map[string][]string{
		"delete":    {"raw.events", "raw.watermark"},
		"comment":   {"raw.events", "raw.watermark"},
		"templated": {"raw.events", "raw.watermark"},
		"merge":     {"raw.events", "raw.scores", "raw.watermark"},
		"key":       {"raw.events"},
		"ignored":   {"ch.events"},
		"local":     {"raw.events", "raw.watermark"},
		"broken":    {"raw.events"},
		"append":    {"raw.events"},
	}, upstreams(t.Context()))

	// A full refresh recreates the table without these expressions.
	fullRefresh := upstreams(context.WithValue(t.Context(), pipeline.RunConfigFullRefresh, true))
	require.Equal(t, []string{"raw.events"}, fullRefresh["delete"])
	require.Equal(t, []string{"raw.events"}, fullRefresh["merge"])
}
