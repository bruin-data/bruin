package pipeline_test

import (
	"encoding/json"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestSchemaEvolutionParsing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		yaml    string
		enabled bool
		isNil   bool
		widen   string
	}{
		{name: "enabled", yaml: "  schema_evolution:\n    enabled: true\n", enabled: true, widen: "lossless"},
		{name: "lossy widening", yaml: "  schema_evolution:\n    enabled: true\n    widen_types: lossy\n", enabled: true, widen: "lossy"},
		{name: "disabled", yaml: "  schema_evolution:\n    enabled: false\n"},
		{name: "empty object", yaml: "  schema_evolution: {}\n"},
		{name: "not set", isNil: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			content := "/* @bruin\nname: ds.t\ntype: duckdb.sql\nmaterialization:\n  type: table\n  strategy: append\n" + tt.yaml + "@bruin */\nSELECT 1 AS id"
			fs := afero.NewMemMapFs()
			require.NoError(t, afero.WriteFile(fs, "t.sql", []byte(content), 0o644))
			require.NoError(t, pipeline.ValidateAssetYAML(fs, "t.sql", pipeline.CommentTask))

			asset, err := pipeline.CreateTaskFromFileComments(fs)("t.sql")
			require.NoError(t, err)
			assert.Equal(t, tt.isNil, asset.Materialization.SchemaEvolution == nil)
			assert.Equal(t, tt.enabled, asset.Materialization.SchemaEvolution.IsEnabled())
			if tt.widen != "" {
				assert.Equal(t, tt.widen, asset.Materialization.SchemaEvolution.Widening())
			}
		})
	}
}

func TestSchemaEvolutionIsEnabledNilSafe(t *testing.T) {
	t.Parallel()
	var s *pipeline.SchemaEvolution
	assert.False(t, s.IsEnabled())
	assert.False(t, (&pipeline.SchemaEvolution{}).IsEnabled())

	assetJSON, err := json.Marshal(pipeline.Asset{Name: "x"})
	require.NoError(t, err)
	assert.NotContains(t, string(assetJSON), "schema_evolution", "omitted when not set")
}

func TestPipelineSchemaEvolutionDefault(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	require.NoError(t, yaml.Unmarshal([]byte("name: p\ndefault:\n  materialization:\n    schema_evolution:\n      enabled: true\n"), &p))
	builder := &pipeline.Builder{}

	inherited, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "a"}, &p)
	require.NoError(t, err)
	assert.True(t, inherited.Materialization.SchemaEvolution.IsEnabled(), "the pipeline default applies")

	off := false
	own, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "b", Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &off}}}, &p)
	require.NoError(t, err)
	assert.False(t, own.Materialization.SchemaEvolution.IsEnabled(), "the asset's own setting wins")

	other, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "c"}, &p)
	require.NoError(t, err)
	*inherited.Materialization.SchemaEvolution.Enabled = false
	assert.True(t, other.Materialization.SchemaEvolution.IsEnabled(), "changing one asset's value leaves the others")
	again, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "e"}, &p)
	require.NoError(t, err)
	assert.True(t, again.Materialization.SchemaEvolution.IsEnabled(), "and leaves the pipeline default")

	empty, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "f", Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{}}}, &p)
	require.NoError(t, err)
	assert.True(t, empty.Materialization.SchemaEvolution.IsEnabled(), "an empty schema_evolution inherits the default")

	var widening pipeline.Pipeline
	require.NoError(t, yaml.Unmarshal([]byte("name: p\ndefault:\n  materialization:\n    schema_evolution:\n      enabled: true\n      widen_types: off\n"), &widening))
	lossy, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "g", Materialization: pipeline.Materialization{SchemaEvolution: &pipeline.SchemaEvolution{WidenTypes: "lossy"}}}, &widening)
	require.NoError(t, err)
	assert.True(t, lossy.Materialization.SchemaEvolution.IsEnabled(), "enabled comes from the default")
	assert.Equal(t, "lossy", lossy.Materialization.SchemaEvolution.Widening(), "the asset's own widen_types wins")
	inheritedOff, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "h"}, &widening)
	require.NoError(t, err)
	assert.Equal(t, "off", inheritedOff.Materialization.SchemaEvolution.Widening(), "widen_types comes from the default")
	assert.Equal(t, "lossless", (*pipeline.SchemaEvolution)(nil).Widening(), "lossless when unset")

	var none pipeline.Pipeline
	require.NoError(t, yaml.Unmarshal([]byte("name: p\n"), &none))
	unset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "d"}, &none)
	require.NoError(t, err)
	assert.Nil(t, unset.Materialization.SchemaEvolution)
}

func TestSchemaEvolutionAtTheAssetLevel(t *testing.T) {
	t.Parallel()
	content := "/* @bruin\nname: ds.t\ntype: duckdb.sql\nmaterialization:\n  type: table\n  strategy: append\nschema_evolution:\n  enabled: true\n@bruin */\nSELECT 1 AS id"
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "t.sql", []byte(content), 0o644))
	err := pipeline.ValidateAssetYAML(fs, "t.sql", pipeline.CommentTask)
	require.ErrorContains(t, err, "schema_evolution", "it belongs under materialization")
}
