package lint

import (
	"encoding/json"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

// Editors offer the pipeline schema's schedule presets, so each must pass bruin validate.
func TestPipelineSchemaSchedulePresetsAreValid(t *testing.T) {
	t.Parallel()
	raw, err := pipeline.GetPipelineSchema()
	require.NoError(t, err)
	var schema struct {
		Defs struct {
			Schedule struct {
				AnyOf []struct {
					Enum []string `json:"enum"`
				} `json:"anyOf"`
			} `json:"Schedule"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &schema))

	var presets []string
	for _, option := range schema.Defs.Schedule.AnyOf {
		presets = append(presets, option.Enum...)
	}
	require.NotEmpty(t, presets)
	for _, preset := range presets {
		issues, err := EnsurePipelineScheduleIsValidCron(t.Context(), &pipeline.Pipeline{Schedule: pipeline.Schedule(preset)})
		require.NoError(t, err)
		require.Empty(t, issues, preset)
	}
}
