package env_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/env"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetupVariablesPreservesDeclaredSchemasAfterDiagnostics(t *testing.T) {
	t.Parallel()
	p := &pipeline.Pipeline{Variables: pipeline.Variables{
		"days":     {"type": "array", "items": map[string]any{"type": "int"}, "default": []int{1, 7}},
		"nullable": {"type": []any{"int", nil}, "default": nil},
	}}
	ctx := context.WithValue(t.Context(), pipeline.RunConfigApplyIntervalModifiers, false)
	for _, checkDiagnostics := range []bool{false, true} {
		if checkDiagnostics {
			require.Len(t, p.Variables.SchemaDiagnostics(), 3)
		}
		result, err := env.SetupVariables(ctx, p, &pipeline.Asset{}, map[string]string{})
		require.NoError(t, err)
		assert.JSONEq(t, `{"days":{"items":{"type":"int"},"type":"array"},"nullable":{"type":["int",null]}}`, result["BRUIN_VARS_SCHEMA"])
		assert.JSONEq(t, `{"days":[1,7],"nullable":null}`, result["BRUIN_VARS"])
	}
}

func TestSetupVariables(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		setupCtx    func() context.Context
		asset       *pipeline.Asset
		pipeline    *pipeline.Pipeline
		existingEnv map[string]string
		expectedEnv map[string]string
	}{
		{
			name: "with apply modifiers false",
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, false)
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, true)
				return ctx
			},
			asset:       &pipeline.Asset{},
			existingEnv: map[string]string{"EXISTING": "value"},
			expectedEnv: map[string]string{
				"EXISTING":          "value",
				"BRUIN_VARS":        "{}",
				"BRUIN_VARS_SCHEMA": "{}",
			},
		},
		{
			name: "with days modifier",
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, true)
				return ctx
			},
			asset: &pipeline.Asset{
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Days: 1},
					End:   pipeline.TimeModifier{Days: 0},
				},
			},
			expectedEnv: map[string]string{
				"BRUIN_START_DATE":          "2024-01-02",
				"BRUIN_START_DATETIME":      "2024-01-02T00:00:00",
				"BRUIN_START_TIMESTAMP":     "2024-01-02T00:00:00.000000Z",
				"BRUIN_END_DATE":            "2024-01-02",
				"BRUIN_END_DATETIME":        "2024-01-02T00:00:00",
				"BRUIN_END_TIMESTAMP":       "2024-01-02T00:00:00.000000Z",
				"BRUIN_EXECUTION_DATE":      "2024-01-01",
				"BRUIN_EXECUTION_DATETIME":  "2024-01-01T00:00:00",
				"BRUIN_EXECUTION_TIMESTAMP": "2024-01-01T00:00:00.000000Z",
				"BRUIN_PIPELINE":            "test-pipeline",
				"BRUIN_RUN_ID":              "test-run",
				"BRUIN_FULL_REFRESH":        "1",
				"BRUIN_VARS":                "{}",
				"BRUIN_VARS_SCHEMA":         "{}",
			},
		},
		{
			name: "with interval modifiers and selected environment",
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)
				ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, "production")
				return ctx
			},
			asset: &pipeline.Asset{
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Days: 1},
				},
			},
			expectedEnv: map[string]string{
				"BRUIN_START_DATE":  "2024-01-02",
				"BRUIN_ENVIRONMENT": "production",
				"BRUIN_PIPELINE":    "test-pipeline",
			},
		},
		{
			name: "with hours modifier",
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, true)
				return ctx
			},
			asset: &pipeline.Asset{
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Hours: 2},
					End:   pipeline.TimeModifier{Hours: 0},
				},
			},
			expectedEnv: map[string]string{
				"BRUIN_START_DATE":          "2024-01-01",
				"BRUIN_START_DATETIME":      "2024-01-01T12:00:00",
				"BRUIN_START_TIMESTAMP":     "2024-01-01T12:00:00.000000Z",
				"BRUIN_END_DATE":            "2024-01-01",
				"BRUIN_END_DATETIME":        "2024-01-01T12:00:00",
				"BRUIN_END_TIMESTAMP":       "2024-01-01T12:00:00.000000Z",
				"BRUIN_EXECUTION_DATE":      "2024-01-01",
				"BRUIN_EXECUTION_DATETIME":  "2024-01-01T10:00:00",
				"BRUIN_EXECUTION_TIMESTAMP": "2024-01-01T10:00:00.000000Z",
				"BRUIN_PIPELINE":            "test-pipeline",
				"BRUIN_RUN_ID":              "test-run",
				"BRUIN_FULL_REFRESH":        "1",
				"BRUIN_VARS":                "{}",
				"BRUIN_VARS_SCHEMA":         "{}",
			},
		},
		{
			name: "with apply modifiers false 2",
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, false)
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, true)
				return ctx
			},
			asset: &pipeline.Asset{
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Days: 1},
					End:   pipeline.TimeModifier{Days: 1},
				},
			},
			existingEnv: map[string]string{
				"BRUIN_START_DATE":      "2024-01-01",
				"BRUIN_START_DATETIME":  "2024-01-01T00:00:00",
				"BRUIN_START_TIMESTAMP": "2024-01-01T00:00:00.000000Z",
				"BRUIN_END_DATE":        "2024-01-02",
				"BRUIN_END_DATETIME":    "2024-01-02T00:00:00",
				"BRUIN_END_TIMESTAMP":   "2024-01-02T00:00:00.000000Z",
				"BRUIN_PIPELINE":        "test-pipeline",
				"BRUIN_RUN_ID":          "test-run",
				"BRUIN_FULL_REFRESH":    "1",
			},
			expectedEnv: map[string]string{
				"BRUIN_START_DATE":      "2024-01-01",
				"BRUIN_START_DATETIME":  "2024-01-01T00:00:00",
				"BRUIN_START_TIMESTAMP": "2024-01-01T00:00:00.000000Z",
				"BRUIN_END_DATE":        "2024-01-02",
				"BRUIN_END_DATETIME":    "2024-01-02T00:00:00",
				"BRUIN_END_TIMESTAMP":   "2024-01-02T00:00:00.000000Z",
				"BRUIN_PIPELINE":        "test-pipeline",
				"BRUIN_RUN_ID":          "test-run",
				"BRUIN_FULL_REFRESH":    "1",
				"BRUIN_VARS":            "{}",
				"BRUIN_VARS_SCHEMA":     "{}",
			},
		},
		{
			setupCtx: func() context.Context {
				ctx := t.Context()
				ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
				ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
				ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)
				return ctx
			},
			name: "with variables",
			asset: &pipeline.Asset{
				Name: "test-asset",
			},
			pipeline: &pipeline.Pipeline{
				Name: "test-pipeline",
				Variables: pipeline.Variables{
					"env": map[string]any{
						"type":    "string",
						"default": "dev",
					},
					"users": map[string]any{
						"type":    "list",
						"default": []any{"alice", "bob", "charlie"},
					},
				},
			},
			existingEnv: map[string]string{
				"BRUIN_START_DATE":      "2024-01-01",
				"BRUIN_START_DATETIME":  "2024-01-01T00:00:00",
				"BRUIN_START_TIMESTAMP": "2024-01-01T00:00:00.000000Z",
				"BRUIN_END_DATE":        "2024-01-02",
				"BRUIN_END_DATETIME":    "2024-01-02T00:00:00",
				"BRUIN_END_TIMESTAMP":   "2024-01-02T00:00:00.000000Z",
				"BRUIN_PIPELINE":        "test-pipeline",
				"BRUIN_RUN_ID":          "test-run",
			},
			expectedEnv: map[string]string{
				"BRUIN_START_DATE":          "2024-01-01",
				"BRUIN_START_DATETIME":      "2024-01-01T00:00:00",
				"BRUIN_START_TIMESTAMP":     "2024-01-01T00:00:00.000000Z",
				"BRUIN_END_DATE":            "2024-01-02",
				"BRUIN_END_DATETIME":        "2024-01-02T00:00:00",
				"BRUIN_END_TIMESTAMP":       "2024-01-02T00:00:00.000000Z",
				"BRUIN_EXECUTION_DATE":      "2024-01-01",
				"BRUIN_EXECUTION_DATETIME":  "2024-01-01T00:00:00",
				"BRUIN_EXECUTION_TIMESTAMP": "2024-01-01T00:00:00.000000Z",
				"BRUIN_PIPELINE":            "test-pipeline",
				"BRUIN_RUN_ID":              "test-run",
				"BRUIN_VARS":                `{"env":"dev","users":["alice","bob","charlie"]}`,
			},
		},
	}

	defaultPipeline := &pipeline.Pipeline{
		Name: "test-pipeline",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := tt.setupCtx()
			p := tt.pipeline
			if p == nil {
				p = defaultPipeline
			}
			result, err := env.SetupVariables(ctx, p, tt.asset, tt.existingEnv)
			if err != nil {
				t.Errorf("error: %v", err)
				return
			}

			t.Logf("Test case: %s", tt.name)
			t.Logf("Expected env: %+v", tt.expectedEnv)
			t.Logf("Actual result: %+v", result)

			// Check only the keys we care about
			for k, expected := range tt.expectedEnv {
				actual, exists := result[k]
				if !exists {
					t.Errorf("key %s missing from result", k)
					continue
				}
				if actual != expected {
					t.Errorf("key %s: expected '%s', got '%s'", k, expected, actual)
				}
			}
		})
	}

	t.Run("with variables injects BRUIN_VARS_SCHEMA", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
		ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)

		p := &pipeline.Pipeline{
			Name: "test-pipeline",
			Variables: pipeline.Variables{
				"env": map[string]any{
					"type":    "string",
					"default": "dev",
				},
				"count": map[string]any{
					"type":    "integer",
					"default": 42,
				},
			},
		}

		result, err := env.SetupVariables(ctx, p, &pipeline.Asset{}, nil)
		require.NoError(t, err)

		raw, exists := result["BRUIN_VARS_SCHEMA"]
		require.True(t, exists, "BRUIN_VARS_SCHEMA should be set")

		var schema map[string]any
		err = json.Unmarshal([]byte(raw), &schema)
		require.NoError(t, err)

		assert.Equal(t, map[string]any{"type": "string"}, schema["env"])
		assert.Equal(t, map[string]any{"type": "integer"}, schema["count"])
	})

	t.Run("empty variables set BRUIN_VARS_SCHEMA to empty object", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
		ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)

		p := &pipeline.Pipeline{
			Name: "test-pipeline",
		}

		result, err := env.SetupVariables(ctx, p, &pipeline.Asset{}, nil)
		require.NoError(t, err)

		assert.Equal(t, "{}", result["BRUIN_VARS_SCHEMA"])
	})

	t.Run("BRUIN_SCHEMA_PREFIX is empty when no environment in context", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, false)

		result, err := env.SetupVariables(ctx, &pipeline.Pipeline{Name: "test-pipeline"}, &pipeline.Asset{}, map[string]string{})
		require.NoError(t, err)

		assert.Empty(t, result["BRUIN_SCHEMA_PREFIX"])
	})

	t.Run("BRUIN_SCHEMA_PREFIX is set from environment", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, false)
		ctx = context.WithValue(ctx, config.EnvironmentContextKey, &config.Environment{SchemaPrefix: "dev_"})

		result, err := env.SetupVariables(ctx, &pipeline.Pipeline{Name: "test-pipeline"}, &pipeline.Asset{}, map[string]string{})
		require.NoError(t, err)

		assert.Equal(t, "dev_", result["BRUIN_SCHEMA_PREFIX"])
	})

	t.Run("BRUIN_ENVIRONMENT is set from environment name in context", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, false)
		ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, "production")

		result, err := env.SetupVariables(ctx, &pipeline.Pipeline{Name: "test-pipeline"}, &pipeline.Asset{}, map[string]string{})
		require.NoError(t, err)

		assert.Equal(t, "production", result["BRUIN_ENVIRONMENT"])
	})

	t.Run("BRUIN_FULL_REFRESH is set from asset parameters", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
		ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
		ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)

		asset := &pipeline.Asset{Parameters: pipeline.ParameterMap{"full_refresh": true}}
		result, err := env.SetupVariables(ctx, &pipeline.Pipeline{Name: "test-pipeline"}, asset, map[string]string{})
		require.NoError(t, err)

		assert.Equal(t, "1", result["BRUIN_FULL_REFRESH"])
	})
}

func TestSetupVariablesRendersTemplatedIntervalModifiers(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, time.Date(2024, 1, 10, 0, 0, 0, 0, time.UTC))
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, time.Date(2024, 1, 10, 23, 59, 59, 0, time.UTC))
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, time.Date(2024, 1, 11, 0, 0, 0, 0, time.UTC))
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run")
	ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, false)
	ctx = context.WithValue(ctx, pipeline.RunConfigApplyIntervalModifiers, true)

	p := &pipeline.Pipeline{
		Name:      "test-pipeline",
		Variables: pipeline.Variables{"lookback_days": {"type": "integer", "default": 3}},
	}
	asset := &pipeline.Asset{
		Name: "my.asset",
		IntervalModifiers: pipeline.IntervalModifiers{
			Start: pipeline.TimeModifier{Template: "-{{ var.lookback_days }}d"},
			End:   pipeline.TimeModifier{Template: `{% if start_timestamp|date_format("%H") == "00" %}2h{% else %}0h{% endif %}`},
		},
	}

	result, err := env.SetupVariables(ctx, p, asset, map[string]string{})
	require.NoError(t, err)

	assert.Equal(t, "2024-01-07T00:00:00", result["BRUIN_START_DATETIME"])
	assert.Equal(t, "2024-01-11T01:59:59", result["BRUIN_END_DATETIME"])
	assert.Equal(t, "-{{ var.lookback_days }}d", asset.IntervalModifiers.Start.Template, "the asset must not be changed")
}
