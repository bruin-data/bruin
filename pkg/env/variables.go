package env

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

// SetupVariables prepares the environment variables for a pipeline run.
// It is meant for use in python operators.
func SetupVariables(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset, env map[string]string) (map[string]string, error) {
	env, err := envMutateIntervals(ctx, p, t, env)
	if err != nil {
		return nil, err
	}
	if runFullRefresh, ok := ctx.Value(pipeline.RunConfigFullRefresh).(bool); ok {
		env["BRUIN_FULL_REFRESH"] = ""
		if t.FullRefreshEnabled(runFullRefresh) {
			env["BRUIN_FULL_REFRESH"] = "1"
		}
	}

	if selectedEnv, ok := ctx.Value(config.EnvironmentContextKey).(*config.Environment); ok && selectedEnv != nil {
		env["BRUIN_SCHEMA_PREFIX"] = selectedEnv.SchemaPrefix
		env["BRUIN_TABLE_PREFIX"] = selectedEnv.TablePrefix
	} else {
		env["BRUIN_SCHEMA_PREFIX"] = ""
		env["BRUIN_TABLE_PREFIX"] = ""
	}

	if environmentName, ok := ctx.Value(config.EnvironmentNameContextKey).(string); ok {
		env["BRUIN_ENVIRONMENT"] = environmentName
	}

	env, err = envInjectVariables(env, p.Variables.Value(), p.Variables.SchemaMap())
	if err != nil {
		return nil, err
	}

	return env, nil
}

func envMutateIntervals(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset, env map[string]string) (map[string]string, error) {
	if val := ctx.Value(pipeline.RunConfigApplyIntervalModifiers); val != nil {
		if applyModifiers, ok := val.(bool); !ok || !applyModifiers {
			return env, nil
		}
	}
	startDate, ok := ctx.Value(pipeline.RunConfigStartDate).(time.Time)
	if !ok {
		return nil, errors.New("start date is required - please provide a valid date")
	}
	endDate, ok := ctx.Value(pipeline.RunConfigEndDate).(time.Time)
	if !ok {
		return nil, errors.New("end date is required - please provide a valid date")
	}
	executionDate, ok := ctx.Value(pipeline.RunConfigExecutionDate).(time.Time)
	if !ok {
		return nil, errors.New("execution date is required - please provide a valid date")
	}
	runID, ok := ctx.Value(pipeline.RunConfigRunID).(string)
	if !ok {
		return nil, errors.New("run ID not found - please check if the run exists")
	}
	runFullRefresh, ok := ctx.Value(pipeline.RunConfigFullRefresh).(bool)
	if !ok {
		return nil, errors.New("invalid or missing full refresh setting - must be true or false")
	}
	fullRefresh := t.FullRefreshEnabled(runFullRefresh)

	modifiedStartDate, modifiedEndDate, err := jinja.ModifyInterval(p, t, startDate, endDate, executionDate, runID, fullRefresh)
	if err != nil {
		return nil, err
	}

	environmentName, _ := ctx.Value(config.EnvironmentNameContextKey).(string)

	return jinja.PythonEnvVariables(&modifiedStartDate, &modifiedEndDate, &executionDate, p.Name, runID, fullRefresh, p.Commit, environmentName), nil
}

func envInjectVariables(env map[string]string, variables map[string]any, schema map[string]any) (map[string]string, error) {
	if len(variables) == 0 {
		env["BRUIN_VARS"] = "{}"
		env["BRUIN_VARS_SCHEMA"] = "{}"
		return env, nil
	}

	doc, err := json.Marshal(variables)
	if err != nil {
		return nil, fmt.Errorf("error marshalling variables to JSON: %w", err)
	}

	env["BRUIN_VARS"] = string(doc)

	if schema == nil {
		schema = make(map[string]any)
	}
	schemaDoc, err := json.Marshal(schema)
	if err != nil {
		return nil, fmt.Errorf("error marshalling variables schema to JSON: %w", err)
	}
	env["BRUIN_VARS_SCHEMA"] = string(schemaDoc)

	return env, nil
}
