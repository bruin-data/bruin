package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/glossary"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/python"
	"github.com/bruin-data/bruin/pkg/sqldeps"
	"github.com/fatih/color"
	"github.com/spf13/afero"
)

var PipelineDefinitionFiles = []string{"pipeline.yml", "pipeline.yaml"}

var (
	fs                = afero.NewCacheOnReadFs(afero.NewOsFs(), afero.NewMemMapFs(), 0)
	pipelineBuilderFs = afero.NewOsFs()

	faint          = color.New(color.Faint).SprintFunc()
	infoPrinter    = color.New(color.Bold)
	summaryPrinter = color.New()
	errorPrinter   = maskingPrinter{color.New(color.FgRed, color.Bold)}
	warningPrinter = color.New(color.FgYellow, color.Bold)
	successPrinter = color.New(color.FgGreen, color.Bold)

	assetsDirectoryNames = []string{"tasks", "assets"}

	builderConfig = pipeline.BuilderConfig{
		RenderSQL:           sqldeps.Render,
		PipelineFileName:    PipelineDefinitionFiles,
		TasksDirectoryNames: assetsDirectoryNames,
		TasksFileSuffixes:   []string{"task.yml", "task.yaml", "asset.yml", "asset.yaml"},
	}

	DefaultGlossaryReader = &glossary.GlossaryReader{
		RepoFinder: &git.RepoFinder{},
		FileNames:  []string{"glossary.yml", "glossary.yaml"},
	}

	DefaultPipelineBuilder = pipeline.NewBuilder(builderConfig, pipeline.CreateTaskFromYamlDefinition(pipelineBuilderFs), pipeline.CreateTaskFromFileComments(pipelineBuilderFs), pipelineBuilderFs, DefaultGlossaryReader, jinja.VariantRendererFactory)
	SeedAssetsValidator    = &lint.SimpleRule{
		Identifier:       "assets-seed-validation",
		Fast:             true,
		Severity:         lint.ValidatorSeverityCritical,
		AssetValidator:   lint.ValidateAssetSeedValidation,
		ApplicableLevels: []lint.Level{lint.LevelAsset},
	}
)

func renderAssetParamsMutator(renderer jinja.RendererInterface) pipeline.AssetMutator {
	return func(ctx context.Context, a *pipeline.Asset, p *pipeline.Pipeline) (*pipeline.Asset, error) {
		var err error
		renderer, err = renderer.CloneForAsset(ctx, p, a)
		if err != nil {
			return nil, fmt.Errorf("error creating renderer for asset %s: %w", a.Name, err)
		}
		for key, value := range a.Parameters {
			// Inference context and system prompt are rendered once per input row by the operator.
			if a.Type == pipeline.AssetTypeInference && (key == "context" || key == "system_prompt" || key == "instructions") {
				continue
			}
			renderedValue, err := renderParameterValue(renderer, value)
			if err != nil {
				return nil, fmt.Errorf("error rendering parameter %q: %w", key, err)
			}
			a.Parameters[key] = renderedValue
		}

		if err := pipeline.RenderSnowflakeConfig(renderer.Render, a.Name, &a.Snowflake); err != nil {
			return nil, err
		}
		if err := pipeline.RenderDatabricksConfig(renderer.Render, a.Name, &a.Databricks); err != nil {
			return nil, err
		}
		if err := pipeline.RenderStarRocksConfig(renderer.Render, a.Name, &a.StarRocks); err != nil {
			return nil, err
		}
		if err := pipeline.RenderDuckDBConfig(renderer.Render, a.Name, &a.DuckDB); err != nil {
			return nil, err
		}
		if err := pipeline.RenderAthenaConfig(renderer.Render, a.Name, &a.Athena); err != nil {
			return nil, err
		}

		return a, nil
	}
}

func renderParameterValue(renderer jinja.RendererInterface, value interface{}) (interface{}, error) {
	switch typed := value.(type) {
	case string:
		renderedValue, err := renderer.Render(typed)
		if err != nil {
			return nil, err
		}
		return strings.TrimSpace(renderedValue), nil
	case []interface{}:
		renderedValues := make([]interface{}, len(typed))
		for i, item := range typed {
			renderedItem, err := renderParameterValue(renderer, item)
			if err != nil {
				return nil, err
			}
			renderedValues[i] = renderedItem
		}
		return renderedValues, nil
	case []string:
		renderedValues := make([]string, len(typed))
		for i, item := range typed {
			renderedItem, err := renderParameterValue(renderer, item)
			if err != nil {
				return nil, err
			}
			renderedValues[i] = renderedItem.(string)
		}
		return renderedValues, nil
	case map[string]interface{}:
		renderedValues := make(map[string]interface{}, len(typed))
		for key, item := range typed {
			renderedItem, err := renderParameterValue(renderer, item)
			if err != nil {
				return nil, err
			}
			renderedValues[key] = renderedItem
		}
		return renderedValues, nil
	case map[string]string:
		renderedValues := make(map[string]string, len(typed))
		for key, item := range typed {
			renderedItem, err := renderParameterValue(renderer, item)
			if err != nil {
				return nil, err
			}
			renderedValues[key] = renderedItem.(string)
		}
		return renderedValues, nil
	case pipeline.ParameterMap:
		renderedValues := make(pipeline.ParameterMap, len(typed))
		for key, item := range typed {
			renderedItem, err := renderParameterValue(renderer, item)
			if err != nil {
				return nil, err
			}
			renderedValues[key] = renderedItem
		}
		return renderedValues, nil
	default:
		return value, nil
	}
}

func renderAssetHooks(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, renderer jinja.RendererInterface) error {
	assetRenderer, err := renderer.CloneForAsset(ctx, p, a)
	if err != nil {
		return fmt.Errorf("error creating renderer for asset hooks %s: %w", a.Name, err)
	}

	renderedHooks, err := pipeline.ResolveHookTemplatesToNew(a.Hooks, assetRenderer)
	if err != nil {
		return fmt.Errorf("error rendering hooks for asset %s: %w", a.Name, err)
	}
	a.Hooks = renderedHooks

	if strings.TrimSpace(a.Materialization.IncrementalPredicate) != "" {
		renderedPredicate, err := assetRenderer.Render(a.Materialization.IncrementalPredicate)
		if err != nil {
			return fmt.Errorf("error rendering incremental_predicate for asset %s: %w", a.Name, err)
		}
		a.Materialization.IncrementalPredicate = strings.TrimSpace(renderedPredicate)
	}

	return nil
}

func renderPipelineHooks(ctx context.Context, p *pipeline.Pipeline, renderer jinja.RendererInterface) error {
	if p == nil {
		return nil
	}

	for _, asset := range p.Assets {
		if err := renderAssetHooks(ctx, p, asset, renderer); err != nil {
			return err
		}
	}

	return nil
}

// pythonImageMutator runs every Python asset on the given image, e.g. python:3.12, instead of
// its own. The image picks the Python version, so it must name one that is available.
func pythonImageMutator(image string) (pipeline.AssetMutator, error) {
	version, ok := strings.CutPrefix(image, "python:")
	if !ok || !python.AvailablePythonVersions[version] {
		return nil, fmt.Errorf("invalid Python image %q, expected python:<version> with one of the versions %s", image, strings.Join(python.SortedPythonVersions, ", "))
	}

	return func(ctx context.Context, a *pipeline.Asset, p *pipeline.Pipeline) (*pipeline.Asset, error) {
		if a.Type == pipeline.AssetTypePython {
			a.Image = image
		}
		return a, nil
	}, nil
}

// ingestrDestinationBuilder infers the `destination` of ingestr assets that omit it, and of every
// inference asset, from the type of the connection they write to, so code that keys off
// `destination` keeps working. It runs on the
// fully built pipeline because variant rendering, which resolves templated connections, comes after
// the asset mutators.
type ingestrDestinationBuilder struct {
	inner interface {
		CreatePipelineFromPath(ctx context.Context, path string, opts ...pipeline.CreatePipelineOption) (*pipeline.Pipeline, error)
	}
	connections python.ConnectionTypeGetter
}

func (b *ingestrDestinationBuilder) CreatePipelineFromPath(ctx context.Context, path string, opts ...pipeline.CreatePipelineOption) (*pipeline.Pipeline, error) {
	p, err := b.inner.CreatePipelineFromPath(ctx, path, opts...)
	if err != nil {
		return nil, err
	}

	python.InferIngestrDestinations(p, b.connections)
	return p, nil
}

func variableOverridesMutator(variables []string) pipeline.PipelineMutator {
	return func(ctx context.Context, p *pipeline.Pipeline) (*pipeline.Pipeline, error) {
		overrides := map[string]any{}

		for _, variable := range variables {
			parsed, err := parseVariable(variable)
			if err != nil {
				return nil, fmt.Errorf("invalid variable override %q: %w", variable, err)
			}
			for key, value := range parsed {
				overrides[key] = value
			}
		}
		if p.SelectedVariant != "" {
			if variantOverrides, ok := p.Variants[p.SelectedVariant]; ok {
				for key := range variantOverrides {
					delete(overrides, key)
				}
			}
		}
		err := p.Variables.Merge(overrides)
		if err != nil {
			return nil, fmt.Errorf("invalid variable overrides: %w", err)
		}
		return p, nil
	}
}

func parseVariable(variable string) (map[string]any, error) {
	var composite map[string]any
	variable = strings.TrimSpace(variable)

	err := unmarshalWithIntegerPreservation([]byte(variable), &composite)
	if err == nil {
		return composite, nil
	}

	// this is a heuristic to detect if the variable is a JSON object
	if strings.HasPrefix(variable, "{") {
		return nil, err
	}

	segments := strings.SplitN(variable, "=", 2)
	if len(segments) != 2 {
		return nil, errors.New("variable must of form key=value")
	}

	key := strings.TrimSpace(segments[0])
	valueStr := segments[1]

	var value any
	if err := unmarshalWithIntegerPreservation([]byte(valueStr), &value); err != nil {
		return nil, err
	}
	return map[string]any{key: value}, nil
}

// unmarshalWithIntegerPreservation unmarshals JSON while preserving integer types
// instead of converting all numbers to float64.
func unmarshalWithIntegerPreservation(data []byte, v any) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()

	err := decoder.Decode(v)
	if err != nil {
		return err
	}

	// Convert json.Number values to appropriate int or float types
	convertNumbers(v)
	return nil
}

// convertNumbers recursively converts json.Number values to int64 or float64.
func convertNumbers(v any) {
	switch val := v.(type) {
	case *map[string]any:
		convertNumbersInMap(*val)
	case map[string]any:
		convertNumbersInMap(val)
	case *[]any:
		convertNumbersInSlice(*val)
	case []any:
		convertNumbersInSlice(val)
	case *any:
		convertNumbers(*val)
	}
}

func convertNumbersInMap(m map[string]any) {
	for key, value := range m {
		if num, ok := value.(json.Number); ok {
			if intVal, err := num.Int64(); err == nil {
				m[key] = intVal
			} else if floatVal, err := num.Float64(); err == nil {
				m[key] = floatVal
			}
		} else {
			convertNumbers(value)
			m[key] = value
		}
	}
}

func convertNumbersInSlice(s []any) {
	for i, value := range s {
		if num, ok := value.(json.Number); ok {
			if intVal, err := num.Int64(); err == nil {
				s[i] = intVal
			} else if floatVal, err := num.Float64(); err == nil {
				s[i] = floatVal
			}
		} else {
			convertNumbers(value)
		}
	}
}
