package cmd

import (
	"context"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRenderAssetHooks(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Hooks: pipeline.Hooks{
			Pre:  []pipeline.Hook{{Query: "select '{{ foo }}'"}},
			Post: []pipeline.Hook{{Query: "select '{{ foo }}_2'"}},
		},
	}

	err := renderAssetHooks(t.Context(), &pipeline.Pipeline{Name: "pipe"}, asset, jinja.NewRenderer(jinja.Context{
		"foo": "bar",
	}))
	require.NoError(t, err)
	assert.Equal(t, pipeline.Hooks{
		Pre:  []pipeline.Hook{{Query: "select 'bar'"}},
		Post: []pipeline.Hook{{Query: "select 'bar_2'"}},
	}, asset.Hooks)
}

func TestRenderPipelineHooks(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{
		Name: "pipe",
		Assets: []*pipeline.Asset{
			{
				Name: "schema.one",
				Hooks: pipeline.Hooks{
					Pre: []pipeline.Hook{{Query: "select '{{ foo }}'"}},
				},
			},
			{
				Name: "schema.two",
				Hooks: pipeline.Hooks{
					Post: []pipeline.Hook{{Query: "select '{{ foo }}'"}},
				},
			},
		},
	}

	err := renderPipelineHooks(t.Context(), p, jinja.NewRenderer(jinja.Context{
		"foo": "bar",
	}))
	require.NoError(t, err)
	assert.Equal(t, "select 'bar'", p.Assets[0].Hooks.Pre[0].Query)
	assert.Equal(t, "select 'bar'", p.Assets[1].Hooks.Post[0].Query)
}

func TestRenderAssetHooks_Error(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{{Query: "select '{{ missing }}'"}},
		},
	}

	err := renderAssetHooks(t.Context(), &pipeline.Pipeline{Name: "pipe"}, asset, jinja.NewRenderer(jinja.Context{}))
	require.Error(t, err)
	assert.ErrorContains(t, err, "error rendering hooks for asset schema.asset")
}

func TestRenderAssetHooks_IncrementalPredicate(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyMerge,
			IncrementalPredicate: "target.region = '{{ var.region }}' AND target.dt >= '{{ start_date }}'",
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"region": map[string]any{"type": "string", "default": "eu"},
		},
	}

	startDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, startDate.Add(24*time.Hour))
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "run-id")

	err := renderAssetHooks(ctx, p, asset, jinja.NewRenderer(jinja.Context{}))
	require.NoError(t, err)
	assert.Equal(t, "target.region = 'eu' AND target.dt >= '2024-01-01'", asset.Materialization.IncrementalPredicate)
}

func TestRenderAssetHooks_IncrementalPredicateVariantAndMacro(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyMerge,
			IncrementalPredicate: "{{ region_filter() }} AND target.client = '{{ variant }}'",
		},
	}
	p := &pipeline.Pipeline{
		Name:            "pipe",
		SelectedVariant: "client_eu",
		Variables: pipeline.Variables{
			"region": map[string]any{"type": "string", "default": "eu"},
		},
		Macros: []pipeline.Macro{
			`{% macro region_filter() %}target.region = '{{ var.region }}'{% endmacro %}`,
		},
	}

	startDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, startDate.Add(24*time.Hour))
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "run-id")

	err := renderAssetHooks(ctx, p, asset, jinja.NewRenderer(jinja.Context{}))
	require.NoError(t, err)
	assert.Equal(t, "target.region = 'eu' AND target.client = 'client_eu'", asset.Materialization.IncrementalPredicate)
}

func TestRenderAssetHooks_IncrementalPredicateError(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Materialization: pipeline.Materialization{
			IncrementalPredicate: "target.region = '{{ missing }}'",
		},
	}

	err := renderAssetHooks(t.Context(), &pipeline.Pipeline{Name: "pipe"}, asset, jinja.NewRenderer(jinja.Context{}))
	require.Error(t, err)
	assert.ErrorContains(t, err, "error rendering incremental_predicate for asset schema.asset")
}

func TestRenderAssetParamsMutatorPreservesStructuredParameters(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "schema.asset",
		Parameters: pipeline.ParameterMap{
			"string":  "{{ this }} ",
			"number":  3,
			"enabled": true,
			"nested": map[string]interface{}{
				"value": "{{ start_date }}",
				"count": 2,
			},
			"list": []interface{}{
				"{{ end_date }}",
				4,
				map[string]interface{}{"inner": "{{ run_id }}"},
			},
			"string_list": []string{
				"{{ start_datetime }}",
				"{{ this }}",
			},
			"string_map": map[string]string{
				"value": "{{ end_datetime }}",
				"asset": "{{ this }}",
			},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	startDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	endDate := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	executionDate := time.Date(2024, 1, 1, 6, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, executionDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, &pipeline.Pipeline{Name: "pipe"})
	require.NoError(t, err)

	assert.Equal(t, "schema.asset", asset.Parameters["string"])
	assert.Equal(t, 3, asset.Parameters["number"])
	assert.Equal(t, true, asset.Parameters["enabled"])
	assert.Equal(t, map[string]interface{}{
		"value": "2024-01-01",
		"count": 2,
	}, asset.Parameters["nested"])
	assert.Equal(t, []interface{}{
		"2024-01-02",
		4,
		map[string]interface{}{"inner": "test-run-id"},
	}, asset.Parameters["list"])
	assert.Equal(t, []string{"2024-01-01T00:00:00", "schema.asset"}, asset.Parameters["string_list"])
	assert.Equal(t, map[string]string{
		"value": "2024-01-02T00:00:00",
		"asset": "schema.asset",
	}, asset.Parameters["string_map"])
}

func TestRenderAssetParamsMutatorRendersSnowflakeConfig(t *testing.T) {
	t.Parallel()
	sharedRoles := []string{"{{ var.role }}"}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeSnowflakeQuery,
		Snowflake: pipeline.SnowflakeConfig{
			Warehouse:       "{{ var.warehouse }}",
			QueryTag:        "bruin-{{ var.env }}",
			TargetLag:       "{{ var.lag }}",
			RowAccessPolicy: "sec.policy ON (region)",
			Tags:            map[string]string{"env": "{{ var.env }}"},
			Grants:          map[string][]string{"select": sharedRoles},
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"warehouse": map[string]any{"type": "string", "default": "TRANSFORM_WH"},
			"env":       map[string]any{"type": "string", "default": "prod"},
			"lag":       map[string]any{"type": "string", "default": "1 hour"},
			"role":      map[string]any{"type": "string", "default": "BI_ROLE"},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	runDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, p)
	require.NoError(t, err)

	assert.Equal(t, "TRANSFORM_WH", asset.Snowflake.Warehouse)
	assert.Equal(t, "bruin-prod", asset.Snowflake.QueryTag)
	assert.Equal(t, "1 hour", asset.Snowflake.TargetLag)
	assert.Equal(t, "sec.policy ON (region)", asset.Snowflake.RowAccessPolicy)
	assert.Equal(t, map[string]string{"env": "prod"}, asset.Snowflake.Tags)
	assert.Equal(t, map[string][]string{"select": {"BI_ROLE"}}, asset.Snowflake.Grants)
	assert.Equal(t, []string{"{{ var.role }}"}, sharedRoles, "shared role slices must not be mutated")
}

func TestRenderAssetParamsMutatorRendersDatabricksConfig(t *testing.T) {
	t.Parallel()
	sharedPrincipals := []string{"{{ var.group }}"}
	sharedTags := map[string]string{"env": "{{ var.env }}"}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeDatabricksQuery,
		Databricks: pipeline.DatabricksConfig{
			LocationRoot:      "s3://{{ var.bucket }}/root",
			ReplaceWhere:      "dt >= '{{ start_date }}'",
			LiquidClusteredBy: []string{"order_date"},
			TblProperties:     map[string]string{"owner": "{{ var.env }}-team"},
			Tags:              sharedTags,
			Schedule:          &pipeline.DatabricksSchedule{Every: "{{ var.every }}"},
			Grants:            map[string][]string{"SELECT": sharedPrincipals},
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"bucket": map[string]any{"type": "string", "default": "lake"},
			"env":    map[string]any{"type": "string", "default": "prod"},
			"every":  map[string]any{"type": "string", "default": "1 HOUR"},
			"group":  map[string]any{"type": "string", "default": "analysts"},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	runDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, p)
	require.NoError(t, err)

	assert.Equal(t, "s3://lake/root", asset.Databricks.LocationRoot)
	assert.Equal(t, "dt >= '2024-01-01'", asset.Databricks.ReplaceWhere)
	assert.Equal(t, []string{"order_date"}, asset.Databricks.LiquidClusteredBy)
	assert.Equal(t, map[string]string{"owner": "prod-team"}, asset.Databricks.TblProperties)
	assert.Equal(t, map[string]string{"env": "prod"}, asset.Databricks.Tags)
	require.NotNil(t, asset.Databricks.Schedule)
	assert.Equal(t, "1 HOUR", asset.Databricks.Schedule.Every)
	assert.Equal(t, map[string][]string{"SELECT": {"analysts"}}, asset.Databricks.Grants)
	assert.Equal(t, []string{"{{ var.group }}"}, sharedPrincipals, "shared principal slices must not be mutated")
	assert.Equal(t, map[string]string{"env": "{{ var.env }}"}, sharedTags, "shared tag maps must not be mutated")
}

func TestRenderAssetParamsMutatorRendersStarRocksConfig(t *testing.T) {
	t.Parallel()
	sharedRoles := []string{"{{ var.role }}"}
	sharedProperties := map[string]string{"replication_num": "{{ var.replicas }}"}
	sharedIndexColumns := []string{"{{ var.status_col }}"}
	asset := &pipeline.Asset{
		Name: "analytics.orders",
		Type: pipeline.AssetTypeStarRocksQuery,
		StarRocks: pipeline.StarRocksConfig{
			Engine:        "OLAP",
			TableModel:    "{{ var.model }}",
			Keys:          []string{"id"},
			DistributedBy: []string{"{{ var.dist_col }}"},
			PartitionBy:   []string{"date_trunc('day', ts)"},
			RefreshMethod: "ASYNC EVERY (INTERVAL {{ var.hours }} HOUR)",
			Aggregations:  map[string]string{"amount": "{{ var.agg }}"},
			Indexes:       []pipeline.StarRocksIndex{{Name: "idx_{{ var.status_col }}", Columns: sharedIndexColumns}},
			Properties:    sharedProperties,
			Grants:        map[string][]string{"SELECT": sharedRoles},
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"model":      map[string]any{"type": "string", "default": "primary_key"},
			"dist_col":   map[string]any{"type": "string", "default": "account_id"},
			"hours":      map[string]any{"type": "string", "default": "2"},
			"agg":        map[string]any{"type": "string", "default": "SUM"},
			"status_col": map[string]any{"type": "string", "default": "status"},
			"replicas":   map[string]any{"type": "string", "default": "3"},
			"role":       map[string]any{"type": "string", "default": "analyst"},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	runDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, p)
	require.NoError(t, err)

	sr := asset.StarRocks
	assert.Equal(t, "OLAP", sr.Engine)
	assert.Equal(t, "primary_key", sr.TableModel)
	assert.Equal(t, []string{"id"}, sr.Keys)
	assert.Equal(t, []string{"account_id"}, sr.DistributedBy)
	assert.Equal(t, []string{"date_trunc('day', ts)"}, sr.PartitionBy)
	assert.Equal(t, "ASYNC EVERY (INTERVAL 2 HOUR)", sr.RefreshMethod)
	assert.Equal(t, map[string]string{"amount": "SUM"}, sr.Aggregations)
	require.Len(t, sr.Indexes, 1)
	assert.Equal(t, "idx_status", sr.Indexes[0].Name)
	assert.Equal(t, []string{"status"}, sr.Indexes[0].Columns)
	assert.Equal(t, map[string]string{"replication_num": "3"}, sr.Properties)
	assert.Equal(t, map[string][]string{"SELECT": {"analyst"}}, sr.Grants)
	assert.Equal(t, []string{"{{ var.role }}"}, sharedRoles, "shared role slices must not be mutated")
	assert.Equal(t, map[string]string{"replication_num": "{{ var.replicas }}"}, sharedProperties, "shared property maps must not be mutated")
	assert.Equal(t, []string{"{{ var.status_col }}"}, sharedIndexColumns, "shared index columns must not be mutated")
}

func TestRenderAssetParamsMutatorRendersDuckDBConfig(t *testing.T) {
	t.Parallel()
	sharedExtensions := []string{"{{ var.ext }}"}
	sharedSettings := map[string]string{"s3_region": "{{ var.region }}"}
	sharedAttach := []pipeline.DuckDBAttach{{Path: "{{ var.aux_path }}", Alias: "aux"}}
	asset := &pipeline.Asset{
		Name:            "exports.orders",
		Type:            pipeline.AssetTypeDuckDBQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeExternal},
		DuckDB: pipeline.DuckDBConfig{
			Location:    "s3://bucket/{{ var.env }}/orders",
			Format:      "{{ var.format }}",
			PartitionBy: []string{"{{ var.part_col }}"},
			Options:     map[string]string{"compression": "{{ var.codec }}"},
			Extensions:  sharedExtensions,
			Settings:    sharedSettings,
			Attach:      sharedAttach,
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"env":      map[string]any{"type": "string", "default": "prod"},
			"format":   map[string]any{"type": "string", "default": "parquet"},
			"part_col": map[string]any{"type": "string", "default": "year"},
			"codec":    map[string]any{"type": "string", "default": "zstd"},
			"ext":      map[string]any{"type": "string", "default": "httpfs"},
			"region":   map[string]any{"type": "string", "default": "eu-west-1"},
			"aux_path": map[string]any{"type": "string", "default": "aux.duckdb"},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	runDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, p)
	require.NoError(t, err)

	d := asset.DuckDB
	assert.Equal(t, "s3://bucket/prod/orders", d.Location)
	assert.Equal(t, "parquet", d.Format)
	assert.Equal(t, []string{"year"}, d.PartitionBy)
	assert.Equal(t, map[string]string{"compression": "zstd"}, d.Options)
	assert.Equal(t, []string{"httpfs"}, d.Extensions)
	assert.Equal(t, map[string]string{"s3_region": "eu-west-1"}, d.Settings)
	require.Len(t, d.Attach, 1)
	assert.Equal(t, "aux.duckdb", d.Attach[0].Path)
	assert.Equal(t, []string{"{{ var.ext }}"}, sharedExtensions, "shared extension slices must not be mutated")
	assert.Equal(t, map[string]string{"s3_region": "{{ var.region }}"}, sharedSettings, "shared setting maps must not be mutated")
	assert.Equal(t, "{{ var.aux_path }}", sharedAttach[0].Path, "shared attach slices must not be mutated")
}

func TestRenderInferenceRowTemplatesAreDeferred(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Type: pipeline.AssetTypeInference,
		Parameters: pipeline.ParameterMap{
			"context":       "Ticket: {{ row.body }}",
			"system_prompt": "Use {{ row.locale }}",
			"instructions":  "Use {{ row.region }}",
			"input_query":   "SELECT '{{ value }}' AS body",
		},
	}
	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{"value": "ticket"}))
	_, err := mutator(t.Context(), asset, &pipeline.Pipeline{})
	require.NoError(t, err)
	assert.Equal(t, "Ticket: {{ row.body }}", asset.Parameters["context"])
	assert.Equal(t, "Use {{ row.locale }}", asset.Parameters["system_prompt"])
	assert.Equal(t, "Use {{ row.region }}", asset.Parameters["instructions"])
	assert.Equal(t, "SELECT 'ticket' AS body", asset.Parameters["input_query"])
}

func TestVariableOverridesMutator_VariantWinsOnOverlap(t *testing.T) {
	t.Parallel()

	newPipeline := func() *pipeline.Pipeline {
		return &pipeline.Pipeline{
			Variables: pipeline.Variables{
				"client":        {"type": "string", "default": "alpha"},
				"region":        {"type": "string", "default": "us"},
				"forecast_days": {"type": "integer", "default": int64(7)},
				"min_signups":   {"type": "integer", "default": int64(0)},
			},
			Variants: pipeline.VariantSet{
				"client_alpha": {
					"client":        "alpha",
					"region":        "us",
					"forecast_days": int64(7),
				},
			},
			SelectedVariant: "client_alpha",
		}
	}

	t.Run("overlapping --var key is dropped, variant value preserved", func(t *testing.T) {
		t.Parallel()
		p := newPipeline()

		mutator := variableOverridesMutator([]string{
			`{"forecast_days": 14}`, // overlaps with variant, must be ignored
			`{"min_signups": 5}`,    // no overlap, must apply
		})
		out, err := mutator(t.Context(), p)
		require.NoError(t, err)

		vals := out.Variables.Value()
		assert.Equal(t, int64(7), vals["forecast_days"], "variant value should win over --var")
		assert.Equal(t, int64(5), vals["min_signups"], "non-overlapping --var should still apply")
	})

	t.Run("no variant selected: all --var overrides apply", func(t *testing.T) {
		t.Parallel()
		p := newPipeline()
		p.SelectedVariant = ""

		mutator := variableOverridesMutator([]string{
			`{"forecast_days": 14, "min_signups": 5}`,
		})
		out, err := mutator(t.Context(), p)
		require.NoError(t, err)

		vals := out.Variables.Value()
		assert.Equal(t, int64(14), vals["forecast_days"])
		assert.Equal(t, int64(5), vals["min_signups"])
	})

	t.Run("--var overlapping every variant key is fully suppressed", func(t *testing.T) {
		t.Parallel()
		p := newPipeline()

		mutator := variableOverridesMutator([]string{
			`{"client": "manual", "region": "zz", "forecast_days": 99}`,
		})
		out, err := mutator(t.Context(), p)
		require.NoError(t, err)

		vals := out.Variables.Value()
		assert.Equal(t, "alpha", vals["client"])
		assert.Equal(t, "us", vals["region"])
		assert.Equal(t, int64(7), vals["forecast_days"])
	})

	t.Run("unknown --var key still errors", func(t *testing.T) {
		t.Parallel()
		p := newPipeline()

		mutator := variableOverridesMutator([]string{`{"nope": 1}`})
		_, err := mutator(t.Context(), p)
		require.Error(t, err)
		assert.ErrorContains(t, err, `no such variable "nope"`)
	})
}

func TestPythonImageMutator(t *testing.T) {
	t.Parallel()

	mutator, err := pythonImageMutator("python:3.12")
	require.NoError(t, err)

	pythonAsset := &pipeline.Asset{Name: "py", Type: pipeline.AssetTypePython, Image: "python:3.11"}
	mutated, err := mutator(t.Context(), pythonAsset, &pipeline.Pipeline{})
	require.NoError(t, err)
	assert.Equal(t, "python:3.12", mutated.Image)

	sqlAsset := &pipeline.Asset{Name: "sql", Type: pipeline.AssetTypeBigqueryQuery}
	mutated, err = mutator(t.Context(), sqlAsset, &pipeline.Pipeline{})
	require.NoError(t, err)
	assert.Empty(t, mutated.Image)
}

func TestPythonImageMutatorRejectsUnknownImages(t *testing.T) {
	t.Parallel()

	for _, image := range []string{"3.12", "python:3.12-slim", "python:2.7", "node:20"} {
		_, err := pythonImageMutator(image)
		require.Error(t, err, image)
	}
}

func TestRenderAssetParamsMutatorRendersAthenaConfig(t *testing.T) {
	t.Parallel()
	sharedPartitions := []string{"{{ var.part_col }}"}
	sharedProps := map[string]string{"vacuum_max_snapshot_age_seconds": "{{ var.max_age }}"}
	asset := &pipeline.Asset{
		Name:            "analytics.orders",
		Type:            pipeline.AssetTypeAthenaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
		Athena: pipeline.AthenaConfig{
			Location:         "s3://bucket/{{ var.env }}/orders",
			TableType:        "{{ var.table_type }}",
			Format:           "{{ var.format }}",
			WriteCompression: "{{ var.codec }}",
			Workgroup:        "{{ var.env }}_wg",
			PartitionedBy:    sharedPartitions,
			BucketedBy:       []string{"{{ var.bucket_col }}"},
			TableProperties:  sharedProps,
		},
	}
	p := &pipeline.Pipeline{
		Name: "pipe",
		Variables: pipeline.Variables{
			"env":        map[string]any{"type": "string", "default": "prod"},
			"table_type": map[string]any{"type": "string", "default": "hive"},
			"format":     map[string]any{"type": "string", "default": "orc"},
			"codec":      map[string]any{"type": "string", "default": "zstd"},
			"part_col":   map[string]any{"type": "string", "default": "dt"},
			"bucket_col": map[string]any{"type": "string", "default": "user_id"},
			"max_age":    map[string]any{"type": "string", "default": "86400"},
		},
	}

	mutator := renderAssetParamsMutator(jinja.NewRenderer(jinja.Context{}))
	runDate := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, runDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")
	_, err := mutator(ctx, asset, p)
	require.NoError(t, err)

	a := asset.Athena
	assert.Equal(t, "s3://bucket/prod/orders", a.Location)
	assert.Equal(t, "hive", a.TableType)
	assert.Equal(t, "orc", a.Format)
	assert.Equal(t, "zstd", a.WriteCompression)
	assert.Equal(t, "prod_wg", a.Workgroup)
	assert.Equal(t, []string{"dt"}, a.PartitionedBy)
	assert.Equal(t, []string{"user_id"}, a.BucketedBy)
	assert.Equal(t, map[string]string{"vacuum_max_snapshot_age_seconds": "86400"}, a.TableProperties)
	assert.Equal(t, []string{"{{ var.part_col }}"}, sharedPartitions, "shared partition slices must not be mutated")
	assert.Equal(t, map[string]string{"vacuum_max_snapshot_age_seconds": "{{ var.max_age }}"}, sharedProps, "shared property maps must not be mutated")
}
