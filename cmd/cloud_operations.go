package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/urfave/cli/v3"
)

const cloudAssetFlag = "asset"

type cloudOperationCall func(*bruincloud.APIClient, context.Context, map[string]any) (json.RawMessage, error)

func cloudOperation(name, usage string, flags []cli.Flag, fields map[string]string, destructive bool, call cloudOperationCall) *cli.Command {
	if destructive {
		flags = append(flags, &cli.BoolFlag{Name: "yes", Usage: "confirm this change"})
	}
	return &cli.Command{
		Name: name, Usage: usage, Flags: append([]cli.Flag{apiKeyFlag(), outputFlag()}, flags...),
		Action: func(ctx context.Context, c *cli.Command) error {
			if destructive && !c.Bool("yes") {
				return errors.New("confirm the change with --yes")
			}
			input := map[string]any{}
			for field, flag := range fields {
				if !c.IsSet(flag) {
					continue
				}
				value := c.Value(flag)
				for _, definition := range flags {
					if definition.Names()[0] == flag {
						if _, ok := definition.(*cli.StringSliceFlag); ok {
							value = c.StringSlice(flag)
						}
					}
				}
				input[field] = value
			}
			for _, definition := range flags {
				if flag, ok := definition.(*cli.IntFlag); ok && flag.Value != 0 && !c.IsSet(flag.Name) {
					for field, name := range fields {
						if name == flag.Name {
							input[field] = c.Int(name)
						}
					}
				}
			}
			client, err := newCloudClient(c)
			if err != nil {
				return err
			}

			if destructive {
				input["confirm"] = true
			}
			result, err := call(client, ctx, input)
			if err != nil {
				printError(err, c.String("output"), usage)
				return cli.Exit("", 1)
			}
			if c.String("output") != "json" {
				var content struct {
					Content string `json:"content"`
				}
				if json.Unmarshal(result, &content) == nil && content.Content != "" {
					fmt.Println(content.Content)
					return nil
				}
			}
			var pretty bytes.Buffer
			if err := json.Indent(&pretty, result, "", "  "); err != nil {
				return err
			}
			fmt.Println(pretty.String())
			return nil
		},
	}
}

func operationScope(run, asset bool) ([]cli.Flag, map[string]string) {
	flags := []cli.Flag{&cli.StringFlag{Name: "project-id", Aliases: []string{"p"}, Required: true, Usage: "project ID"}, &cli.StringFlag{Name: "pipeline", Required: true, Usage: "pipeline name"}}
	fields := map[string]string{"project": "project-id", "pipeline": "pipeline"}
	if run {
		flags = append(flags, &cli.StringFlag{Name: "run-id", Required: true, Usage: "run ID"})
		fields["run_id"] = "run-id"
	}
	if asset {
		flags = append(flags, &cli.StringFlag{Name: cloudAssetFlag, Required: true, Usage: "asset name"})
		fields[cloudAssetFlag] = cloudAssetFlag
	}
	return flags, fields
}

func cloudAssetHistory() *cli.Command {
	flags, fields := operationScope(false, true)
	flags = append(flags, &cli.IntFlag{Name: "limit", Value: 10, Usage: "maximum runs (1–10)"}, offsetFlag(), &cli.StringFlag{Name: "start-date", Usage: "range start"}, &cli.StringFlag{Name: "end-date", Usage: "range end"})
	fields["limit"], fields["offset"], fields["start_date"], fields["end_date"] = "limit", "offset", "start-date", "end-date"
	return cloudOperation("runs", "Show run history for one asset", flags, fields, false, (*bruincloud.APIClient).AssetHistory)
}

func cloudAssetLineage() *cli.Command {
	flags, fields := operationScope(false, true)
	flags = append(flags, &cli.StringFlag{Name: "direction", Usage: "upstream, downstream or both"}, &cli.IntFlag{Name: "depth", Value: 1, Usage: "traversal depth (1–5)"}, &cli.IntFlag{Name: "limit", Value: 100, Usage: "maximum nodes (1–500)"})
	fields["direction"], fields["depth"], fields["limit"] = "direction", "depth", "limit"
	return cloudOperation("lineage", "Traverse Cloud asset dependencies", flags, fields, false, (*bruincloud.APIClient).AssetLineage)
}

func cloudAssetHealth() *cli.Command {
	flags, fields := operationScope(false, true)
	flags = append(flags, &cli.StringFlag{Name: "start", Required: true, Usage: "interval start"}, &cli.StringFlag{Name: "end", Required: true, Usage: "interval end"}, &cli.BoolFlag{Name: "aggregate", Usage: "aggregate health slots"})
	fields["start"], fields["end"], fields["aggregate"] = "start", "end", "aggregate"
	return cloudOperation("health", "Show an asset's health timeline", flags, fields, false, (*bruincloud.APIClient).AssetHealth)
}

func cloudAssetHealthCreate() *cli.Command {
	flags, fields := operationScope(false, true)
	flags = append(flags, &cli.StringFlag{Name: "start", Required: true, Usage: "interval start"}, &cli.StringFlag{Name: "end", Required: true, Usage: "interval end"}, &cli.StringFlag{Name: "status", Required: true, Usage: "success or failed"}, &cli.StringFlag{Name: "note", Usage: "health note"})
	fields["start"], fields["end"], fields["status"], fields["note"] = "start", "end", "status", "note"
	return cloudOperation("health-create", "Record manual health without running the asset", flags, fields, true, (*bruincloud.APIClient).CreateHealthEntry)
}

func cloudAssetHealthDelete() *cli.Command {
	flags, fields := operationScope(true, false)
	return cloudOperation("health-delete", "Delete a manual health entry", flags, fields, true, (*bruincloud.APIClient).DeleteHealthEntry)
}

func cloudInstanceMetrics() *cli.Command {
	flags, fields := operationScope(true, false)
	flags = append(flags, &cli.StringFlag{Name: "step-id", Required: true, Usage: "step ID"}, &cli.IntFlag{Name: "try-number", Value: 1, Usage: "attempt number"})
	fields["step_id"], fields["try_number"] = "step-id", "try-number"
	return cloudOperation("metrics", "Show step CPU and memory metrics", flags, fields, false, (*bruincloud.APIClient).AssetMetrics)
}

func cloudAssetRerun() *cli.Command {
	flags, fields := operationScope(true, true)
	flags = append(flags, &cli.StringSliceFlag{Name: "step-id", Usage: "select steps; repeat for multiple"}, &cli.BoolFlag{Name: "downstream", Value: true, Usage: "rerun downstream assets (default true)"}, &cli.BoolFlag{Name: "upstream", Usage: "include upstream assets"})
	fields["step_ids"], fields["downstream"], fields["upstream"] = "step-id", "downstream", "upstream"
	return cloudOperation("rerun", "Rerun one asset or selected steps", flags, fields, true, (*bruincloud.APIClient).RerunAsset)
}

func cloudRunDelete() *cli.Command {
	flags, fields := operationScope(true, false)
	flags = append(flags, &cli.StringFlag{Name: "reason", Usage: "deletion reason"})
	fields["reason"] = "reason"
	return cloudOperation("delete", "Delete a terminal run", flags, fields, true, (*bruincloud.APIClient).DeleteRun)
}

func cloudRunNote() *cli.Command {
	flags, fields := operationScope(true, false)
	flags = append(flags, &cli.StringFlag{Name: "note", Required: true, Usage: "replacement note; empty clears it"})
	fields["note"] = "note"
	return cloudOperation("set-note", "Replace or clear an existing run's note", flags, fields, true, (*bruincloud.APIClient).UpdateRunNote)
}

func cloudRunTags() *cli.Command {
	return cloudOperation("tags", "List available run tags", []cli.Flag{&cli.StringSliceFlag{Name: "pipeline", Usage: "filter pipelines"}}, map[string]string{"pipelines": "pipeline"}, false, (*bruincloud.APIClient).RunTags)
}

func cloudMarkExternalDependency() *cli.Command {
	flags, fields := operationScope(true, true)
	flags = append(flags, &cli.StringFlag{Name: "dependency", Required: true, Usage: "external dependency name"}, &cli.StringFlag{Name: "status", Required: true, Usage: "success or failed"})
	fields["dependency"], fields["status"] = "dependency", "status"
	return cloudOperation("mark-dependency", "Mark an asset's external dependency", flags, fields, true, (*bruincloud.APIClient).MarkExternalDependency)
}

func cloudBackfillDelete() *cli.Command {
	return cloudBackfillOperation("delete", "Delete backfill tracking records, preserving runs", nil, (*bruincloud.APIClient).DeleteBackfill)
}

func cloudBackfillMark() *cli.Command {
	return cloudBackfillOperation("mark", "Mark all runs in a backfill", []cli.Flag{&cli.StringFlag{Name: "status", Required: true, Usage: "success or failed"}}, (*bruincloud.APIClient).MarkBackfill)
}

func cloudBackfillSkip() *cli.Command {
	return cloudBackfillOperation("skip-assets", "Skip assets in a backfill", []cli.Flag{&cli.StringSliceFlag{Name: cloudAssetFlag, Required: true, Usage: "asset names"}}, (*bruincloud.APIClient).SkipBackfillAssets)
}

func cloudBackfillOperation(name, usage string, flags []cli.Flag, call func(*bruincloud.APIClient, context.Context, string, map[string]any) (json.RawMessage, error)) *cli.Command {
	flags = append(flags, &cli.StringFlag{Name: "id", Required: true, Usage: "backfill ID"})
	return cloudOperation(name, usage, flags, map[string]string{"id": "id", "status": "status", "assets": cloudAssetFlag}, true, func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
		id := input["id"].(string)
		delete(input, "id")
		return call(client, ctx, id, input)
	})
}

func CloudSemanticModels() *cli.Command {
	return &cli.Command{Name: "semantic-models", Usage: "Discover and query the team's governed semantic models", Commands: []*cli.Command{
		cloudOperation("list", "List saved and repository semantic models", nil, nil, false, (*bruincloud.APIClient).SemanticModels),
		cloudOperation("get", "Get a semantic model definition by name", []cli.Flag{&cli.StringFlag{Name: "name", Required: true, Usage: "model name"}}, map[string]string{"name": "name"}, false, func(c *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
			name := input["name"].(string)
			delete(input, "name")
			return c.SemanticModel(ctx, name, input)
		}),
		cloudSemanticModelQuery(),
	}}
}

func cloudSemanticModelQuery() *cli.Command {
	flags := []cli.Flag{&cli.IntFlag{Name: "connection-set-id", Required: true, Usage: "connection set ID"}, &cli.StringFlag{Name: "model", Required: true, Usage: "model name"}, &cli.StringFlag{Name: "connection", Usage: "override the model's connection"}, &cli.StringSliceFlag{Name: "metric", Usage: "metric name; repeat for multiple"}, &cli.StringSliceFlag{Name: "dimension", Usage: "dimension or dimension:granularity"}, &cli.StringSliceFlag{Name: "filter", Usage: "semantic filter as JSON"}, &cli.StringSliceFlag{Name: "segment", Usage: "named segment"}, &cli.StringSliceFlag{Name: "sort", Usage: "name:asc or name:desc"}, &cli.IntFlag{Name: "limit", Value: 100, Usage: "maximum rows"}, &cli.BoolFlag{Name: "bypass-soft-limit", Usage: "confirm running above the soft cost limit"}}
	fields := map[string]string{"model": "model", "connection_set_id": "connection-set-id", "connection": "connection", "limit": "limit", "bypass_soft_limit": "bypass-soft-limit", "metrics": "metric", "dimensions": "dimension", "filters": "filter", "segments": "segment", "sort": "sort"}
	return cloudOperation("query", "Query governed metrics through Cloud", flags, fields, false, func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
		id := input["connection_set_id"].(int)
		if id <= 0 {
			return nil, errors.New("connection-set-id must be positive")
		}
		query := map[string]any{"model": input["model"], "limit": input["limit"]}
		for _, key := range []string{"metrics", "segments"} {
			if value, ok := input[key]; ok {
				query[key] = value
			}
		}
		if values, ok := input["dimensions"].([]string); ok {
			dimensions := []any{}
			for _, value := range values {
				dimension, err := parseSemanticDimensionRef(value)
				if err != nil {
					return nil, err
				}
				dimensions = append(dimensions, dimension)
			}
			query["dimensions"] = dimensions
		}
		if values, ok := input["filters"].([]string); ok {
			rawFilters, err := semanticFilterInputs(values)
			if err != nil {
				return nil, err
			}
			filters := []any{}
			for _, value := range rawFilters {
				var filter json.RawMessage
				if err := json.Unmarshal([]byte(value), &filter); err != nil {
					return nil, err
				}
				filters = append(filters, filter)
			}
			query["filters"] = filters
		}
		if values, ok := input["sort"].([]string); ok {
			sort := []any{}
			for _, value := range values {
				spec, err := parseSemanticSortSpec(value)
				if err != nil {
					return nil, err
				}
				sort = append(sort, spec)
			}
			query["sort"] = sort
		}
		body := map[string]any{"semantic_query": query}
		for _, key := range []string{"connection", "bypass_soft_limit"} {
			if value, ok := input[key]; ok {
				body[key] = value
			}
		}
		return client.SemanticQuery(ctx, strconv.Itoa(id), body)
	})
}

func cloudSearchFlags() ([]cli.Flag, map[string]string) {
	return []cli.Flag{projectFlag(), &cli.StringFlag{Name: "name", Usage: "name contains"}, &cli.IntFlag{Name: "limit", Value: 100, Usage: "maximum results"}, offsetFlag()}, map[string]string{"project": "project-id", "name": "name", "limit": "limit", "offset": "offset"}
}

func cloudPipelineSearch() *cli.Command {
	flags, fields := cloudSearchFlags()
	flags = append(flags, &cli.BoolFlag{Name: "has-schedule", Usage: "filter scheduled pipelines; use =false for unscheduled"}, &cli.BoolFlag{Name: "include-assets", Usage: "include assets"})
	fields["has_schedule"], fields["include_assets"] = "has-schedule", "include-assets"
	return cloudOperation("search", "Find pipelines with filtering and pagination", flags, fields, false, func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
		if _, ok := input["include_assets"]; !ok {
			input["include_assets"] = false
		}
		return client.SearchPipelines(ctx, input)
	})
}

func cloudAssetSearch() *cli.Command {
	flags, fields := cloudSearchFlags()
	flags = append(flags, pipelineFlag(), &cli.StringFlag{Name: "view", Usage: "summary or detail"})
	fields["pipeline"], fields["view"] = "pipeline", "view"
	return cloudOperation("search", "Find assets across Cloud pipelines", flags, fields, false, func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
		if _, ok := input["view"]; !ok {
			input["view"] = "summary"
		}
		return client.SearchAssets(ctx, input)
	})
}

func cloudInstanceSearch() *cli.Command {
	flags, fields := operationScope(true, false)
	flags = append(flags, &cli.StringFlag{Name: cloudAssetFlag, Usage: "exact asset name"}, &cli.StringFlag{Name: "status", Usage: "instance status"}, &cli.IntFlag{Name: "limit", Value: 100, Usage: "maximum results"}, offsetFlag())
	fields[cloudAssetFlag], fields["status"], fields["limit"], fields["offset"] = cloudAssetFlag, "status", "limit", "offset"
	return cloudOperation("search", "Filter and page assets in a run", flags, fields, false, (*bruincloud.APIClient).SearchInstances)
}

func cloudValidationErrorSearch() *cli.Command {
	flags := make([]cli.Flag, 0, 5)
	flags = append(flags, projectFlag(), &cli.IntFlag{Name: "limit", Value: 100, Usage: "maximum errors"}, offsetFlag())
	fields := map[string]string{"project": "project-id", "limit": "limit", "offset": "offset"}
	flags = append(flags, pipelineFlag(), &cli.StringFlag{Name: cloudAssetFlag, Usage: "asset name contains"})
	fields["pipeline"], fields[cloudAssetFlag] = "pipeline", cloudAssetFlag
	return cloudOperation("search-errors", "Filter pipeline validation errors", flags, fields, false, (*bruincloud.APIClient).SearchValidationErrors)
}

func cloudRunSearch() *cli.Command {
	flags := []cli.Flag{projectFlag(), pipelineFlag(), &cli.StringSliceFlag{Name: "pipelines", Usage: "pipeline names; repeat for multiple"}, &cli.StringSliceFlag{Name: "tag", Usage: "filter run tags"}, &cli.StringFlag{Name: "status", Usage: "run status"}, &cli.StringFlag{Name: "start-date", Usage: "range start"}, &cli.StringFlag{Name: "end-date", Usage: "range end"}, limitFlag(), offsetFlag()}
	fields := map[string]string{"project": "project-id", "pipeline": "pipeline", "pipelines": "pipelines", "tags": "tag", "status": "status", "start_date": "start-date", "end_date": "end-date", "limit": "limit", "offset": "offset"}
	return cloudOperation("search", "Filter runs across pipelines and projects", flags, fields, false, func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
		if pipeline, ok := input["pipeline"].(string); ok {
			pipelines, _ := input["pipelines"].([]string)
			input["pipelines"] = append(pipelines, pipeline)
			delete(input, "pipeline")
		}
		return client.SearchRuns(ctx, input)
	})
}

func cloudLogFlags() []cli.Flag {
	return []cli.Flag{&cli.IntFlag{Name: "page", Value: 1, Usage: "log page"}, &cli.IntFlag{Name: "page-size", Value: 100, Usage: "lines per page (1–500)"}, &cli.StringFlag{Name: "order", Value: "desc", Usage: "page selection: desc (newest first) or asc (oldest first)"}, &cli.BoolFlag{Name: "latest-attempt", Usage: "resolve the step's latest attempt; cannot combine with try-number"}}
}

func cloudLogOptions(c *cli.Command) (bruincloud.LogOptions, error) {
	opts := bruincloud.LogOptions{Page: c.Int("page"), PageSize: c.Int("page-size"), Order: c.String("order"), LatestAttempt: c.Bool("latest-attempt")}
	if opts.Page < 1 || opts.PageSize < 1 || opts.PageSize > 500 || (opts.Order != "asc" && opts.Order != "desc") {
		return opts, errors.New("use a positive page, page-size 1–500, and order asc or desc")
	}
	if opts.LatestAttempt && c.IsSet("try-number") {
		return opts, errors.New("latest-attempt cannot be combined with try-number")
	}
	return opts, nil
}
