package bruincloud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

func (c *APIClient) operationJSON(ctx context.Context, method, path string, input map[string]any) (json.RawMessage, error) {
	var body any = input
	if method == http.MethodGet {
		query := url.Values{}
		for key, value := range input {
			if values, ok := value.([]string); ok {
				for _, value := range values {
					query.Add(key+"[]", value)
				}
			} else if boolean, ok := value.(bool); ok {
				if boolean {
					query.Set(key, "1")
				} else {
					query.Set(key, "0")
				}
			} else {
				query.Set(key, fmt.Sprint(value))
			}
		}
		if len(query) > 0 {
			path += "?" + query.Encode()
		}
		body = nil
	}
	var result json.RawMessage
	err := c.doRequest(ctx, method, path, body, &result)
	return result, err
}

func (c *APIClient) AssetHistory(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/asset-runs", input)
}

func (c *APIClient) AssetLineage(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/asset-lineage", input)
}

func (c *APIClient) AssetHealth(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/asset-health", input)
}

func (c *APIClient) CreateHealthEntry(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/asset-health/manual-entries", input)
}

func (c *APIClient) DeleteHealthEntry(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodDelete, "/asset-health/manual-entries", input)
}

func (c *APIClient) AssetMetrics(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/asset-instance-metrics", input)
}

func (c *APIClient) RerunAsset(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/rerun-asset", input)
}

func (c *APIClient) DeleteRun(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodDelete, "/pipeline-run", input)
}

func (c *APIClient) RunTags(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/run-tags", input)
}

func (c *APIClient) SearchRuns(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/pipeline-runs", input)
}

func (c *APIClient) SearchPipelines(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/pipelines", input)
}

func (c *APIClient) SearchAssets(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	if name, ok := input["name"]; ok {
		input["asset_name"] = name
		delete(input, "name")
	}
	if pipeline, ok := input["pipeline"]; ok {
		input["name"] = pipeline
		delete(input, "pipeline")
	}
	return c.operationJSON(ctx, http.MethodGet, "/pipeline-assets", input)
}

func (c *APIClient) SearchInstances(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/asset-instances-for-run", input)
}

func (c *APIClient) SearchValidationErrors(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/pipeline-validation-errors", input)
}

func (c *APIClient) ConnectionTypes(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/connection-types", input)
}

func (c *APIClient) DashboardGuide(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/dashboards/guide", input)
}

func (c *APIClient) DeleteBackfill(ctx context.Context, id string, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodDelete, "/backfills/"+url.PathEscape(id), input)
}

func (c *APIClient) MarkBackfill(ctx context.Context, id string, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/backfills/"+url.PathEscape(id)+"/mark", input)
}

func (c *APIClient) SkipBackfillAssets(ctx context.Context, id string, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/backfills/"+url.PathEscape(id)+"/skip-assets", input)
}

func (c *APIClient) SemanticModels(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/semantic-models", input)
}

func (c *APIClient) SemanticModel(ctx context.Context, name string, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/semantic-models/"+url.PathEscape(name), input)
}

func (c *APIClient) SemanticQuery(ctx context.Context, id string, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/connection-sets/"+url.PathEscape(id)+"/query", input)
}

func (c *APIClient) UpdateRunNote(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPatch, "/pipeline-run", input)
}

type LogOptions struct {
	Page          int
	PageSize      int
	Order         string
	LatestAttempt bool
}

func (c *APIClient) MarkExternalDependency(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	project, pipeline, runID, asset, dependency := fmt.Sprint(input["project"]), fmt.Sprint(input["pipeline"]), fmt.Sprint(input["run_id"]), fmt.Sprint(input["asset"]), fmt.Sprint(input["dependency"])
	status := fmt.Sprint(input["status"])
	if status != "success" && status != "failed" {
		return nil, errors.New("status must be success or failed")
	}
	result, err := c.GetInstance(ctx, project, pipeline, runID, asset)
	if err != nil {
		return nil, err
	}
	var response struct {
		AssetInstance struct {
			Steps struct {
				Prerequisites []struct {
					Name     string `json:"name"`
					Instance struct {
						TaskID string `json:"taskId"`
					} `json:"instance"`
				} `json:"prerequisites"`
			} `json:"steps"`
		} `json:"asset_instance"`
	}
	if err := json.Unmarshal(result, &response); err != nil {
		return nil, err
	}
	for _, prerequisite := range response.AssetInstance.Steps.Prerequisites {
		if prerequisite.Name == dependency && prerequisite.Instance.TaskID != "" {
			err := c.MarkAssetInstancesStatus(ctx, project, pipeline, runID, []string{prerequisite.Instance.TaskID}, status)
			return json.RawMessage(`{"success":true}`), err
		}
	}
	return nil, fmt.Errorf("external dependency %q not found for asset %q", dependency, asset)
}
