package bruincloud

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

const (
	defaultBaseURL      = "https://cloud.getbruin.com/api/v1"
	defaultRetryMax     = 3
	defaultRetryWaitMin = 1 * time.Second
	defaultRetryWaitMax = 10 * time.Second
)

// APIClient is the HTTP client for the Bruin Cloud API.
type APIClient struct {
	baseURL    string
	apiKey     string
	team       string
	httpClient *http.Client
}

// SetTeam makes requests act on the given team (company prefix) via the
// X-Bruin-Team header, instead of the token owner's current team.
func (c *APIClient) SetTeam(team string) {
	c.team = team
}

// NewAPIClient creates a new API client with the given API key.
func NewAPIClient(apiKey string) *APIClient {
	rc := retryablehttp.NewClient()
	rc.Logger = nil
	rc.RetryMax = defaultRetryMax
	rc.RetryWaitMin = defaultRetryWaitMin
	rc.RetryWaitMax = defaultRetryWaitMax
	rc.CheckRetry = retryOn429
	// Preserve the final response (body + status) when retries are exhausted so
	// doRequest can surface the upstream APIError instead of an opaque "giving
	// up after N attempts" message.
	rc.ErrorHandler = retryablehttp.PassthroughErrorHandler
	baseURL := defaultBaseURL
	if v := os.Getenv("BRUIN_CLOUD_BASE_URL"); v != "" {
		baseURL = v
	}
	return &APIClient{
		baseURL:    baseURL,
		apiKey:     apiKey,
		httpClient: rc.StandardClient(),
	}
}

// retryOn429 retries only on HTTP 429 Too Many Requests. Other error statuses
// (including 5xx) are returned to the caller unchanged — 429 is the only
// status the server signals as explicitly retryable, and the default backoff
// respects the Retry-After header automatically.
func retryOn429(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
		return true, nil
	}
	return false, err
}

// doRequest performs an HTTP request and unmarshals the response.
func (c *APIClient) doRequest(ctx context.Context, method, path string, body any, result any) error {
	var bodyReader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("failed to marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Accept", "application/json")
	if c.team != "" {
		req.Header.Set("X-Bruin-Team", c.team)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		apiErr := &APIError{StatusCode: resp.StatusCode}
		if err := json.Unmarshal(respBody, apiErr); err != nil {
			apiErr.Message = fmt.Sprintf("API error (HTTP %d): %s", resp.StatusCode, string(respBody))
		}
		if apiErr.Message == "" {
			apiErr.Message = fmt.Sprintf("API error (HTTP %d)", resp.StatusCode)
		}
		return apiErr
	}

	if result != nil {
		if err := json.Unmarshal(respBody, result); err != nil {
			return fmt.Errorf("failed to parse response: %w", err)
		}
	}

	return nil
}

// --- Teams ---

// ListTeams returns the teams the token can act on. Unlike the other endpoints
// it needs no --team: it's how you discover the company_prefixes to pass there.
func (c *APIClient) ListTeams(ctx context.Context) ([]Team, error) {
	var resp struct {
		Teams []Team `json:"teams"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/teams", nil, &resp)
	return resp.Teams, err
}

// ListTeamRoles returns the roles that can be given in the team, with their permissions.
func (c *APIClient) ListTeamRoles(ctx context.Context) ([]TeamRole, error) {
	var resp struct {
		Roles []TeamRole `json:"roles"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/team/roles", nil, &resp)
	return resp.Roles, err
}

func (c *APIClient) GetTokenPermissions(ctx context.Context) (*TokenPermissions, error) {
	var resp TokenPermissions
	if err := c.doRequest(ctx, http.MethodGet, "/permissions", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *APIClient) ListPermissions(ctx context.Context) ([]Permission, error) {
	var resp struct {
		Permissions []Permission `json:"permissions"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/permissions/catalog", nil, &resp)
	return resp.Permissions, err
}

// ListTeamMembers returns everyone in the team with their role. It needs a personal API token.
func (c *APIClient) ListTeamMembers(ctx context.Context) ([]TeamMember, error) {
	var resp struct {
		Members []TeamMember `json:"members"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/team/members", nil, &resp)
	return resp.Members, err
}

// AddTeamMembers adds people to the team, like the Add Member form. It needs a personal token with team:member:manage.
func (c *APIClient) AddTeamMembers(ctx context.Context, body map[string]any) (*AddTeamMembersResult, error) {
	var resp AddTeamMembersResult
	if err := c.doRequest(ctx, http.MethodPost, "/team/members", body, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListTeamGroups returns the team's groups. It needs a personal token with team:member:manage.
func (c *APIClient) ListTeamGroups(ctx context.Context) ([]TeamGroup, error) {
	var resp struct {
		Groups []TeamGroup `json:"groups"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/team/groups", nil, &resp)
	return resp.Groups, err
}

// SaveTeamGroup creates a group (id 0) or changes one. Fields left out of changes stay as they are;
// "role" set to nil takes the group's role away.
func (c *APIClient) SaveTeamGroup(ctx context.Context, id int, changes map[string]any) (*TeamGroup, error) {
	var resp struct {
		Group TeamGroup `json:"group"`
	}
	method, path := http.MethodPost, "/team/groups"
	if id > 0 {
		method, path = http.MethodPut, fmt.Sprintf("/team/groups/%d", id)
	}
	if err := c.doRequest(ctx, method, path, changes, &resp); err != nil {
		return nil, err
	}
	return &resp.Group, nil
}

// DeleteTeamGroup deletes a group; its members stay in the team.
func (c *APIClient) DeleteTeamGroup(ctx context.Context, id int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/team/groups/%d", id), nil, nil)
}

// --- Projects ---

func (c *APIClient) ListProjects(ctx context.Context) ([]Project, error) {
	var projects []Project
	err := c.doRequest(ctx, http.MethodGet, "/projects", nil, &projects)
	return projects, err
}

// CreateProjectInput connects a Git repository as a project; without GitToken it uses the GitHub App.
type CreateProjectInput struct {
	Name       string `json:"name"`
	RepoURL    string `json:"repo_url"`
	RepoBranch string `json:"repo_branch,omitempty"`
	GitToken   string `json:"git_token,omitempty"`
	Provider   string `json:"provider,omitempty"`
	DoNotParse bool   `json:"do_not_parse"`
}

type CreateProjectResult struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	RepoURL    string `json:"repo_url"`
	RepoBranch string `json:"repo_branch"`
	Provider   string `json:"provider"`
}

func (c *APIClient) CreateProject(ctx context.Context, input CreateProjectInput) (*CreateProjectResult, error) {
	var result CreateProjectResult
	if err := c.doRequest(ctx, http.MethodPost, "/projects", input, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// --- Pipelines ---

func (c *APIClient) ListPipelines(ctx context.Context) ([]Pipeline, error) {
	var pipelines []Pipeline
	err := c.doRequest(ctx, http.MethodGet, "/pipelines", nil, &pipelines)
	return pipelines, err
}

func (c *APIClient) GetPipeline(ctx context.Context, project, name string) (*Pipeline, error) {
	params := url.Values{}
	params.Set("project", project)
	params.Set("name", name)
	var resp struct {
		Data Pipeline `json:"data"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/pipeline?"+params.Encode(), nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Data, nil
}

func (c *APIClient) DeletePipeline(ctx context.Context, project, pipeline string) error {
	params := url.Values{}
	params.Set("project", project)
	params.Set("pipeline", pipeline)
	return c.doRequest(ctx, http.MethodDelete, "/pipeline?"+params.Encode(), nil, nil)
}

func (c *APIClient) EnablePipeline(ctx context.Context, project, pipeline string) error {
	body := map[string]any{
		"pipelines": []map[string]string{
			{"project": project, "pipeline": pipeline},
		},
	}
	return c.doRequest(ctx, http.MethodPost, "/enable-pipelines", body, nil)
}

func (c *APIClient) DisablePipeline(ctx context.Context, project, pipeline string) error {
	body := map[string]any{
		"pipelines": []map[string]string{
			{"project": project, "pipeline": pipeline},
		},
	}
	return c.doRequest(ctx, http.MethodPost, "/disable-pipelines", body, nil)
}

func (c *APIClient) GetPipelineErrors(ctx context.Context) ([]json.RawMessage, error) {
	var errors []json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, "/pipeline-validation-errors", nil, &errors)
	return errors, err
}

// --- Runs ---

func (c *APIClient) ListRuns(ctx context.Context, project, pipeline string, limit, offset int, status string) ([]PipelineRun, error) {
	params := url.Values{}
	params.Set("project", project)
	params.Set("name", pipeline)
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		params.Set("offset", strconv.Itoa(offset))
	}
	if status != "" {
		params.Set("status", status)
	}
	runs := []PipelineRun{}
	err := c.doRequest(ctx, http.MethodGet, "/pipeline-runs?"+params.Encode(), nil, &runs)
	return runs, err
}

func (c *APIClient) GetRun(ctx context.Context, project, pipeline, runID string) (*PipelineRun, error) {
	params := url.Values{}
	params.Set("project", project)
	params.Set("name", pipeline)
	params.Set("run_id", runID)
	var resp struct {
		Data PipelineRun `json:"data"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/pipeline-run?"+params.Encode(), nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Data, nil
}

// TriggerRunOptions holds the optional parameters the trigger endpoint accepts.
type TriggerRunOptions struct {
	Priority       *int
	RunID          string
	AssetOverrides map[string]any
	Assets         []string
	Downstream     bool
	FullRefresh    bool
	Split          string
	ChunkSize      int
	Variables      map[string]any
	Note           string
	Tags           []string
}

// encodeRunNote serializes the run note and tags into the single note field the Cloud expects.
func encodeRunNote(note string, tags []string) string {
	if note == "" && len(tags) == 0 {
		return ""
	}
	if tags == nil {
		tags = []string{}
	}
	b, err := json.Marshal(struct {
		Note string   `json:"note"`
		Tags []string `json:"tags"`
	}{Note: note, Tags: tags})
	if err != nil {
		return ""
	}
	return string(b)
}

// TriggerRunResult holds the response from the trigger endpoint. A normal run
// returns RunID; a backfill (triggered with a split) returns MultipleActionID
// and a URL to track the backfill in the dashboard.
type TriggerRunResult struct {
	Message          string `json:"message"`
	Project          string `json:"project"`
	Pipeline         string `json:"pipeline"`
	RunID            string `json:"run_id"`
	MultipleActionID string `json:"multiple_action_id"`
	Split            string `json:"split"`
	ChunkSize        int    `json:"chunk_size"`
	URL              string `json:"url"`
}

// TriggerRun triggers a pipeline run for the given date range.
func (c *APIClient) TriggerRun(ctx context.Context, project, pipeline, startDate, endDate string, opts TriggerRunOptions) (*TriggerRunResult, error) {
	body := map[string]any{
		"project":    project,
		"pipeline":   pipeline,
		"start_date": startDate,
		"end_date":   endDate,
	}
	if opts.Priority != nil {
		body["priority"] = *opts.Priority
	}
	if opts.RunID != "" {
		body["run_id"] = opts.RunID
	}
	if len(opts.AssetOverrides) > 0 {
		body["asset_overrides"] = opts.AssetOverrides
	}
	if len(opts.Assets) > 0 {
		body["assets"] = opts.Assets
	}
	if opts.Downstream {
		body["downstream"] = true
	}
	if opts.FullRefresh {
		body["full_refresh"] = true
	}
	if opts.Split != "" {
		body["split"] = opts.Split
		chunkSize := opts.ChunkSize
		if chunkSize < 1 {
			chunkSize = 1
		}
		body["chunk_size"] = chunkSize
	}
	if len(opts.Variables) > 0 {
		body["variables"] = opts.Variables
	}
	if note := encodeRunNote(opts.Note, opts.Tags); note != "" {
		body["note"] = note
	}
	var result TriggerRunResult
	if err := c.doRequest(ctx, http.MethodPost, "/trigger-pipeline-run", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) RerunRun(ctx context.Context, project, pipeline, runID string, onlyFailed bool) error {
	body := map[string]any{
		"only_failed": onlyFailed,
		"pipeline_runs": []map[string]string{
			{
				"project":  project,
				"pipeline": pipeline,
				"run_id":   runID,
			},
		},
	}
	return c.doRequest(ctx, http.MethodPost, "/rerun-pipeline-runs", body, nil)
}

func (c *APIClient) MarkRunStatus(ctx context.Context, project, pipeline, runID, status string) error {
	body := map[string]any{
		"status": status,
		"pipeline_runs": []map[string]string{
			{
				"project":  project,
				"pipeline": pipeline,
				"run_id":   runID,
			},
		},
	}
	return c.doRequest(ctx, http.MethodPost, "/mark-pipeline-runs-status", body, nil)
}

func (c *APIClient) MarkAssetInstancesStatus(ctx context.Context, project, pipeline, runID string, assetInstanceIDs []string, status string) error {
	body := map[string]any{
		"status": status,
		"pipeline_runs": []map[string]string{
			{
				"project":  project,
				"pipeline": pipeline,
				"run_id":   runID,
			},
		},
		"asset_instance_ids": assetInstanceIDs,
	}
	return c.doRequest(ctx, http.MethodPost, "/mark-asset-instances", body, nil)
}

func (c *APIClient) GetLatestRun(ctx context.Context, project, pipeline string) (*PipelineRun, error) {
	runs, err := c.ListRuns(ctx, project, pipeline, 1, 0, "")
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, fmt.Errorf("no runs found for pipeline '%s' in project '%s'", pipeline, project)
	}
	return &runs[0], nil
}

// --- Backfills ---

// ListBackfills returns the most recent backfills, optionally filtered by project and pipeline.
func (c *APIClient) ListBackfills(ctx context.Context, project, pipeline string, limit int) ([]Backfill, error) {
	params := url.Values{}
	if project != "" {
		params.Set("project", project)
	}
	if pipeline != "" {
		params.Set("pipeline", pipeline)
	}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	path := "/backfills"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var backfills []Backfill
	err := c.doRequest(ctx, http.MethodGet, path, nil, &backfills)
	return backfills, err
}

// GetBackfillRuns returns the individual runs that make up a single backfill.
func (c *APIClient) GetBackfillRuns(ctx context.Context, multipleActionID string, limit, offset int) ([]BackfillRun, error) {
	params := url.Values{}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		params.Set("offset", strconv.Itoa(offset))
	}
	path := "/backfills/" + url.PathEscape(multipleActionID) + "/runs"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var runs []BackfillRun
	err := c.doRequest(ctx, http.MethodGet, path, nil, &runs)
	return runs, err
}

// --- Assets ---

func (c *APIClient) ListAssets(ctx context.Context, project, pipeline string) ([]Asset, error) {
	params := url.Values{}
	params.Set("project", project)
	params.Set("name", pipeline)
	var assets []Asset
	err := c.doRequest(ctx, http.MethodGet, "/pipeline-assets?"+params.Encode(), nil, &assets)
	return assets, err
}

func (c *APIClient) GetAsset(ctx context.Context, project, pipeline, asset string) (*Asset, error) {
	params := url.Values{}
	params.Set("project", project)
	params.Set("pipeline", pipeline)
	params.Set("asset", asset)
	var a Asset
	err := c.doRequest(ctx, http.MethodGet, "/asset?"+params.Encode(), nil, &a)
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// --- Instances ---

func (c *APIClient) ListInstances(ctx context.Context, project, pipeline, runID string) (json.RawMessage, error) {
	body := map[string]string{
		"project":  project,
		"pipeline": pipeline,
		"run_id":   runID,
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, "/asset-instances-for-run", body, &result)
	return result, err
}

func (c *APIClient) ListInstancesParsed(ctx context.Context, project, pipeline, runID string) (*AssetInstanceResponse, error) {
	body := map[string]string{
		"project":  project,
		"pipeline": pipeline,
		"run_id":   runID,
	}
	var result AssetInstanceResponse
	err := c.doRequest(ctx, http.MethodPost, "/asset-instances-for-run", body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) GetInstance(ctx context.Context, project, pipeline, runID, assetName string) (json.RawMessage, error) {
	body := map[string]string{
		"project":    project,
		"pipeline":   pipeline,
		"run_id":     runID,
		"asset_name": assetName,
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, "/asset-instance-details", body, &result)
	return result, err
}

func (c *APIClient) GetInstanceParsed(ctx context.Context, project, pipeline, runID, assetName string) (*AssetInstanceInfo, error) {
	body := map[string]string{
		"project":    project,
		"pipeline":   pipeline,
		"run_id":     runID,
		"asset_name": assetName,
	}
	var result struct {
		AssetInstance AssetInstanceInfo `json:"asset_instance"`
	}
	if err := c.doRequest(ctx, http.MethodPost, "/asset-instance-details", body, &result); err != nil {
		return nil, err
	}
	return &result.AssetInstance, nil
}

func (c *APIClient) GetInstanceLogs(ctx context.Context, project, pipeline, runID, stepID string, tryNumber int, options ...LogOptions) (json.RawMessage, error) {
	body := map[string]any{
		"project":    project,
		"pipeline":   pipeline,
		"run_id":     runID,
		"step_id":    stepID,
		"try_number": tryNumber,
	}
	if len(options) > 0 {
		opt := options[0]
		body["page"], body["page_size"], body["order"] = opt.Page, opt.PageSize, opt.Order
		if opt.LatestAttempt {
			delete(body, "try_number")
			body["latest_attempt"] = true
		}
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, "/asset-instance-logs", body, &result)
	return result, err
}

// --- Glossary ---

func (c *APIClient) ListGlossaryEntities(ctx context.Context) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, "/glossary-entities", nil, &result)
	return result, err
}

func (c *APIClient) GetGlossaryEntity(ctx context.Context, project, entityName string) (json.RawMessage, error) {
	body := map[string]string{
		"project":     project,
		"entity_name": entityName,
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, "/glossary-entity-details", body, &result)
	return result, err
}

// --- Agents ---

// ActAsAgent exchanges the caller's own token for a short-lived token owned by the agent.
func (c *APIClient) ActAsAgent(ctx context.Context, agentID int) (*ActAsAgentResult, error) {
	var result ActAsAgentResult
	if err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/act-as", agentID), nil, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) ListAgents(ctx context.Context) ([]Agent, error) {
	var resp struct {
		Agents []Agent `json:"agents"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/agents", nil, &resp)
	return resp.Agents, err
}

// GetAgentUsageStats returns AI-usage aggregates across the agents the token can
// see. Pass startDate+endDate (YYYY-MM-DD) for an explicit window, else the last
// days (0 = server default). The payload is nested and returned raw.
func (c *APIClient) GetAgentUsageStats(ctx context.Context, startDate, endDate string, days int) (json.RawMessage, error) {
	params := url.Values{}
	if startDate != "" {
		params.Set("startDate", startDate)
	}
	if endDate != "" {
		params.Set("endDate", endDate)
	}
	if days > 0 {
		params.Set("days", strconv.Itoa(days))
	}
	path := "/agents/usage-stats"
	if len(params) > 0 {
		path += "?" + params.Encode()
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, path, nil, &result)
	return result, err
}

// ListAgentConnections returns the connection names and types available to the
// agent (from its dev-env secret) — names/types only, never credentials. Use it
// to pick a connection the agent can actually query.
func (c *APIClient) ListAgentConnections(ctx context.Context, agentID int) ([]AgentConnection, error) {
	var resp struct {
		Connections []AgentConnection `json:"connections"`
	}
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/connections", agentID), nil, &resp)
	return resp.Connections, err
}

// AddAgentConnection adds a connection (type + name + config) to the agent's
// connection set and returns the resulting connections — names/types only,
// never credentials. The config carries the credential values and is sent to
// the server, not logged.
func (c *APIClient) AddAgentConnection(ctx context.Context, agentID int, connType, name string, config map[string]any) ([]AgentConnection, error) {
	body := map[string]any{"type": connType, "name": name, "config": config}
	var resp struct {
		Connections []AgentConnection `json:"connections"`
	}
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/connections", agentID), body, &resp)
	return resp.Connections, err
}

// ConnectionSetQueryResult is the columnar result of running a query against a
// connection in a connection set via the cloud query endpoint.
type ConnectionSetQueryResult struct {
	Columns     []string        `json:"columns"`
	ColumnTypes []string        `json:"column_types"`
	Rows        [][]interface{} `json:"rows"`
	RenderedSQL string          `json:"rendered_sql"`
}

// RunConnectionSetQuery runs a read-only SQL query against the named connection
// in the connection set, server-side via the query service, and returns the
// columnar result. The SQL is sent verbatim — cloud query mode does not accept
// template variables. A non-2xx response (e.g. a query error or a non-read-only
// statement) surfaces as an *APIError.
func (c *APIClient) RunConnectionSetQuery(ctx context.Context, connectionSetID int, connection, query string, bypassSoftLimit bool) (*ConnectionSetQueryResult, error) {
	body := map[string]any{"connection": connection, "query": query}
	if bypassSoftLimit {
		body["bypass_soft_limit"] = true
	}
	var raw json.RawMessage
	if err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/connection-sets/%d/query", connectionSetID), body, &raw); err != nil {
		return nil, err
	}

	// Decode row cells as json.Number so integers beyond 2^53 keep full precision
	// (default decoding would round them to float64).
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var result ConnectionSetQueryResult
	if err := dec.Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to parse query result: %w", err)
	}
	return &result, nil
}

// RequestConnection posts an "add connection" card to the thread's in-flight
// message pair. The cloud endpoint resolves the pair itself, so only the thread
// is addressed here. connectionTypes may be empty.
func (c *APIClient) RequestConnection(ctx context.Context, agentID, threadID int, reason string, connectionTypes []string) error {
	body := map[string]any{"reason": reason}
	if len(connectionTypes) > 0 {
		body["connection_types"] = connectionTypes
	}
	return c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/threads/%d/connection-request", agentID, threadID), body, nil)
}

// CreateAgent creates a new agent. Optional fields are omitted when empty so the
// server applies its defaults (null description/prompt, "team" visibility).
func (c *APIClient) CreateAgent(ctx context.Context, name, description, systemPrompt, visibility string) (*Agent, error) {
	body := map[string]any{"name": name}
	if description != "" {
		body["description"] = description
	}
	if systemPrompt != "" {
		body["system_prompt"] = systemPrompt
	}
	if visibility != "" {
		body["visibility"] = visibility
	}
	var result Agent
	err := c.doRequest(ctx, http.MethodPost, "/agents", body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// GetAgent returns a single agent's details.
func (c *APIClient) GetAgent(ctx context.Context, agentID int) (*Agent, error) {
	var result Agent
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d", agentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// UpdateAgent patches an agent with the given fields. The caller decides which
// fields to include (based on which flags were set), so an explicit empty value
// is sent and can clear a field.
func (c *APIClient) UpdateAgent(ctx context.Context, agentID int, fields map[string]any) (*Agent, error) {
	var result Agent
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/agents/%d", agentID), fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteAgent deletes an agent and cascades to what it owns (scheduled agents,
// dashboards, threads), revoking its Cloud-CLI token. Requires an owner or team admin.
func (c *APIClient) DeleteAgent(ctx context.Context, agentID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/agents/%d", agentID), nil, nil)
}

// ListAgentMcpServers returns the agent's current external MCP server picks
// along with the supported kinds and the connections eligible for each.
func (c *APIClient) ListAgentMcpServers(ctx context.Context, agentID int) (*AgentMcpServersResponse, error) {
	var result AgentMcpServersResponse
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/mcp-servers", agentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// SetAgentMcpServers replaces the agent's external MCP picks with the given set.
// This is a full replace: any kind not in servers is detached.
func (c *APIClient) SetAgentMcpServers(ctx context.Context, agentID int, servers []AgentMcpServer) (*Agent, error) {
	return c.UpdateAgent(ctx, agentID, map[string]any{"mcp_integrations": servers})
}

// SendAgentMessage posts a message; outputSchema (new threads only) makes the agent answer with matching structured_output.
func (c *APIClient) SendAgentMessage(ctx context.Context, agentID int, message string, threadID *int, outputSchema json.RawMessage) (json.RawMessage, error) {
	body := map[string]any{
		"message": message,
	}
	if threadID != nil {
		body["thread_id"] = *threadID
	}
	if len(outputSchema) > 0 {
		body["output_schema"] = outputSchema
	}
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/messages", agentID), body, &result)
	return result, err
}

func (c *APIClient) GetAgentMessageStatus(ctx context.Context, agentID, threadID, messageID int) (*AgentMessage, error) {
	var resp struct {
		Data AgentMessage `json:"data"`
	}
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/threads/%d/messages/%d", agentID, threadID, messageID), nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Data, nil
}

// SteerAgentMessage sends a follow-up into a running message. id is an optional
// UUID that makes retries idempotent; the server generates one when empty.
func (c *APIClient) SteerAgentMessage(ctx context.Context, agentID, threadID, messagePairID int, message, id string) (*AgentSteer, error) {
	body := map[string]any{"message": message}
	if id != "" {
		body["id"] = id
	}
	var result AgentSteer
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/threads/%d/messages/%d/steer", agentID, threadID, messagePairID), body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) StopAgentMessage(ctx context.Context, agentID, threadID, messagePairID int) (*StopAgentMessageResponse, error) {
	var result StopAgentMessageResponse
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/agents/%d/threads/%d/messages/%d/stop", agentID, threadID, messagePairID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) ListAgentThreads(ctx context.Context, agentID int, limit, offset int, archived bool) ([]AgentThread, error) {
	params := url.Values{}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		params.Set("offset", strconv.Itoa(offset))
	}
	if archived {
		params.Set("archived", "true")
	}
	path := fmt.Sprintf("/agents/%d/threads", agentID)
	if len(params) > 0 {
		path += "?" + params.Encode()
	}
	var resp struct {
		Threads []AgentThread `json:"threads"`
	}
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	return resp.Threads, err
}

// ListAgentQueries pages through every query the team's agents ran that the
// token can read, newest message first.
func (c *APIClient) ListAgentQueries(ctx context.Context, opts ListAgentQueriesOptions) (*AgentQueriesPage, error) {
	params := url.Values{}
	for key, value := range map[string]int{"agent_id": opts.AgentID, "thread_id": opts.ThreadID, "limit": opts.Limit, "before": opts.Before} {
		if value > 0 {
			params.Set(key, strconv.Itoa(value))
		}
	}
	for key, value := range map[string]string{"since": opts.Since, "until": opts.Until} {
		if value != "" {
			params.Set(key, value)
		}
	}
	path := "/queries"
	if len(params) > 0 {
		path += "?" + params.Encode()
	}
	var raw json.RawMessage
	if err := c.doRequest(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}

	// Decode row cells as json.Number so integers beyond 2^53 keep full precision.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var page AgentQueriesPage
	if err := dec.Decode(&page); err != nil {
		return nil, fmt.Errorf("failed to parse queries: %w", err)
	}
	return &page, nil
}

// UpdateAgentThread renames a thread (title) and/or archives it (archived); the
// server also unpins an archived thread.
func (c *APIClient) UpdateAgentThread(ctx context.Context, agentID, threadID int, fields map[string]any) (*AgentThread, error) {
	var result AgentThread
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/agents/%d/threads/%d", agentID, threadID), fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteAgentThread soft-deletes a chat thread (mirroring the UI).
func (c *APIClient) DeleteAgentThread(ctx context.Context, agentID, threadID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/agents/%d/threads/%d", agentID, threadID), nil, nil)
}

func (c *APIClient) GetAgentPrompt(ctx context.Context, agentID int) (*AgentPrompt, error) {
	var result AgentPrompt
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/prompt", agentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) SetAgentPrompt(ctx context.Context, agentID int, systemPrompt string) (*AgentPrompt, error) {
	body := map[string]any{"system_prompt": systemPrompt}
	var result AgentPrompt
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/agents/%d/prompt", agentID), body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) GetAgentMemory(ctx context.Context, agentID int) (*AgentMemory, error) {
	var result AgentMemory
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/memory", agentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// SetAgentMemory replaces the agent's memory. A nil memory clears it (sends JSON null).
func (c *APIClient) SetAgentMemory(ctx context.Context, agentID int, memory *string) (*AgentMemory, error) {
	body := map[string]any{"memory": memory}
	var result AgentMemory
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/agents/%d/memory", agentID), body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// ExportThread returns a chat thread as the canonical versioned JSON export.
// The shape is server-defined, so the raw JSON is returned verbatim.
func (c *APIClient) ExportThread(ctx context.Context, agentID, threadID int) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/agents/%d/threads/%d/export", agentID, threadID), nil, &result)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (c *APIClient) ListAgentMessages(ctx context.Context, agentID, threadID int, limit, offset int) ([]AgentMessage, error) {
	messages, _, err := c.ListAgentMessagesWithTotal(ctx, agentID, threadID, limit, offset)
	return messages, err
}

// ListAgentMessagesWithTotal also returns the thread's total message count.
func (c *APIClient) ListAgentMessagesWithTotal(ctx context.Context, agentID, threadID int, limit, offset int) ([]AgentMessage, int, error) {
	params := url.Values{}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		params.Set("offset", strconv.Itoa(offset))
	}
	path := fmt.Sprintf("/agents/%d/threads/%d/messages", agentID, threadID)
	if len(params) > 0 {
		path += "?" + params.Encode()
	}
	var resp struct {
		Messages   []AgentMessage `json:"messages"`
		TotalCount int            `json:"total_count"`
	}
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	return resp.Messages, resp.TotalCount, err
}

// --- Connections ---

func (c *APIClient) ListConnections(ctx context.Context) ([]Connection, error) {
	var connections []Connection
	err := c.doRequest(ctx, http.MethodGet, "/connections", nil, &connections)
	return connections, err
}

func (c *APIClient) CreateConnection(ctx context.Context, name, connType string, credentials map[string]any) error {
	body := map[string]any{
		"name":        name,
		"type":        connType,
		"credentials": credentials,
	}
	return c.doRequest(ctx, http.MethodPost, "/connections", body, nil)
}

func (c *APIClient) DeleteConnection(ctx context.Context, name string) error {
	return c.doRequest(ctx, http.MethodDelete, "/connections/"+url.PathEscape(name), nil, nil)
}

// --- Connection sets ---

func (c *APIClient) ListConnectionSets(ctx context.Context) ([]ConnectionSet, error) {
	var resp struct {
		ConnectionSets []ConnectionSet `json:"connection_sets"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/connection-sets", nil, &resp)
	return resp.ConnectionSets, err
}

func (c *APIClient) ListConnectionSetConnections(ctx context.Context, setID int) ([]Connection, error) {
	var resp struct {
		Connections []Connection `json:"connections"`
	}
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/connection-sets/%d/connections", setID), nil, &resp)
	return resp.Connections, err
}

// ConnectionSetInput is one connection in a create/update payload: a name, its
// type, and its full credentials (the API never merges a partial config).
type ConnectionSetInput struct {
	Type   string         `json:"type"`
	Name   string         `json:"name"`
	Config map[string]any `json:"config"`
}

// ConnectionSetRetain names a connection already in the set. It carries no
// config key, which tells the API to keep the stored credentials.
type ConnectionSetRetain struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

func (c *APIClient) CreateConnectionSet(ctx context.Context, name string, connections []ConnectionSetInput, skipValidation bool) (*ConnectionSet, error) {
	body := map[string]any{
		"name":            name,
		"connections":     connections,
		"skip_validation": skipValidation,
	}
	var result ConnectionSet
	if err := c.doRequest(ctx, http.MethodPost, "/connection-sets", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *APIClient) UpdateConnectionSet(ctx context.Context, setID int, connections []ConnectionSetInput, retained []ConnectionSetRetain, skipValidation bool) error {
	all := make([]any, 0, len(connections)+len(retained))
	for _, connection := range connections {
		all = append(all, connection)
	}
	for _, connection := range retained {
		all = append(all, connection)
	}
	body := map[string]any{
		"connections":     all,
		"skip_validation": skipValidation,
	}
	return c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/connection-sets/%d", setID), body, nil)
}

// SetConnectionSetCostLimit updates the cost limits (USD per query) on every BigQuery connection in the set.
// Only the keys in changes are sent; a nil value removes that limit.
func (c *APIClient) SetConnectionSetCostLimit(ctx context.Context, setID int, changes map[string]*float64) (*CostLimits, error) {
	var resp CostLimits
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/connection-sets/%d/cost-limit", setID), changes, &resp)
	return &resp, err
}

// SetConnectionCostLimit updates one BigQuery connection's cost limits the same way.
func (c *APIClient) SetConnectionCostLimit(ctx context.Context, setID int, connection string, changes map[string]*float64) (*CostLimits, error) {
	var resp CostLimits
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/connection-sets/%d/connections/%s/cost-limit", setID, url.PathEscape(connection)), changes, &resp)
	return &resp, err
}

func (c *APIClient) DeleteConnectionSet(ctx context.Context, setID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/connection-sets/%d", setID), nil, nil)
}

// --- Skills ---

func (c *APIClient) ListSkills(ctx context.Context) ([]Skill, error) {
	var resp struct {
		Skills []Skill `json:"skills"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/skills", nil, &resp)
	return resp.Skills, err
}

// CreateSkill creates a team skill. fields must include name, description and body.
func (c *APIClient) CreateSkill(ctx context.Context, fields map[string]any) (*Skill, error) {
	var resp struct {
		Skill Skill `json:"skill"`
	}
	err := c.doRequest(ctx, http.MethodPost, "/skills", fields, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Skill, nil
}

// UpdateSkill applies a partial update — only the fields present are changed.
func (c *APIClient) UpdateSkill(ctx context.Context, skillID int, fields map[string]any) (*Skill, error) {
	var resp struct {
		Skill Skill `json:"skill"`
	}
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/skills/%d", skillID), fields, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Skill, nil
}

func (c *APIClient) DeleteSkill(ctx context.Context, skillID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/skills/%d", skillID), nil, nil)
}

// SetSkillAgents replaces the agents a skill is attached to; ids outside the team
// are dropped server-side. Returns the attached ids.
func (c *APIClient) SetSkillAgents(ctx context.Context, skillID int, agentIDs []int) ([]int, error) {
	if agentIDs == nil {
		agentIDs = []int{}
	}
	var resp struct {
		AgentIDs []int `json:"agent_ids"`
	}
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/skills/%d/agents", skillID), map[string]any{"agent_ids": agentIDs}, &resp)
	return resp.AgentIDs, err
}

// --- Dashboards ---

// ListDashboards lists the dashboards the caller can view. An agent's run sees
// only its agent's dashboards unless all is set; then it sees every dashboard
// the person it runs for can view.
func (c *APIClient) ListDashboards(ctx context.Context, all bool) ([]Dashboard, error) {
	var resp struct {
		Dashboards []Dashboard `json:"dashboards"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/dashboards"+allQuery(all), nil, &resp)
	return resp.Dashboards, err
}

// ListDashboardFolders returns the team's dashboard folders, including empty
// ones (folders with no dashboards, which never surface in the dashboard list).
// all counts the same dashboards ListDashboards(all) lists.
func (c *APIClient) ListDashboardFolders(ctx context.Context, all bool) ([]DashboardFolder, error) {
	var resp struct {
		Folders []DashboardFolder `json:"folders"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/dashboard-folders"+allQuery(all), nil, &resp)
	return resp.Folders, err
}

func allQuery(all bool) string {
	if all {
		return "?all=1"
	}
	return ""
}

// GetDashboard returns a single dashboard. state selects which definition to
// fetch: "draft", "published", or "" for the server default (the editable
// definition for editors, published for viewers). The server gates "draft" to
// callers with edit access.
func (c *APIClient) GetDashboard(ctx context.Context, dashboardID int, state string) (*Dashboard, error) {
	path := fmt.Sprintf("/dashboards/%d", dashboardID)
	if state != "" {
		path += "?state=" + url.QueryEscape(state)
	}
	var result Dashboard
	err := c.doRequest(ctx, http.MethodGet, path, nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// CreateDashboard creates a dashboard from a definition. The server writes the
// definition to the draft only (never published). Empty optional fields are
// omitted so the server applies its defaults.
func (c *APIClient) CreateDashboard(ctx context.Context, title, visibility string, agentID int, folderName string, state map[string]any) (*Dashboard, error) {
	body := map[string]any{"title": title}
	if visibility != "" {
		body["visibility"] = visibility
	}
	if folderName != "" {
		body["folder_name"] = folderName
	}
	// Bind the dashboard to an agent so canvas chat and refresh work; omit to let
	// the server fall back to the agent encoded in a Cloud-CLI token.
	if agentID > 0 {
		body["agent_id"] = agentID
	}
	if state != nil {
		body["state"] = state
	}
	var result Dashboard
	err := c.doRequest(ctx, http.MethodPost, "/dashboards", body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// UpdateDashboard applies a partial update to a dashboard. Only the fields
// present are changed; the definition (state) is written to the draft only
// (never published), same as create. Changing visibility requires manage-access
// on the server side.
func (c *APIClient) UpdateDashboard(ctx context.Context, dashboardID int, fields map[string]any) (*Dashboard, error) {
	var result Dashboard
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/dashboards/%d", dashboardID), fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// ApplyDashboardFilters updates the dashboard's active filter selection. The
// response lists only the filters that were applied.
func (c *APIClient) ApplyDashboardFilters(ctx context.Context, dashboardID int, parameters map[string]json.RawMessage) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/dashboards/%d/filters", dashboardID), map[string]any{
		"parameters": parameters,
	}, &result)
	return result, err
}

// DeleteDashboard deletes a dashboard so it stops appearing (soft-deleted
// server-side, mirroring the UI). Requires an owner or team admin.
func (c *APIClient) DeleteDashboard(ctx context.Context, dashboardID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/dashboards/%d", dashboardID), nil, nil)
}

// ListSemanticLayers returns the team's semantic layers (metadata only, no state).
func (c *APIClient) ListSemanticLayers(ctx context.Context) ([]SemanticLayer, error) {
	var resp struct {
		SemanticLayers []SemanticLayer `json:"semantic_layers"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/semantic-layers", nil, &resp)
	return resp.SemanticLayers, err
}

// GetSemanticLayer returns a single semantic layer including its model definition.
func (c *APIClient) GetSemanticLayer(ctx context.Context, id int) (*SemanticLayer, error) {
	var result SemanticLayer
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/semantic-layers/%d", id), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// CreateSemanticLayer creates a semantic layer from a name and optional model
// definition. Empty state is omitted so the server stores none.
func (c *APIClient) CreateSemanticLayer(ctx context.Context, name string, state map[string]any) (*SemanticLayer, error) {
	body := map[string]any{"name": name}
	if state != nil {
		body["state"] = state
	}
	var result SemanticLayer
	err := c.doRequest(ctx, http.MethodPost, "/semantic-layers", body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// UpdateSemanticLayer applies a partial update. Only the fields present change.
func (c *APIClient) UpdateSemanticLayer(ctx context.Context, id int, fields map[string]any) (*SemanticLayer, error) {
	var result SemanticLayer
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/semantic-layers/%d", id), fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteSemanticLayer permanently deletes a semantic layer. Requires an owner or team admin.
func (c *APIClient) DeleteSemanticLayer(ctx context.Context, id int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/semantic-layers/%d", id), nil, nil)
}

// PublishDashboard promotes a dashboard's pending draft to the live state (create/update
// only ever write the draft). Requires edit rights; errors when there's no draft.
func (c *APIClient) PublishDashboard(ctx context.Context, dashboardID int) (*Dashboard, error) {
	var result Dashboard
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/dashboards/%d/publish", dashboardID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// ListDashboardVersions returns a dashboard's version-history snapshots (newest
// first), metadata only — no state. Read-only.
func (c *APIClient) ListDashboardVersions(ctx context.Context, dashboardID int) ([]DashboardVersion, error) {
	var resp struct {
		Versions []DashboardVersion `json:"versions"`
	}
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/dashboards/%d/versions", dashboardID), nil, &resp)
	return resp.Versions, err
}

// GetDashboardVersion returns one snapshot including its full state, so the caller
// can inspect exactly what that version contained.
func (c *APIClient) GetDashboardVersion(ctx context.Context, dashboardID, versionID int) (*DashboardVersionDetail, error) {
	var result DashboardVersionDetail
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/dashboards/%d/versions/%d", dashboardID, versionID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// ListDashboardNotes returns the dashboard's notes API response.
func (c *APIClient) ListDashboardNotes(ctx context.Context, dashboardID int) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/dashboards/%d/notes", dashboardID), nil, &result)
	return result, err
}

// CreateDashboardNote requires a user-scoped token; the server enforces token
// ownership, dashboard access, and model/dimension validation.
func (c *APIClient) CreateDashboardNote(ctx context.Context, dashboardID int, fields map[string]any) (json.RawMessage, error) {
	var result struct {
		Note json.RawMessage `json:"note"`
	}
	if err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/dashboards/%d/notes", dashboardID), fields, &result); err != nil {
		return nil, err
	}
	return result.Note, nil
}

func (c *APIClient) ListScheduledAgents(ctx context.Context) ([]ScheduledAgent, error) {
	var resp struct {
		ScheduledAgents []ScheduledAgent `json:"scheduled_agents"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/scheduled-agents", nil, &resp)
	return resp.ScheduledAgents, err
}

func (c *APIClient) GetScheduledAgent(ctx context.Context, scheduledAgentID int) (*ScheduledAgent, error) {
	var result ScheduledAgent
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/scheduled-agents/%d", scheduledAgentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// CreateScheduledAgent creates a scheduled agent from a plan. The server stores it as
// an inactive draft (a human activates it from the UI); fields is the request
// body and must include agent_id.
func (c *APIClient) CreateScheduledAgent(ctx context.Context, fields map[string]any) (*ScheduledAgent, error) {
	var result ScheduledAgent
	err := c.doRequest(ctx, http.MethodPost, "/scheduled-agents", fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// UpdateScheduledAgent applies a partial update to a scheduled agent's plan. Only the
// fields present are changed; activation is not updatable via the API.
func (c *APIClient) UpdateScheduledAgent(ctx context.Context, scheduledAgentID int, fields map[string]any) (*ScheduledAgent, error) {
	var result ScheduledAgent
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/scheduled-agents/%d", scheduledAgentID), fields, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteScheduledAgent deletes a scheduled agent so it stops firing
// (soft-deleted server-side, mirroring the UI).
func (c *APIClient) DeleteScheduledAgent(ctx context.Context, scheduledAgentID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/scheduled-agents/%d", scheduledAgentID), nil, nil)
}

// TriggerScheduledAgent runs a scheduled agent immediately, off its schedule; the
// schedule itself is untouched. Returns the execution that was stood up.
func (c *APIClient) TriggerScheduledAgent(ctx context.Context, scheduledAgentID int) (*ScheduledAgentExecution, error) {
	var result ScheduledAgentExecution
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/scheduled-agents/%d/trigger", scheduledAgentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// ResetScheduledAgentThread makes a same-thread scheduled agent's next run start
// a new thread instead of continuing the current one.
func (c *APIClient) ResetScheduledAgentThread(ctx context.Context, scheduledAgentID int) (*ScheduledAgent, error) {
	var result ScheduledAgent
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/scheduled-agents/%d/reset-thread", scheduledAgentID), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// --- Notification rules ---

func (c *APIClient) GetNotificationRuleSchema(ctx context.Context) (json.RawMessage, error) {
	var schema json.RawMessage
	err := c.doRequest(ctx, http.MethodGet, "/notification-rules/schema", nil, &schema)
	return schema, err
}

func (c *APIClient) ListNotificationRules(ctx context.Context) ([]NotificationRule, error) {
	var resp struct {
		Rules []NotificationRule `json:"rules"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/notification-rules", nil, &resp)
	return resp.Rules, err
}

func (c *APIClient) CreateNotificationRule(ctx context.Context, fields map[string]any) (*NotificationRule, error) {
	var resp struct {
		Rule NotificationRule `json:"rule"`
	}
	err := c.doRequest(ctx, http.MethodPost, "/notification-rules", fields, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Rule, nil
}

func (c *APIClient) UpdateNotificationRule(ctx context.Context, notificationRuleID int, fields map[string]any) (*NotificationRule, error) {
	var resp struct {
		Rule NotificationRule `json:"rule"`
	}
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/notification-rules/%d", notificationRuleID), fields, &resp)
	if err != nil {
		return nil, err
	}
	return &resp.Rule, nil
}

func (c *APIClient) DeleteNotificationRule(ctx context.Context, notificationRuleID int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/notification-rules/%d", notificationRuleID), nil, nil)
}

// --- Scheduled agent run state ---

// ListRunStates returns the run-state ("memory") files persisted on a scheduled
// agent. Each is a markdown file the agent carries across runs, keyed by name.
func (c *APIClient) ListRunStates(ctx context.Context, scheduledAgentID int) ([]RunState, error) {
	var resp struct {
		RunStates []RunState `json:"run_states"`
	}
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/scheduled-agents/%d/run-states", scheduledAgentID), nil, &resp)
	return resp.RunStates, err
}

// GetRunState returns a single run-state file by name.
func (c *APIClient) GetRunState(ctx context.Context, scheduledAgentID int, name string) (*RunState, error) {
	var result RunState
	err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/scheduled-agents/%d/run-states/%s", scheduledAgentID, url.PathEscape(name)), nil, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// SetRunState creates or replaces a run-state file (the server upserts on name).
func (c *APIClient) SetRunState(ctx context.Context, scheduledAgentID int, name, content string) (*RunState, error) {
	var result RunState
	body := map[string]any{"content": content}
	err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/scheduled-agents/%d/run-states/%s", scheduledAgentID, url.PathEscape(name)), body, &result)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteRunState removes a run-state file by name.
func (c *APIClient) DeleteRunState(ctx context.Context, scheduledAgentID int, name string) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/scheduled-agents/%d/run-states/%s", scheduledAgentID, url.PathEscape(name)), nil, nil)
}

// --- Audit logs ---

// ListAuditLogs returns a page of the team's audit trail, most recent first.
// The endpoint is read-only and accepts only a personal (user-scoped) token.
func (c *APIClient) ListAuditLogs(ctx context.Context, opts AuditLogListOptions) ([]AuditLog, error) {
	params := url.Values{}
	for _, t := range opts.Types {
		params.Add("types[]", t)
	}
	for _, id := range opts.UserIDs {
		params.Add("userIds[]", id)
	}
	if opts.StartDate != "" {
		params.Set("startDate", opts.StartDate)
	}
	if opts.EndDate != "" {
		params.Set("endDate", opts.EndDate)
	}
	if opts.Limit > 0 {
		params.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Offset > 0 {
		params.Set("offset", strconv.Itoa(opts.Offset))
	}

	path := "/audit-logs"
	if encoded := params.Encode(); encoded != "" {
		path += "?" + encoded
	}

	var resp struct {
		AuditLogs []AuditLog `json:"auditLogs"`
	}
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	return resp.AuditLogs, err
}

// GetCostExplorerSchema lists the dimensions, filter fields, and time buckets the cost explorer supports.
func (c *APIClient) GetCostExplorerSchema(ctx context.Context, platform string) (*CostExplorerSchema, error) {
	params := url.Values{}
	if platform != "" {
		params.Set("platform", platform)
	}
	path := "/cost-explorer/schema"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var schema CostExplorerSchema
	err := c.doRequest(ctx, http.MethodGet, path, nil, &schema)
	return &schema, err
}

// GetCostExplorer returns a page of warehouse cost breakdown rows.
func (c *APIClient) GetCostExplorer(ctx context.Context, req CostExplorerRequest) (*CostExplorerResponse, error) {
	var resp CostExplorerResponse
	err := c.doRequest(ctx, http.MethodPost, "/cost-explorer", req, &resp)
	return &resp, err
}

// --- Data Apps ---

func (c *APIClient) GetDataAppGuide(ctx context.Context) (*DataAppGuide, error) {
	var guide DataAppGuide
	if err := c.doRequest(ctx, http.MethodGet, "/data-apps/guide", nil, &guide); err != nil {
		return nil, err
	}
	return &guide, nil
}

func (c *APIClient) ListDataApps(ctx context.Context) ([]DataApp, error) {
	var resp struct {
		DataApps []DataApp `json:"data_apps"`
	}
	err := c.doRequest(ctx, http.MethodGet, "/data-apps", nil, &resp)
	return resp.DataApps, err
}

func (c *APIClient) GetDataAppSettings(ctx context.Context) (*DataAppSettings, error) {
	var settings DataAppSettings
	if err := c.doRequest(ctx, http.MethodGet, "/data-apps/settings", nil, &settings); err != nil {
		return nil, err
	}
	return &settings, nil
}

// CreateDataApp creates an empty app. agentID 0 leaves it without an agent (set one later
// with UpdateDataApp); an empty visibility takes the server default.
func (c *APIClient) CreateDataApp(ctx context.Context, title string, agentID int, visibility string) (*DataApp, error) {
	body := map[string]any{}
	if title != "" {
		body["title"] = title
	}
	if agentID > 0 {
		body["agent_id"] = agentID
	}
	if visibility != "" {
		body["visibility"] = visibility
	}
	var app DataApp
	if err := c.doRequest(ctx, http.MethodPost, "/data-apps", body, &app); err != nil {
		return nil, err
	}
	return &app, nil
}

func (c *APIClient) GetDataApp(ctx context.Context, id int) (*DataApp, error) {
	var app DataApp
	if err := c.doRequest(ctx, http.MethodGet, fmt.Sprintf("/data-apps/%d", id), nil, &app); err != nil {
		return nil, err
	}
	return &app, nil
}

func (c *APIClient) SaveDataApp(ctx context.Context, id int, input DataAppSaveInput) (*DataAppSaveResult, error) {
	var result DataAppSaveResult
	if err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/data-apps/%d", id), input, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// UpdateDataApp changes an app's title and/or agent; fields holds only what to change.
func (c *APIClient) UpdateDataApp(ctx context.Context, id int, fields map[string]any) (*DataApp, error) {
	var app DataApp
	if err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/data-apps/%d", id), fields, &app); err != nil {
		return nil, err
	}
	return &app, nil
}

func (c *APIClient) DeleteDataApp(ctx context.Context, id int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/data-apps/%d", id), nil, nil)
}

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

func (c *APIClient) SkipExternalDependencies(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/skip-external-dependencies", input)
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

// PruneSemanticModels lists the models removed from the repo and what still uses them;
// with confirm it deletes the ones nothing uses.
func (c *APIClient) PruneSemanticModels(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodPost, "/semantic-models/prune", input)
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
