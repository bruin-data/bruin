package bruincloud

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestClient(t *testing.T, handler http.HandlerFunc) *APIClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := NewAPIClient("test-api-key")
	client.baseURL = server.URL
	return client
}

func writeJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("failed to marshal test response: %v", err)
	}
	_, _ = w.Write(data)
}

func readJSON(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode request body: %v", err)
	}
	return body
}

func TestDoRequest_AuthHeader(t *testing.T) {
	t.Parallel()
	var gotAuth string
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("[]"))
	})

	_, err := client.ListProjects(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "Bearer test-api-key", gotAuth)
}

func TestDoRequest_TeamHeader(t *testing.T) {
	t.Parallel()

	t.Run("sends X-Bruin-Team when set", func(t *testing.T) {
		t.Parallel()
		var got string
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("X-Bruin-Team")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[]"))
		})
		client.SetTeam("acme")

		_, err := client.ListProjects(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "acme", got)
	})

	t.Run("omits the header when unset", func(t *testing.T) {
		t.Parallel()
		var present bool
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			_, present = r.Header["X-Bruin-Team"]
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[]"))
		})

		_, err := client.ListProjects(t.Context())
		require.NoError(t, err)
		assert.False(t, present)
	})
}

func TestDoRequest_ErrorParsing(t *testing.T) {
	t.Parallel()

	t.Run("401 error", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"Unauthenticated."}`))
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, 401, apiErr.StatusCode)
		assert.Equal(t, "Unauthenticated.", apiErr.Message)
	})

	t.Run("422 validation error", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"message":"The given data was invalid.","errors":{"project":["The project field is required."]}}`))
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, 422, apiErr.StatusCode)
		assert.Contains(t, apiErr.Error(), "project")
	})

	t.Run("500 error", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`Internal Server Error`))
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, 500, apiErr.StatusCode)
	})

	t.Run("malformed JSON", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{malformed`))
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to parse response")
	})
}

func TestDoRequest_RetriesOn429(t *testing.T) {
	t.Parallel()

	t.Run("recovers after 429", func(t *testing.T) {
		t.Parallel()
		var attempts atomic.Int32
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			if n < 3 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[]"))
		})

		_, err := client.ListProjects(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(3), attempts.Load())
	})

	t.Run("returns 429 error after exhausting retries", func(t *testing.T) {
		t.Parallel()
		var attempts atomic.Int32
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"message":"rate limited"}`))
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr)
		assert.Equal(t, http.StatusTooManyRequests, apiErr.StatusCode)
		// NewAPIClient configures RetryMax=3, so 1 initial + 3 retries = 4 attempts.
		assert.Equal(t, int32(defaultRetryMax+1), attempts.Load())
	})

	t.Run("does not retry on 500", func(t *testing.T) {
		t.Parallel()
		var attempts atomic.Int32
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		})

		_, err := client.ListProjects(t.Context())
		require.Error(t, err)
		assert.Equal(t, int32(1), attempts.Load())
	})
}

func TestListProjects(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/projects", r.URL.Path)
		assert.Equal(t, http.MethodGet, r.Method)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, []Project{
			{ID: "1", Name: "test-project", Repo: Repo{URL: "https://github.com/test/repo", Branch: "main"}},
		})
	})

	projects, err := client.ListProjects(t.Context())
	require.NoError(t, err)
	require.Len(t, projects, 1)
	assert.Equal(t, "test-project", projects[0].Name)
	assert.Equal(t, "main", projects[0].Repo.Branch)
}

func TestCreateProject(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/projects", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, map[string]any{
			"name":         "analytics",
			"repo_url":     "https://github.com/acme/analytics",
			"repo_branch":  "main",
			"git_token":    "ghp_secret",
			"provider":     "github",
			"do_not_parse": true,
		}, readJSON(t, r))
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{
			"id":          "01jabc",
			"name":        "analytics",
			"repo_url":    "https://github.com/acme/analytics",
			"repo_branch": "main",
			"provider":    "github",
		})
	})

	project, err := client.CreateProject(t.Context(), CreateProjectInput{
		Name:       "analytics",
		RepoURL:    "https://github.com/acme/analytics",
		RepoBranch: "main",
		GitToken:   "ghp_secret",
		Provider:   "github",
		DoNotParse: true,
	})
	require.NoError(t, err)
	assert.Equal(t, &CreateProjectResult{
		ID:         "01jabc",
		Name:       "analytics",
		RepoURL:    "https://github.com/acme/analytics",
		RepoBranch: "main",
		Provider:   "github",
	}, project)
}

func TestListPipelines(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipelines", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		schedule := "0 * * * *"
		writeJSON(t, w, []Pipeline{
			{Name: "test-pipeline", Project: "proj", Schedule: &schedule, StartDate: "2026-01-01"},
		})
	})

	pipelines, err := client.ListPipelines(t.Context())
	require.NoError(t, err)
	require.Len(t, pipelines, 1)
	assert.Equal(t, "test-pipeline", pipelines[0].Name)
}

func TestGetPipeline(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipeline", r.URL.Path)
		assert.Equal(t, "my-project", r.URL.Query().Get("project"))
		assert.Equal(t, "my-pipeline", r.URL.Query().Get("name"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"data": Pipeline{Name: "my-pipeline", Project: "my-project", StartDate: "2026-01-01"},
		})
	})

	p, err := client.GetPipeline(t.Context(), "my-project", "my-pipeline")
	require.NoError(t, err)
	assert.Equal(t, "my-pipeline", p.Name)
}

func TestDeletePipeline(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "my-project", r.URL.Query().Get("project"))
		assert.Equal(t, "my-pipeline", r.URL.Query().Get("pipeline"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`200`))
	})

	err := client.DeletePipeline(t.Context(), "my-project", "my-pipeline")
	require.NoError(t, err)
}

func TestEnableDisablePipeline(t *testing.T) {
	t.Parallel()

	t.Run("enable", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "/enable-pipelines", r.URL.Path)
			assert.Equal(t, http.MethodPost, r.Method)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`200`))
		})
		err := client.EnablePipeline(t.Context(), "proj", "pipe")
		require.NoError(t, err)
	})

	t.Run("disable", func(t *testing.T) {
		t.Parallel()
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "/disable-pipelines", r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`200`))
		})
		err := client.DisablePipeline(t.Context(), "proj", "pipe")
		require.NoError(t, err)
	})
}

func TestListRuns(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipeline-runs", r.URL.Path)
		assert.Equal(t, "proj", r.URL.Query().Get("project"))
		assert.Equal(t, "pipe", r.URL.Query().Get("name"))
		assert.Equal(t, "10", r.URL.Query().Get("limit"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, []PipelineRun{
			{Project: "proj", Pipeline: "pipe", RunID: "run-1"},
		})
	})

	runs, err := client.ListRuns(t.Context(), "proj", "pipe", 10, 0, "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, "run-1", runs[0].RunID)
}

func TestGetRun(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipeline-run", r.URL.Path)
		assert.Equal(t, "run-1", r.URL.Query().Get("run_id"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"data": PipelineRun{Project: "proj", Pipeline: "pipe", RunID: "run-1"},
		})
	})

	run, err := client.GetRun(t.Context(), "proj", "pipe", "run-1")
	require.NoError(t, err)
	assert.Equal(t, "run-1", run.RunID)
}

func TestTriggerRun(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, "proj", body["project"])
		assert.Equal(t, "pipe", body["pipeline"])
		assert.Equal(t, "2026-01-01", body["start_date"])
		assert.Equal(t, "2026-01-02", body["end_date"])
		// A plain run omits split/asset fields entirely.
		assert.NotContains(t, body, "split")
		assert.NotContains(t, body, "assets")

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, TriggerRunResult{
			Message:  "Run triggered successfully",
			Project:  "proj",
			Pipeline: "pipe",
			RunID:    "run-123",
		})
	})

	result, err := client.TriggerRun(t.Context(), "proj", "pipe", "2026-01-01", "2026-01-02", TriggerRunOptions{})
	require.NoError(t, err)
	assert.Equal(t, "run-123", result.RunID)
	assert.Equal(t, "proj", result.Project)
	assert.Equal(t, "pipe", result.Pipeline)
}

func TestTriggerRunWithSplit(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, "proj", body["project"])
		assert.Equal(t, "pipe", body["pipeline"])
		assert.Equal(t, "2026-01-01", body["start_date"])
		assert.Equal(t, "2026-04-01", body["end_date"])
		assert.Equal(t, "month", body["split"])
		assert.EqualValues(t, 2, body["chunk_size"])

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, TriggerRunResult{
			Message:          "Backfill triggered successfully",
			Project:          "proj",
			Pipeline:         "pipe",
			MultipleActionID: "backfill-123",
			Split:            "month",
			ChunkSize:        2,
			URL:              "https://cloud.getbruin.com/acme/projects/proj/pipelines/pipe/backfills/backfill-123",
		})
	})

	result, err := client.TriggerRun(t.Context(), "proj", "pipe", "2026-01-01", "2026-04-01", TriggerRunOptions{Split: "month", ChunkSize: 2})
	require.NoError(t, err)
	assert.Equal(t, "backfill-123", result.MultipleActionID)
	assert.Equal(t, "month", result.Split)
	assert.Equal(t, 2, result.ChunkSize)
	assert.Contains(t, result.URL, "/backfills/backfill-123")
}

func TestTriggerRunSplitDefaultsChunkSize(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body := readJSON(t, r)
		assert.Equal(t, "month", body["split"])
		// Split set with the zero-value ChunkSize must still send a valid chunk size.
		assert.EqualValues(t, 1, body["chunk_size"])

		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"multiple_action_id":"m1"}`))
	})

	_, err := client.TriggerRun(t.Context(), "proj", "pipe", "2026-01-01", "2026-04-01", TriggerRunOptions{Split: "month"})
	require.NoError(t, err)
}

func TestTriggerRunWithOptions(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, []any{"raw_events"}, body["assets"])
		assert.Equal(t, true, body["full_refresh"])
		vars := body["variables"].(map[string]any)
		assert.Equal(t, "bar", vars["foo"])

		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"run_id":"run-1"}`))
	})

	opts := TriggerRunOptions{
		Assets:      []string{"raw_events"},
		FullRefresh: true,
		Variables:   map[string]any{"foo": "bar"},
	}
	_, err := client.TriggerRun(t.Context(), "proj", "pipe", "2026-01-01", "2026-01-31", opts)
	require.NoError(t, err)
}

func TestTriggerRunWithDownstream(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, []any{"raw_events"}, body["assets"])
		assert.Equal(t, true, body["downstream"])

		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"run_id":"run-1"}`))
	})

	opts := TriggerRunOptions{
		Assets:     []string{"raw_events"},
		Downstream: true,
	}
	_, err := client.TriggerRun(t.Context(), "proj", "pipe", "2026-01-01", "2026-01-31", opts)
	require.NoError(t, err)
}

func TestRerunRun(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/rerun-pipeline-runs", r.URL.Path)

		body := readJSON(t, r)
		assert.Equal(t, true, body["only_failed"])

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`200`))
	})

	err := client.RerunRun(t.Context(), "proj", "pipe", "run-1", true)
	require.NoError(t, err)
}

func TestMarkRunStatus(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/mark-pipeline-runs-status", r.URL.Path)

		body := readJSON(t, r)
		assert.Equal(t, "success", body["status"])

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`200`))
	})

	err := client.MarkRunStatus(t.Context(), "proj", "pipe", "run-1", "success")
	require.NoError(t, err)
}

func TestMarkAssetInstancesStatus(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/mark-asset-instances", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, "success", body["status"])
		assert.Equal(t, []any{"step-1", "step-2"}, body["asset_instance_ids"])
		assert.Equal(t, []any{
			map[string]any{
				"project":  "proj",
				"pipeline": "pipe",
				"run_id":   "run-1",
			},
		}, body["pipeline_runs"])

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`200`))
	})

	err := client.MarkAssetInstancesStatus(t.Context(), "proj", "pipe", "run-1", []string{"step-1", "step-2"}, "success")
	require.NoError(t, err)
}

func TestGetInstanceParsed(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instance-details", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, "proj", body["project"])
		assert.Equal(t, "pipe", body["pipeline"])
		assert.Equal(t, "run-1", body["run_id"])
		assert.Equal(t, "analytics.orders", body["asset_name"])

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"asset_instance": AssetInstanceInfo{
				Asset:   "analytics.orders",
				StepIDs: []string{"step-1"},
			},
		})
	})

	instance, err := client.GetInstanceParsed(t.Context(), "proj", "pipe", "run-1", "analytics.orders")
	require.NoError(t, err)
	assert.Equal(t, "analytics.orders", instance.Asset)
	assert.Equal(t, []string{"step-1"}, instance.StepIDs)
}

func TestListAssets(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipeline-assets", r.URL.Path)
		assert.Equal(t, "proj", r.URL.Query().Get("project"))
		assert.Equal(t, "pipe", r.URL.Query().Get("name"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, []Asset{
			{Project: "proj", Pipeline: "pipe", ID: "1", Name: "my_asset", Type: "bq.sql"},
		})
	})

	assets, err := client.ListAssets(t.Context(), "proj", "pipe")
	require.NoError(t, err)
	require.Len(t, assets, 1)
	assert.Equal(t, "my_asset", assets[0].Name)
}

func TestGetAsset(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset", r.URL.Path)
		assert.Equal(t, "proj", r.URL.Query().Get("project"))
		assert.Equal(t, "pipe", r.URL.Query().Get("pipeline"))
		assert.Equal(t, "my_asset", r.URL.Query().Get("asset"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, Asset{Project: "proj", Pipeline: "pipe", ID: "1", Name: "my_asset", Type: "bq.sql"})
	})

	a, err := client.GetAsset(t.Context(), "proj", "pipe", "my_asset")
	require.NoError(t, err)
	assert.Equal(t, "my_asset", a.Name)
}

func TestListAgents(t *testing.T) {
	t.Parallel()
	desc := "A test agent"
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"agents": []Agent{
				{ID: 1, Name: "test-agent", Description: &desc},
			},
		})
	})

	agents, err := client.ListAgents(t.Context())
	require.NoError(t, err)
	require.Len(t, agents, 1)
	assert.Equal(t, "test-agent", agents[0].Name)
}

func TestGetAgentUsageStats(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/usage-stats", r.URL.Path)
		assert.Equal(t, "2026-01-01", r.URL.Query().Get("startDate"))
		assert.Equal(t, "2026-01-31", r.URL.Query().Get("endDate"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"totals": map[string]any{"total_messages": 3, "total_threads": 1}})
	})

	raw, err := client.GetAgentUsageStats(t.Context(), "2026-01-01", "2026-01-31", 0)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "total_messages")
}

func TestListAgentConnections(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/agents/7/connections", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"connections": []AgentConnection{
				{Name: "warehouse_prod", Type: "snowflake"},
				{Name: "djamila-dev", Type: "google_cloud_platform"},
			},
		})
	})

	connections, err := client.ListAgentConnections(t.Context(), 7)
	require.NoError(t, err)
	require.Len(t, connections, 2)
	assert.Equal(t, "warehouse_prod", connections[0].Name)
	assert.Equal(t, "google_cloud_platform", connections[1].Type)
}

func TestAddAgentConnection(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/agents/7/connections", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "warehouse", body["name"])
		assert.Equal(t, "postgres", body["type"])
		cfg, _ := body["config"].(map[string]any)
		assert.Equal(t, "secret", cfg["password"])

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{
			"connections": []AgentConnection{{Name: "warehouse", Type: "postgres"}},
		})
	})

	connections, err := client.AddAgentConnection(t.Context(), 7, "postgres", "warehouse", map[string]any{"password": "secret"})
	require.NoError(t, err)
	require.Len(t, connections, 1)
	assert.Equal(t, "warehouse", connections[0].Name)
	assert.Equal(t, "postgres", connections[0].Type)
}

func TestRequestConnection(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/agents/7/threads/42/connection-request", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "need snowflake", body["reason"])
		assert.Equal(t, []any{"snowflake", "postgres"}, body["connection_types"])

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{"status": "ok", "message_pair_id": 99})
	})

	require.NoError(t, client.RequestConnection(t.Context(), 7, 42, "need snowflake", []string{"snowflake", "postgres"}))
}

func TestRequestConnectionOmitsEmptyTypes(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "just reason", body["reason"])
		_, hasTypes := body["connection_types"]
		assert.False(t, hasTypes) // omitted, not sent as an empty array

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{"status": "ok"})
	})

	require.NoError(t, client.RequestConnection(t.Context(), 1, 2, "just reason", nil))
}

func TestListConnectionSets(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/connection-sets", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"connection_sets": []ConnectionSet{{ID: 1, Name: "prod"}, {ID: 2, Name: "dev"}},
		})
	})

	sets, err := client.ListConnectionSets(t.Context())
	require.NoError(t, err)
	require.Len(t, sets, 2)
	assert.Equal(t, "prod", sets[0].Name)
	assert.Equal(t, 2, sets[1].ID)
}

func TestSetConnectionSetCostLimit(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/connection-sets/5/cost-limit", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, map[string]any{"max_query_cost": 0.1}, body)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"id": 5, "max_query_cost": 0.1, "max_query_cost_soft": 0.05})
	})

	limit := 0.1
	saved, err := client.SetConnectionSetCostLimit(t.Context(), 5, map[string]*float64{"max_query_cost": &limit})
	require.NoError(t, err)
	require.NotNil(t, saved.MaxQueryCost)
	assert.InDelta(t, 0.1, *saved.MaxQueryCost, 0.0001)
	require.NotNil(t, saved.MaxQueryCostSoft)
	assert.InDelta(t, 0.05, *saved.MaxQueryCostSoft, 0.0001)
}

func TestSetConnectionCostLimit(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/connection-sets/5/connections/bq prod/cost-limit", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, map[string]any{"max_query_cost_soft": 2.5}, body)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"id": 5, "connection": "bq prod", "max_query_cost": nil, "max_query_cost_soft": 2.5})
	})

	limit := 2.5
	saved, err := client.SetConnectionCostLimit(t.Context(), 5, "bq prod", map[string]*float64{"max_query_cost_soft": &limit})
	require.NoError(t, err)
	assert.Nil(t, saved.MaxQueryCost)
	require.NotNil(t, saved.MaxQueryCostSoft)
	assert.InDelta(t, 2.5, *saved.MaxQueryCostSoft, 0.0001)
}

func TestRemoveConnectionSetCostLimit(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, map[string]any{"max_query_cost": nil, "max_query_cost_soft": nil}, body)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"id": 5, "max_query_cost": nil, "max_query_cost_soft": nil})
	})

	saved, err := client.SetConnectionSetCostLimit(t.Context(), 5, map[string]*float64{"max_query_cost": nil, "max_query_cost_soft": nil})
	require.NoError(t, err)
	assert.Nil(t, saved.MaxQueryCost)
	assert.Nil(t, saved.MaxQueryCostSoft)
}

func TestListConnectionSetConnections(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/connection-sets/5/connections", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"connections": []Connection{{Name: "pg", Type: "postgres"}},
		})
	})

	conns, err := client.ListConnectionSetConnections(t.Context(), 5)
	require.NoError(t, err)
	require.Len(t, conns, 1)
	assert.Equal(t, "pg", conns[0].Name)
	assert.Equal(t, "postgres", conns[0].Type)
}

func TestCreateConnectionSet(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/connection-sets", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "prod", body["name"])
		assert.Equal(t, true, body["skip_validation"])
		conns, _ := body["connections"].([]any)
		assert.Len(t, conns, 1)
		first, _ := conns[0].(map[string]any)
		assert.Equal(t, "postgres", first["type"])
		cfg, _ := first["config"].(map[string]any)
		assert.Equal(t, "secret", cfg["password"])

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, ConnectionSet{ID: 9, Name: "prod"})
	})

	set, err := client.CreateConnectionSet(t.Context(), "prod", []ConnectionSetInput{
		{Type: "postgres", Name: "pg", Config: map[string]any{"password": "secret"}},
	}, true)
	require.NoError(t, err)
	assert.Equal(t, 9, set.ID)
	assert.Equal(t, "prod", set.Name)
}

func TestUpdateConnectionSet(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/connection-sets/9", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, []any{
			map[string]any{"type": "postgres", "name": "pg", "config": map[string]any{"password": "secret"}},
			map[string]any{"type": "mssql", "name": "ms"},
		}, body["connections"])

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"success": true})
	})

	err := client.UpdateConnectionSet(t.Context(), 9, []ConnectionSetInput{
		{Type: "postgres", Name: "pg", Config: map[string]any{"password": "secret"}},
	}, []ConnectionSetRetain{{Type: "mssql", Name: "ms"}}, false)
	require.NoError(t, err)
}

func TestDeleteConnectionSet(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/connection-sets/9", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"success": true})
	})

	require.NoError(t, client.DeleteConnectionSet(t.Context(), 9))
}

func TestListSkills(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/skills", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"skills": []Skill{{ID: 1, Name: "reporting", AgentIDs: []int{5}}}})
	})

	skills, err := client.ListSkills(t.Context())
	require.NoError(t, err)
	require.Len(t, skills, 1)
	assert.Equal(t, "reporting", skills[0].Name)
	assert.Equal(t, []int{5}, skills[0].AgentIDs)
}

func TestCreateSkill(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/skills", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "sql_helper", body["name"])
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{"skill": Skill{ID: 3, Name: "sql_helper"}})
	})

	skill, err := client.CreateSkill(t.Context(), map[string]any{"name": "sql_helper", "description": "d", "body": "b"})
	require.NoError(t, err)
	assert.Equal(t, 3, skill.ID)
}

func TestUpdateSkill(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/skills/3", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"skill": Skill{ID: 3, Name: "renamed"}})
	})

	skill, err := client.UpdateSkill(t.Context(), 3, map[string]any{"name": "renamed", "description": "d", "body": "b"})
	require.NoError(t, err)
	assert.Equal(t, "renamed", skill.Name)
}

func TestDeleteSkill(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/skills/3", r.URL.Path)
		writeJSON(t, w, map[string]bool{"deleted": true})
	})

	require.NoError(t, client.DeleteSkill(t.Context(), 3))
}

func TestSetSkillAgents(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/skills/3/agents", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, []any{float64(5), float64(7)}, body["agent_ids"])
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"agent_ids": []int{5, 7}})
	})

	ids, err := client.SetSkillAgents(t.Context(), 3, []int{5, 7})
	require.NoError(t, err)
	assert.Equal(t, []int{5, 7}, ids)
}

func TestCreateAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/agents", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "new-agent", body["name"])
		assert.Equal(t, "private", body["visibility"])
		// empty optional fields are omitted so the server applies its defaults
		_, hasDesc := body["description"]
		assert.False(t, hasDesc)

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, Agent{ID: 7, Name: "new-agent", Visibility: "private"})
	})

	agent, err := client.CreateAgent(t.Context(), "new-agent", "", "", "private")
	require.NoError(t, err)
	assert.Equal(t, 7, agent.ID)
	assert.Equal(t, "private", agent.Visibility)
}

func TestGetAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/agents/7", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, Agent{ID: 7, Name: "an-agent", Visibility: "team"})
	})

	agent, err := client.GetAgent(t.Context(), 7)
	require.NoError(t, err)
	assert.Equal(t, "an-agent", agent.Name)
}

func TestUpdateAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/agents/7", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "renamed", body["name"])
		// empty fields are omitted so the server leaves them unchanged
		_, hasVisibility := body["visibility"]
		assert.False(t, hasVisibility)

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, Agent{ID: 7, Name: "renamed", Visibility: "team"})
	})

	agent, err := client.UpdateAgent(t.Context(), 7, map[string]any{"name": "renamed"})
	require.NoError(t, err)
	assert.Equal(t, "renamed", agent.Name)
}

func TestDeleteAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/agents/7", r.URL.Path)
		writeJSON(t, w, map[string]bool{"success": true})
	})

	require.NoError(t, client.DeleteAgent(t.Context(), 7))
}

func TestGetAgentMemory(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/agents/7/memory", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		mem := "remembered thing"
		writeJSON(t, w, AgentMemory{ID: 7, Name: "an-agent", Memory: &mem})
	})

	memory, err := client.GetAgentMemory(t.Context(), 7)
	require.NoError(t, err)
	require.NotNil(t, memory.Memory)
	assert.Equal(t, "remembered thing", *memory.Memory)
}

func TestSetAgentMemory(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/agents/7/memory", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "new memory", body["memory"])

		w.WriteHeader(http.StatusOK)
		mem := "new memory"
		writeJSON(t, w, AgentMemory{ID: 7, Name: "an-agent", Memory: &mem})
	})

	mem := "new memory"
	memory, err := client.SetAgentMemory(t.Context(), 7, &mem)
	require.NoError(t, err)
	require.NotNil(t, memory.Memory)
	assert.Equal(t, "new memory", *memory.Memory)
}

func TestSetAgentMemoryClear(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/agents/7/memory", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		// A nil memory clears it: the field is present and JSON null.
		val, present := body["memory"]
		assert.True(t, present)
		assert.Nil(t, val)

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, AgentMemory{ID: 7, Name: "an-agent", Memory: nil})
	})

	memory, err := client.SetAgentMemory(t.Context(), 7, nil)
	require.NoError(t, err)
	assert.Nil(t, memory.Memory)
}

func TestExportThread(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/agents/7/threads/42/export", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"export_version": "1.0",
			"thread":         map[string]any{"id": 42},
			"messages":       []any{},
		})
	})

	export, err := client.ExportThread(t.Context(), 7, 42)
	require.NoError(t, err)

	var parsed map[string]any
	require.NoError(t, json.Unmarshal(export, &parsed))
	assert.Equal(t, "1.0", parsed["export_version"])
}

func TestListAgentMcpServers(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/agents/7/mcp-servers", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"mcp_integrations": []AgentMcpServer{
				{Kind: "linear", ConnectionName: "my-linear"},
			},
			"mcp_kinds":               map[string]string{"linear": "Linear", "github": "GitHub"},
			"connections_by_mcp_kind": map[string][]string{"linear": {"my-linear"}, "github": {}},
		})
	})

	resp, err := client.ListAgentMcpServers(t.Context(), 7)
	require.NoError(t, err)
	require.Len(t, resp.MCPIntegrations, 1)
	assert.Equal(t, "linear", resp.MCPIntegrations[0].Kind)
	assert.Equal(t, "Linear", resp.MCPKinds["linear"])
	assert.Equal(t, []string{"my-linear"}, resp.ConnectionsByMcpKind["linear"])
}

func TestSetAgentMcpServers(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/agents/7", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		integrations, ok := body["mcp_integrations"].([]any)
		assert.True(t, ok)
		assert.Len(t, integrations, 1)

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, Agent{ID: 7, Name: "a", Visibility: "team"})
	})

	agent, err := client.SetAgentMcpServers(t.Context(), 7, []AgentMcpServer{
		{Kind: "linear", ConnectionName: "my-linear"},
	})
	require.NoError(t, err)
	assert.Equal(t, 7, agent.ID)
}

func TestListAgentThreads(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/1/threads", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"threads": []AgentThread{
				{ID: 10, AgentID: 1, CreatedAt: "2026-01-01", UpdatedAt: "2026-01-02"},
			},
		})
	})

	threads, err := client.ListAgentThreads(t.Context(), 1, 0, 0, false)
	require.NoError(t, err)
	require.Len(t, threads, 1)
	assert.Equal(t, 10, threads[0].ID)
}

func TestListAgentThreadsArchived(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/1/threads", r.URL.Path)
		assert.Equal(t, "true", r.URL.Query().Get("archived"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{"threads": []AgentThread{}})
	})

	_, err := client.ListAgentThreads(t.Context(), 1, 0, 0, true)
	require.NoError(t, err)
}

func TestUpdateAgentThread(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/agents/1/threads/10", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "Renamed", body["title"])

		w.WriteHeader(http.StatusOK)
		title := "Renamed"
		writeJSON(t, w, AgentThread{ID: 10, AgentID: 1, Title: &title})
	})

	thread, err := client.UpdateAgentThread(t.Context(), 1, 10, map[string]any{"title": "Renamed"})
	require.NoError(t, err)
	assert.Equal(t, "Renamed", *thread.Title)
}

func TestDeleteAgentThread(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/agents/1/threads/10", r.URL.Path)
		writeJSON(t, w, map[string]bool{"success": true})
	})

	require.NoError(t, client.DeleteAgentThread(t.Context(), 1, 10))
}

func TestListAgentMessages(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/1/threads/10/messages", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"messages": []AgentMessage{
				{ID: 100, Status: "completed", CreatedAt: "2026-01-01", UpdatedAt: "2026-01-02"},
			},
		})
	})

	messages, err := client.ListAgentMessages(t.Context(), 1, 10, 0, 0)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, "completed", messages[0].Status)
}

func TestGetAgentMessageStatus(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/1/threads/10/messages/100", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":{"id":100,"status":"completed","structured_output":{"total":3},"created_at":"2026-01-01","updated_at":"2026-01-02"}}`))
	})

	msg, err := client.GetAgentMessageStatus(t.Context(), 1, 10, 100)
	require.NoError(t, err)
	assert.Equal(t, "completed", msg.Status)
	assert.JSONEq(t, `{"total":3}`, string(msg.StructuredOutput))
}

func TestSteerAgentMessage(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/agents/1/threads/10/messages/100/steer", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, map[string]any{"message": "focus on EU", "id": "5f0c6b1e-8f7a-4c1e-9d2b-3a4b5c6d7e8f"}, body)

		w.WriteHeader(http.StatusAccepted)
		writeJSON(t, w, map[string]any{"id": "5f0c6b1e-8f7a-4c1e-9d2b-3a4b5c6d7e8f", "message": "focus on EU", "status": "accepted", "reason": nil, "created_at": "2026-10-22T10:00:00+00:00"})
	})

	steer, err := client.SteerAgentMessage(t.Context(), 1, 10, 100, "focus on EU", "5f0c6b1e-8f7a-4c1e-9d2b-3a4b5c6d7e8f")
	require.NoError(t, err)
	assert.Equal(t, "5f0c6b1e-8f7a-4c1e-9d2b-3a4b5c6d7e8f", steer.ID)
	assert.Equal(t, "accepted", steer.Status)
	assert.Nil(t, steer.Reason)
}

func TestSteerAgentMessageOmitsEmptyID(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		_, hasID := body["id"]
		assert.False(t, hasID) // the server generates one
		w.WriteHeader(http.StatusAccepted)
		writeJSON(t, w, map[string]any{"id": "generated", "status": "pending"})
	})

	steer, err := client.SteerAgentMessage(t.Context(), 1, 10, 100, "focus on EU", "")
	require.NoError(t, err)
	assert.Equal(t, "generated", steer.ID)
}

func TestSteerAgentMessageNotSteerable(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"message":"This message is not running or its agent cannot be steered; send a new message instead","error":"not_steerable"}`))
	})

	_, err := client.SteerAgentMessage(t.Context(), 1, 10, 100, "focus on EU", "")
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusConflict, apiErr.StatusCode)
	assert.Equal(t, "not_steerable", apiErr.Code)
}

func TestStopAgentMessage(t *testing.T) {
	t.Parallel()
	for _, status := range []string{"silenced", "completed", "failed"} {
		t.Run(status, func(t *testing.T) {
			t.Parallel()
			client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/agents/1/threads/10/messages/100/stop", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Empty(t, body)
				w.WriteHeader(http.StatusAccepted)
				writeJSON(t, w, map[string]any{"thread_id": 10, "message_pair_id": 100, "status": status})
			})

			result, err := client.StopAgentMessage(t.Context(), 1, 10, 100)
			require.NoError(t, err)
			assert.Equal(t, &StopAgentMessageResponse{ThreadID: 10, MessagePairID: 100, Status: status}, result)
		})
	}
}

func TestStopAgentMessageError(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(t, w, map[string]any{"message": "Message not found", "error": "not_found"})
	})

	result, err := client.StopAgentMessage(t.Context(), 1, 10, 100)
	require.Nil(t, result)
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusNotFound, apiErr.StatusCode)
	assert.Equal(t, "not_found", apiErr.Code)
}

func TestListInstances(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instances-for-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"name":"instance1"}]`))
	})

	result, err := client.ListInstances(t.Context(), "proj", "pipe", "run-1")
	require.NoError(t, err)
	assert.Contains(t, string(result), "instance1")
}

func TestGetInstance(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instance-details", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"instance1","status":"success"}`))
	})

	result, err := client.GetInstance(t.Context(), "proj", "pipe", "run-1", "my_asset")
	require.NoError(t, err)
	assert.Contains(t, string(result), "instance1")
}

func TestGetInstanceLogs(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instance-logs", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"log":"hello"}]`))
	})

	result, err := client.GetInstanceLogs(t.Context(), "proj", "pipe", "run-1", "step-1", 1)
	require.NoError(t, err)
	assert.Contains(t, string(result), "hello")
}

func TestListGlossaryEntities(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/glossary-entities", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"name":"entity1"}]`))
	})

	result, err := client.ListGlossaryEntities(t.Context())
	require.NoError(t, err)
	assert.Contains(t, string(result), "entity1")
}

func TestGetGlossaryEntity(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/glossary-entity-details", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"entity1","description":"test"}`))
	})

	result, err := client.GetGlossaryEntity(t.Context(), "proj", "entity1")
	require.NoError(t, err)
	assert.Contains(t, string(result), "entity1")
}

func TestGetPipelineErrors(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/pipeline-validation-errors", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"error":"something wrong"}]`))
	})

	errors, err := client.GetPipelineErrors(t.Context())
	require.NoError(t, err)
	require.Len(t, errors, 1)
}

func TestSendAgentMessage(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/agents/1/messages", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)

		body := readJSON(t, r)
		assert.Equal(t, "hello", body["message"])
		assert.NotContains(t, body, "output_schema")

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"thread_id":10,"message_id":100}`))
	})

	result, err := client.SendAgentMessage(t.Context(), 1, "hello", nil, nil)
	require.NoError(t, err)
	assert.Contains(t, string(result), "thread_id")
}

func TestSendAgentMessage_WithOutputSchema(t *testing.T) {
	t.Parallel()
	schema := `{"type":"object","properties":{"meta":{}},"required":["meta"],"additionalProperties":false}`
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.JSONEq(t, `{"message":"hello","output_schema":`+schema+`}`, string(raw))

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"thread_id":10,"message_id":100}`))
	})

	_, err := client.SendAgentMessage(t.Context(), 1, "hello", nil, json.RawMessage(schema))
	require.NoError(t, err)
}

func TestSendAgentMessage_WithThreadID(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body := readJSON(t, r)
		assert.Equal(t, "hello", body["message"])
		assert.InDelta(t, float64(10), body["thread_id"], 0.01)

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"thread_id":10,"message_id":101}`))
	})

	threadID := 10
	result, err := client.SendAgentMessage(t.Context(), 1, "hello", &threadID, nil)
	require.NoError(t, err)
	assert.Contains(t, string(result), "message_id")
}

func TestEncodeRunNote(t *testing.T) {
	t.Parallel()
	assert.Empty(t, encodeRunNote("", nil))
	assert.JSONEq(t, `{"note":"hi","tags":[]}`, encodeRunNote("hi", nil))
	assert.JSONEq(t, `{"note":"","tags":["a","b"]}`, encodeRunNote("", []string{"a", "b"}))
	assert.JSONEq(t, `{"note":"hi","tags":["a"]}`, encodeRunNote("hi", []string{"a"}))
}

func TestTriggerRunWithTags(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body := readJSON(t, r)
		// Note + tags are carried together inside the note field as JSON (the Cloud RunNote format).
		assert.JSONEq(t, `{"note":"Q1 backfill","tags":["nightly","manual"]}`, body["note"].(string))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"message":"Run triggered successfully","run_id":"run-123"}`))
	})

	result, err := client.TriggerRun(t.Context(), "p", "pipe", "2026-01-01", "2026-01-02",
		TriggerRunOptions{Note: "Q1 backfill", Tags: []string{"nightly", "manual"}})
	require.NoError(t, err)
	assert.Equal(t, "run-123", result.RunID)
}

func TestTriggerRunBackfillReturnsURL(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body := readJSON(t, r)
		assert.Equal(t, "day", body["split"])
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"message":"Backfill triggered successfully","multiple_action_id":"abc","split":"day","chunk_size":1,"url":"https://cloud.getbruin.com/acme/projects/p/pipelines/pipe/backfills/abc"}`))
	})

	result, err := client.TriggerRun(t.Context(), "p", "pipe", "2026-01-01", "2026-01-03",
		TriggerRunOptions{Split: "day", ChunkSize: 1})
	require.NoError(t, err)
	assert.Equal(t, "https://cloud.getbruin.com/acme/projects/p/pipelines/pipe/backfills/abc", result.URL)
	assert.Equal(t, "abc", result.MultipleActionID)
}

func TestListBackfills(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/backfills", r.URL.Path)
		assert.Equal(t, "proj", r.URL.Query().Get("project"))
		assert.Equal(t, "pipe", r.URL.Query().Get("pipeline"))
		assert.Equal(t, "5", r.URL.Query().Get("limit"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"id":"m1","project":"proj","pipeline":"pipe","interval_start":"2026-01-01T00:00:00.000Z","interval_end":"2026-01-03T00:00:00.000Z","created_at":"2026-01-01T00:00:00.000Z","runs":[{"run_id":"m1__a"},{"run_id":"m1__b"}]}]`))
	})

	backfills, err := client.ListBackfills(t.Context(), "proj", "pipe", 5)
	require.NoError(t, err)
	require.Len(t, backfills, 1)
	assert.Equal(t, "m1", backfills[0].ID)
	assert.Len(t, backfills[0].Runs, 2)
}

func TestGetBackfillRuns(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/backfills/m1/runs", r.URL.Path)
		assert.Equal(t, "30", r.URL.Query().Get("limit"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"project":"proj","pipeline":"pipe","run_id":"m1__a","interval_start":"2026-01-01T00:00:00.000Z","interval_end":"2026-01-02T00:00:00.000Z","created_at":"2026-01-01T00:00:00.000Z","note":null}]`))
	})

	runs, err := client.GetBackfillRuns(t.Context(), "m1", 30, 0)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, "m1__a", runs[0].RunID)
}

func TestListTeams(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/teams", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"teams": []map[string]any{
				{"id": 1, "name": "Acme", "company_prefix": "acme"},
				{"id": 2, "name": "Globex", "company_prefix": "globex"},
			},
		})
	})

	teams, err := client.ListTeams(t.Context())
	require.NoError(t, err)
	require.Len(t, teams, 2)
	assert.Equal(t, "Acme", teams[0].Name)
	assert.Equal(t, "acme", teams[0].CompanyPrefix)
	assert.Equal(t, 2, teams[1].ID)
}

func TestListDashboards(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/dashboards", r.URL.Path)
		assert.Empty(t, r.URL.RawQuery)
		w.WriteHeader(http.StatusOK)
		// Match the API's snake_case shape exactly, so the tag mapping is covered.
		writeJSON(t, w, map[string]any{
			"dashboards": []map[string]any{
				{"id": 3, "title": "Revenue", "visibility": "team", "updated_at": "2026-07-06T10:00:00+00:00"},
			},
		})
	})

	dashboards, err := client.ListDashboards(t.Context(), false)
	require.NoError(t, err)
	require.Len(t, dashboards, 1)
	assert.Equal(t, "Revenue", *dashboards[0].Title)
	require.NotNil(t, dashboards[0].UpdatedAt)
	assert.Equal(t, "2026-07-06T10:00:00+00:00", *dashboards[0].UpdatedAt)
}

func TestListDashboardsAll(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/dashboards", r.URL.Path)
		assert.Equal(t, "1", r.URL.Query().Get("all"))
		writeJSON(t, w, map[string]any{"dashboards": []map[string]any{}})
	})

	_, err := client.ListDashboards(t.Context(), true)
	require.NoError(t, err)
}

func TestListDashboardFoldersAll(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/dashboard-folders", r.URL.Path)
		assert.Equal(t, "1", r.URL.Query().Get("all"))
		writeJSON(t, w, map[string]any{"folders": []DashboardFolder{}})
	})

	_, err := client.ListDashboardFolders(t.Context(), true)
	require.NoError(t, err)
}

func TestGetDashboard(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/dashboards/3", r.URL.Path)
		// No --state: the server default, so no query param.
		assert.Empty(t, r.URL.RawQuery)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"id":           3,
			"title":        "Revenue",
			"visibility":   "team",
			"state":        map[string]any{"widgets": []any{}},
			"has_draft":    true,
			"is_published": false,
		})
	})

	dashboard, err := client.GetDashboard(t.Context(), 3, "")
	require.NoError(t, err)
	assert.Equal(t, 3, dashboard.ID)
	assert.JSONEq(t, `{"widgets":[]}`, string(dashboard.State))
	require.NotNil(t, dashboard.HasDraft)
	assert.True(t, *dashboard.HasDraft)
	require.NotNil(t, dashboard.IsPublished)
	assert.False(t, *dashboard.IsPublished)
}

func TestGetDashboardWithState(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/dashboards/3", r.URL.Path)
		// --state draft is passed through as ?state=draft.
		assert.Equal(t, "draft", r.URL.Query().Get("state"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"id":         3,
			"visibility": "team",
			"state":      map[string]any{"draft": true},
		})
	})

	dashboard, err := client.GetDashboard(t.Context(), 3, "draft")
	require.NoError(t, err)
	assert.JSONEq(t, `{"draft":true}`, string(dashboard.State))
}

func TestCreateDashboard(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/dashboards", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "New Dash", body["title"])
		assert.Equal(t, "private", body["visibility"])
		assert.EqualValues(t, 7, body["agent_id"])
		assert.NotNil(t, body["state"])

		w.WriteHeader(http.StatusCreated)
		title := "New Dash"
		boundAgent := 7
		writeJSON(t, w, Dashboard{ID: 9, Title: &title, Visibility: "private", URL: "https://cloud.getbruin.com/acme/dashboards/9?mode=edit", AgentID: &boundAgent})
	})

	dashboard, err := client.CreateDashboard(t.Context(), "New Dash", "private", 7, "", map[string]any{"widgets": []any{}})
	require.NoError(t, err)
	assert.Equal(t, 9, dashboard.ID)
	assert.Equal(t, "https://cloud.getbruin.com/acme/dashboards/9?mode=edit", dashboard.URL)
	// The bound agent comes back on the response so the CLI can warn when none resolved.
	require.NotNil(t, dashboard.AgentID)
	assert.Equal(t, 7, *dashboard.AgentID)
}

func TestCreateDashboardOmitsAgentIDWhenZero(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		// No agent id given, so the field is omitted and the server applies its
		// token-agent fallback rather than clearing the binding.
		_, hasAgentID := body["agent_id"]
		assert.False(t, hasAgentID)
		// An empty folder name is omitted so the dashboard stays unfiled.
		_, hasFolder := body["folder_name"]
		assert.False(t, hasFolder)

		w.WriteHeader(http.StatusCreated)
		title := "New Dash"
		writeJSON(t, w, Dashboard{ID: 9, Title: &title, Visibility: "team"})
	})

	_, err := client.CreateDashboard(t.Context(), "New Dash", "", 0, "", nil)
	require.NoError(t, err)
}

func TestCreateDashboardWithFolder(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		// A non-empty folder name is sent so the server files (or creates) the folder.
		assert.Equal(t, "Finance", body["folder_name"])

		w.WriteHeader(http.StatusCreated)
		title := "New Dash"
		folder := "Finance"
		writeJSON(t, w, Dashboard{ID: 9, Title: &title, Visibility: "private", FolderName: &folder})
	})

	dashboard, err := client.CreateDashboard(t.Context(), "New Dash", "private", 0, "Finance", nil)
	require.NoError(t, err)
	require.NotNil(t, dashboard.FolderName)
	assert.Equal(t, "Finance", *dashboard.FolderName)
}

func TestListDashboardFolders(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/dashboard-folders", r.URL.Path)

		writeJSON(t, w, map[string]any{"folders": []DashboardFolder{
			{ID: 1, Name: "Finance", DashboardCount: 2},
			// An empty folder still comes back, with a zero count.
			{ID: 2, Name: "Empty", DashboardCount: 0},
		}})
	})

	folders, err := client.ListDashboardFolders(t.Context(), false)
	require.NoError(t, err)
	require.Len(t, folders, 2)
	assert.Equal(t, DashboardFolder{ID: 1, Name: "Finance", DashboardCount: 2}, folders[0])
	assert.Equal(t, 0, folders[1].DashboardCount)
}

func TestUpdateDashboard(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/dashboards/9", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "Renamed", body["title"])
		// omitted fields are left out so the server leaves them unchanged
		_, hasVisibility := body["visibility"]
		assert.False(t, hasVisibility)

		w.WriteHeader(http.StatusOK)
		title := "Renamed"
		writeJSON(t, w, Dashboard{ID: 9, Title: &title, Visibility: "team", URL: "https://cloud.getbruin.com/acme/dashboards/9?mode=edit"})
	})

	dashboard, err := client.UpdateDashboard(t.Context(), 9, map[string]any{"title": "Renamed"})
	require.NoError(t, err)
	assert.Equal(t, 9, dashboard.ID)
	assert.Equal(t, "Renamed", *dashboard.Title)
}

func TestDeleteDashboard(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/dashboards/9", r.URL.Path)

		writeJSON(t, w, map[string]bool{"success": true})
	})

	require.NoError(t, client.DeleteDashboard(t.Context(), 9))
}

func TestPublishDashboard(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/dashboards/9/publish", r.URL.Path)

		w.WriteHeader(http.StatusOK)
		title := "Q1 Revenue"
		writeJSON(t, w, Dashboard{ID: 9, Title: &title, Visibility: "team", URL: "https://cloud.getbruin.com/acme/dashboards/9"})
	})

	dashboard, err := client.PublishDashboard(t.Context(), 9)
	require.NoError(t, err)
	assert.Equal(t, 9, dashboard.ID)
	assert.Equal(t, "Q1 Revenue", *dashboard.Title)
}

func TestListScheduledAgents(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/scheduled-agents", r.URL.Path)

		w.WriteHeader(http.StatusOK)
		title := "Nightly"
		cron := "0 0 * * *"
		writeJSON(t, w, map[string]any{
			"scheduled_agents": []ScheduledAgent{{ID: 3, Title: &title, IsActive: true, ScheduleCron: &cron}},
		})
	})

	runs, err := client.ListScheduledAgents(t.Context())
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, 3, runs[0].ID)
	assert.True(t, runs[0].IsActive)
}

func TestGetScheduledAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/scheduled-agents/5", r.URL.Path)

		w.WriteHeader(http.StatusOK)
		title := "Nightly"
		cron := "0 0 * * *"
		writeJSON(t, w, ScheduledAgent{ID: 5, Title: &title, IsActive: true, ScheduleCron: &cron})
	})

	run, err := client.GetScheduledAgent(t.Context(), 5)
	require.NoError(t, err)
	assert.Equal(t, 5, run.ID)
	assert.Equal(t, "Nightly", *run.Title)
	assert.Equal(t, "0 0 * * *", *run.ScheduleCron)
}

func TestGetScheduledAgent_NotFound(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(t, w, map[string]any{"message": "Scheduled agent not found", "error": "not_found"})
	})

	// A 404 surfaces as an error, not a zero-value run.
	_, err := client.GetScheduledAgent(t.Context(), 999)
	require.Error(t, err)
}

func TestCreateScheduledAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/scheduled-agents", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.EqualValues(t, 7, body["agent_id"])
		assert.Equal(t, "Daily", body["title"])

		w.WriteHeader(http.StatusCreated)
		title := "Daily"
		writeJSON(t, w, ScheduledAgent{ID: 11, Title: &title, IsActive: false})
	})

	run, err := client.CreateScheduledAgent(t.Context(), map[string]any{"agent_id": 7, "title": "Daily"})
	require.NoError(t, err)
	assert.Equal(t, 11, run.ID)
	// Created as a draft — never active from the API.
	assert.False(t, run.IsActive)
}

func TestUpdateScheduledAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/scheduled-agents/11", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "Renamed", body["title"])

		w.WriteHeader(http.StatusOK)
		title := "Renamed"
		writeJSON(t, w, ScheduledAgent{ID: 11, Title: &title})
	})

	run, err := client.UpdateScheduledAgent(t.Context(), 11, map[string]any{"title": "Renamed"})
	require.NoError(t, err)
	assert.Equal(t, "Renamed", *run.Title)
}

func TestTriggerScheduledAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/scheduled-agents/11/trigger", r.URL.Path)

		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, ScheduledAgentExecution{ExecutionID: 42, ThreadID: 99})
	})

	execution, err := client.TriggerScheduledAgent(t.Context(), 11)
	require.NoError(t, err)
	assert.Equal(t, 42, execution.ExecutionID)
	assert.Equal(t, 99, execution.ThreadID)
}

func TestResetScheduledAgentThread(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/scheduled-agents/11/reset-thread", r.URL.Path)

		writeJSON(t, w, map[string]any{"id": 11, "same_thread": true, "execution_thread_id": nil})
	})

	run, err := client.ResetScheduledAgentThread(t.Context(), 11)
	require.NoError(t, err)
	require.NotNil(t, run.SameThread)
	assert.True(t, *run.SameThread)
	assert.Nil(t, run.ExecutionThreadID)
}

func TestDeleteScheduledAgent(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/scheduled-agents/11", r.URL.Path)

		writeJSON(t, w, map[string]bool{"success": true})
	})

	require.NoError(t, client.DeleteScheduledAgent(t.Context(), 11))
}

func TestGetNotificationRuleSchema(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/notification-rules/schema", r.URL.Path)
		writeJSON(t, w, map[string]any{"schema_version": 1})
	})

	schema, err := client.GetNotificationRuleSchema(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"schema_version":1}`, string(schema))
}

func TestListNotificationRules(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/notification-rules", r.URL.Path)
		writeJSON(t, w, map[string]any{
			"rules": []map[string]any{{
				"id": 4, "name": "Failures", "enabled": true,
				"subscriptions": []any{}, "deliveries": []any{},
			}},
		})
	})

	rules, err := client.ListNotificationRules(t.Context())
	require.NoError(t, err)
	require.Len(t, rules, 1)
	assert.Equal(t, 4, rules[0].ID)
	assert.Equal(t, "Failures", rules[0].Name)
	assert.True(t, rules[0].Enabled)
}

func TestCreateNotificationRule(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/notification-rules", r.URL.Path)
		body := readJSON(t, r)
		assert.Equal(t, "Failures", body["name"])
		assert.Equal(t, true, body["enabled"])
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, map[string]any{"rule": map[string]any{
			"id": 5, "name": "Failures", "enabled": true,
			"subscriptions": []any{}, "deliveries": []any{},
		}})
	})

	rule, err := client.CreateNotificationRule(t.Context(), map[string]any{"name": "Failures", "enabled": true})
	require.NoError(t, err)
	assert.Equal(t, 5, rule.ID)
	assert.Equal(t, "Failures", rule.Name)
}

func TestUpdateNotificationRule(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/notification-rules/5", r.URL.Path)
		body := readJSON(t, r)
		assert.Equal(t, false, body["enabled"])
		writeJSON(t, w, map[string]any{"rule": map[string]any{
			"id": 5, "name": "Failures", "enabled": false,
			"subscriptions": []any{}, "deliveries": []any{},
		}})
	})

	rule, err := client.UpdateNotificationRule(t.Context(), 5, map[string]any{"enabled": false})
	require.NoError(t, err)
	assert.False(t, rule.Enabled)
}

func TestDeleteNotificationRule(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/notification-rules/8", r.URL.Path)
		writeJSON(t, w, map[string]any{"success": true, "deleted_rule_id": 8})
	})

	require.NoError(t, client.DeleteNotificationRule(t.Context(), 8))
}

func TestGetCostExplorerSchema(t *testing.T) {
	t.Parallel()
	var gotPath string
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		writeJSON(t, w, CostExplorerSchema{
			Platform:           "bigquery",
			AvailablePlatforms: []string{"bigquery"},
			Dimensions:         []CostDimension{{Key: "pipeline_id", Label: "Pipeline"}},
			Filters:            []CostFilterField{{Field: "pipeline_id", Op: "in", Multiple: true}},
			TimeDimensions:     []string{"day", "week", "month"},
		})
	})

	schema, err := client.GetCostExplorerSchema(t.Context(), "databricks")
	require.NoError(t, err)
	assert.Equal(t, "/cost-explorer/schema?platform=databricks", gotPath)
	assert.Equal(t, "bigquery", schema.Platform)
	assert.Equal(t, []string{"day", "week", "month"}, schema.TimeDimensions)
	require.Len(t, schema.Dimensions, 1)
	assert.Equal(t, "pipeline_id", schema.Dimensions[0].Key)
}

func TestGetCostExplorer(t *testing.T) {
	t.Parallel()
	var gotBody map[string]any
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		gotBody = readJSON(t, r)
		next := 2
		writeJSON(t, w, CostExplorerResponse{
			Platform:     "bigquery",
			TotalRows:    3,
			ReturnedRows: 2,
			Offset:       0,
			Truncated:    true,
			NextOffset:   &next,
			Rows:         []map[string]any{{"pipeline_id": "daily-etl", "total_cost_usd": 42.5}},
		})
	})

	resp, err := client.GetCostExplorer(t.Context(), CostExplorerRequest{
		StartDate: "2026-07-01",
		EndDate:   "2026-07-31",
		Dimension: "pipeline_id",
		Filters:   []CostFilter{{Field: "pipeline_id", Op: "in", Value: []string{"daily-etl"}}},
		Limit:     2,
	})
	require.NoError(t, err)
	assert.Equal(t, "2026-07-01", gotBody["start_date"])
	assert.Equal(t, "pipeline_id", gotBody["dimension"])
	assert.Equal(t, 3, resp.TotalRows)
	require.NotNil(t, resp.NextOffset)
	assert.Equal(t, 2, *resp.NextOffset)
}

func TestListAuditLogs(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/audit-logs", r.URL.Path)
		q := r.URL.Query()
		assert.Equal(t, []string{"login", "new_conn"}, q["types[]"])
		assert.Equal(t, []string{"7"}, q["userIds[]"])
		assert.Equal(t, "2026-07-01", q.Get("startDate"))
		assert.Equal(t, "50", q.Get("limit"))
		assert.Equal(t, "10", q.Get("offset"))
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"auditLogs": []AuditLog{
				{Type: "login", UserIdentifier: "alice@example.com"},
			},
			"total": 1,
		})
	})

	logs, err := client.ListAuditLogs(t.Context(), AuditLogListOptions{
		Types:     []string{"login", "new_conn"},
		UserIDs:   []string{"7"},
		StartDate: "2026-07-01",
		Limit:     50,
		Offset:    10,
	})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	assert.Equal(t, "login", logs[0].Type)
	assert.Equal(t, "alice@example.com", logs[0].UserIdentifier)
}

func TestListTeamRolesAndMembers(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		w.WriteHeader(http.StatusOK)
		switch r.URL.Path {
		case "/team/roles":
			_, _ = w.Write([]byte(`{"roles":[{"key":"custom-3","name":"On-call","description":"Copied from Catalog User.","custom":true,"permissions":["pipeline:list","pipeline:run:re-run"]}]}`))
		case "/team/members":
			_, _ = w.Write([]byte(`{"members":[{"id":7,"name":"Alex","email":"alex@example.com","role":"custom-3","role_name":"On-call","owner":false,"bruin_employee":false,"expires_at":null}]}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	})

	roles, err := client.ListTeamRoles(t.Context())
	require.NoError(t, err)
	require.Len(t, roles, 1)
	assert.True(t, roles[0].Custom)
	assert.Equal(t, []string{"pipeline:list", "pipeline:run:re-run"}, roles[0].Permissions)

	members, err := client.ListTeamMembers(t.Context())
	require.NoError(t, err)
	require.Len(t, members, 1)
	assert.Equal(t, "On-call", *members[0].RoleName)
	assert.Nil(t, members[0].ExpiresAt)
}

func TestListRunStates(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/scheduled-agents/7/run-states", r.URL.Path)
		assert.Equal(t, http.MethodGet, r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"run_states":[{"name":"a.md","content":"x"},{"name":"b.md","content":"y"}]}`))
	})

	states, err := client.ListRunStates(t.Context(), 7)
	require.NoError(t, err)
	require.Len(t, states, 2)
	assert.Equal(t, "a.md", states[0].Name)
	assert.Equal(t, "x", states[0].Content)
}

func TestGetRunState(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/scheduled-agents/7/run-states/notes.md", r.URL.Path)
		assert.Equal(t, http.MethodGet, r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"notes.md","content":"hello"}`))
	})

	state, err := client.GetRunState(t.Context(), 7, "notes.md")
	require.NoError(t, err)
	assert.Equal(t, "notes.md", state.Name)
	assert.Equal(t, "hello", state.Content)
}

func TestSetRunState(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/scheduled-agents/7/run-states/notes.md", r.URL.Path)
		assert.Equal(t, http.MethodPut, r.Method)
		body := readJSON(t, r)
		assert.Equal(t, "new content", body["content"])
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"name":"notes.md","content":"new content"}`))
	})

	state, err := client.SetRunState(t.Context(), 7, "notes.md", "new content")
	require.NoError(t, err)
	assert.Equal(t, "new content", state.Content)
}

// A name with characters that need percent-encoding must be escaped in the path
// so it can't break out of the run-states segment.
func TestSetRunStateEscapesName(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/scheduled-agents/7/run-states/my%20notes.md", r.URL.EscapedPath())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"my notes.md","content":"x"}`))
	})

	_, err := client.SetRunState(t.Context(), 7, "my notes.md", "x")
	require.NoError(t, err)
}

func TestDeleteRunState(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/scheduled-agents/7/run-states/gone.md", r.URL.Path)
		assert.Equal(t, http.MethodDelete, r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"success":true}`))
	})

	err := client.DeleteRunState(t.Context(), 7, "gone.md")
	require.NoError(t, err)
}

func TestRunConnectionSetQuery_Success(t *testing.T) {
	t.Parallel()
	var gotPath, gotMethod string
	var gotBody map[string]any
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotMethod = r.Method
		gotBody = readJSON(t, r)
		writeJSON(t, w, map[string]any{
			"columns":      []string{"n", "label"},
			"column_types": []string{"INT8", "VARCHAR"},
			"rows":         [][]any{{1, "a"}, {2, "b"}},
			"rendered_sql": "SELECT 1 AS n",
		})
	})

	res, err := client.RunConnectionSetQuery(t.Context(), 42, "warehouse_prod", "SELECT 1 AS n", false)
	require.NoError(t, err)

	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/connection-sets/42/query", gotPath)
	assert.Equal(t, "warehouse_prod", gotBody["connection"])
	assert.Equal(t, "SELECT 1 AS n", gotBody["query"])
	// Cloud query mode never sends template variables.
	_, hasParams := gotBody["query_params"]
	assert.False(t, hasParams, "query_params must never be sent")
	_, hasBypass := gotBody["bypass_soft_limit"]
	assert.False(t, hasBypass)

	assert.Equal(t, []string{"n", "label"}, res.Columns)
	assert.Equal(t, []string{"INT8", "VARCHAR"}, res.ColumnTypes)
	assert.Len(t, res.Rows, 2)
	assert.Equal(t, "SELECT 1 AS n", res.RenderedSQL)
}

func TestRunConnectionSetQuery_SurfacesAPIError(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		writeJSON(t, w, map[string]any{
			"message": "Only read-only queries (SELECT / WITH) are allowed on this endpoint.",
			"error":   "query_error",
		})
	})

	_, err := client.RunConnectionSetQuery(t.Context(), 42, "conn", "DROP TABLE users", false)
	require.Error(t, err)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusUnprocessableEntity, apiErr.StatusCode)
	assert.Equal(t, "query_error", apiErr.Code)
	assert.Contains(t, apiErr.Message, "read-only")
}

func TestRunConnectionSetQuery_SendsBypassSoftLimit(t *testing.T) {
	t.Parallel()
	var gotBody map[string]any
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotBody = readJSON(t, r)
		writeJSON(t, w, map[string]any{"columns": []string{"n"}, "rows": [][]any{{1}}})
	})

	_, err := client.RunConnectionSetQuery(t.Context(), 42, "conn", "SELECT 1", true)
	require.NoError(t, err)
	assert.Equal(t, true, gotBody["bypass_soft_limit"])
}

func TestRunConnectionSetQuery_PreservesLargeIntegerPrecision(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		// 2^53+1 cannot be represented as float64; default decoding would round it.
		_, _ = w.Write([]byte(`{"columns":["id"],"rows":[[9007199254740993]]}`))
	})

	res, err := client.RunConnectionSetQuery(t.Context(), 1, "c", "SELECT id", false)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	assert.Equal(t, json.Number("9007199254740993"), res.Rows[0][0])
}

func TestListSemanticLayers(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/semantic-layers", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"semantic_layers": []map[string]any{
				{"id": 3, "name": "sales", "updated_at": "2026-07-06T10:00:00+00:00"},
			},
		})
	})

	layers, err := client.ListSemanticLayers(t.Context())
	require.NoError(t, err)
	require.Len(t, layers, 1)
	assert.Equal(t, "sales", layers[0].Name)
	require.NotNil(t, layers[0].UpdatedAt)
	assert.Equal(t, "2026-07-06T10:00:00+00:00", *layers[0].UpdatedAt)
}

func TestGetSemanticLayer(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/semantic-layers/3", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, map[string]any{
			"id": 3, "name": "sales", "state": map[string]any{"name": "sales", "source": map[string]any{"table": "raw.sales"}},
		})
	})

	layer, err := client.GetSemanticLayer(t.Context(), 3)
	require.NoError(t, err)
	assert.Equal(t, 3, layer.ID)
	assert.JSONEq(t, `{"name":"sales","source":{"table":"raw.sales"}}`, string(layer.State))
}

func TestCreateSemanticLayer(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/semantic-layers", r.URL.Path)

		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "sales", body["name"])
		assert.NotNil(t, body["state"])

		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, SemanticLayer{ID: 9, Name: "sales"})
	})

	layer, err := client.CreateSemanticLayer(t.Context(), "sales", map[string]any{"source": map[string]any{"table": "raw.sales"}})
	require.NoError(t, err)
	assert.Equal(t, 9, layer.ID)
	assert.Equal(t, "sales", layer.Name)
}

func TestCreateSemanticLayerOmitsStateWhenNil(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "sales", body["name"])
		_, hasState := body["state"]
		assert.False(t, hasState)
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, SemanticLayer{ID: 9, Name: "sales"})
	})

	_, err := client.CreateSemanticLayer(t.Context(), "sales", nil)
	require.NoError(t, err)
}

func TestUpdateSemanticLayer(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/semantic-layers/9", r.URL.Path)
		w.WriteHeader(http.StatusOK)
		writeJSON(t, w, SemanticLayer{ID: 9, Name: "sales_v2"})
	})

	layer, err := client.UpdateSemanticLayer(t.Context(), 9, map[string]any{"name": "sales_v2"})
	require.NoError(t, err)
	assert.Equal(t, "sales_v2", layer.Name)
}

func TestDeleteSemanticLayer(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodDelete, r.Method)
		assert.Equal(t, "/semantic-layers/9", r.URL.Path)
		w.WriteHeader(http.StatusOK)
	})

	require.NoError(t, client.DeleteSemanticLayer(t.Context(), 9))
}

func TestListAgentQueries(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/queries", r.URL.Path)
		assert.Equal(t, "3", r.URL.Query().Get("agent_id"))
		assert.Equal(t, "2026-11-01", r.URL.Query().Get("since"))
		assert.Equal(t, "90", r.URL.Query().Get("before"))
		assert.False(t, r.URL.Query().Has("thread_id"))
		// Match the API's snake_case shape exactly, so the tag mapping is covered.
		writeJSON(t, w, map[string]any{
			"queries": []map[string]any{{
				"message_pair_id": 80,
				"agent":           map[string]any{"id": 3, "name": "Sales"},
				"thread":          map[string]any{"id": 7, "title": "Findings: Improvements", "type": "scheduled_execution"},
				"scheduled_run":   map[string]any{"id": 5, "title": "Findings: Improvements", "kind": "scout"},
				"started_by":      nil,
				"query":           "select 1",
				"connection":      "warehouse",
				"success":         true,
				"rows":            [][]any{{1}},
				"row_count":       1,
			}},
			"next_before": 80,
		})
	})

	page, err := client.ListAgentQueries(t.Context(), ListAgentQueriesOptions{AgentID: 3, Since: "2026-11-01", Before: 90})
	require.NoError(t, err)
	require.Len(t, page.Queries, 1)
	q := page.Queries[0]
	assert.Equal(t, AgentQueryRef{ID: 3, Name: "Sales"}, q.Agent)
	assert.Equal(t, "scheduled_execution", q.Thread.Type)
	require.NotNil(t, q.ScheduledRun)
	assert.Equal(t, "scout", q.ScheduledRun.Kind)
	assert.Nil(t, q.StartedBy)
	require.NotNil(t, page.NextBefore)
	assert.Equal(t, 80, *page.NextBefore)
}

func TestListAgentQueriesKeepsLargeIntegers(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"queries":[{"agent":{"id":3,"name":"Sales"},"thread":{"id":7,"type":"chat"},"query":"select id","rows":[[9007199254740993]]}],"next_before":null}`))
	})

	page, err := client.ListAgentQueries(t.Context(), ListAgentQueriesOptions{})
	require.NoError(t, err)
	assert.Equal(t, json.Number("9007199254740993"), page.Queries[0].Rows[0][0])
}
