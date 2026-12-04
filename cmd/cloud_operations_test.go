package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/shlex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloudOperationalCommands(t *testing.T) {
	scope := []string{"-p", "p", "--pipeline", "daily"}
	for _, tc := range []struct {
		name         string
		args         []string
		method, path string
		query        map[string]string
		body         map[string]any
	}{
		{"history", append([]string{"assets", "runs", "--asset", "orders", "--offset", "2"}, scope...), "GET", "/asset-runs", map[string]string{"asset": "orders", "limit": "10", "offset": "2"}, nil},
		{"lineage", append([]string{"assets", "lineage", "--asset", "orders", "--direction", "both"}, scope...), "GET", "/asset-lineage", map[string]string{"direction": "both", "depth": "1"}, nil},
		{"metrics", append([]string{"instances", "metrics", "--run-id", "r", "--step-id", "step"}, scope...), "GET", "/asset-instance-metrics", map[string]string{"try_number": "1"}, nil},
		{"health", append([]string{"assets", "health-create", "--asset", "orders", "--start", "2026-01-01", "--end", "2026-01-02", "--status", "failed", "--yes"}, scope...), "POST", "/asset-health/manual-entries", nil, map[string]any{"confirm": true, "status": "failed", "asset": "orders"}},
		{"rerun", append([]string{"assets", "rerun", "--asset", "orders", "--run-id", "r", "--step-id", "query", "--downstream=false", "--yes"}, scope...), "POST", "/rerun-asset", nil, map[string]any{"confirm": true, "downstream": false, "step_ids": []any{"query"}}},
		{"delete run", append([]string{"runs", "delete", "--run-id", "r", "--reason", "test", "--yes"}, scope...), "DELETE", "/pipeline-run", nil, map[string]any{"confirm": true, "run_id": "r", "reason": "test"}},
		{"edit note", append([]string{"runs", "set-note", "--run-id", "r", "--note", "", "--yes"}, scope...), "PATCH", "/pipeline-run", nil, map[string]any{"note": ""}},
		{"delete backfill", []string{"backfills", "delete", "--id", "group", "--yes"}, "DELETE", "/backfills/group", nil, map[string]any{"confirm": true}},
		{"mark backfill", []string{"backfills", "mark", "--id", "group", "--status", "failed", "--yes"}, "POST", "/backfills/group/mark", nil, map[string]any{"status": "failed"}},
		{"skip assets", []string{"backfills", "skip-assets", "--id", "group", "--asset", "orders", "--yes"}, "POST", "/backfills/group/skip-assets", nil, map[string]any{"assets": []any{"orders"}}},
		{"types", []string{"connections", "types"}, "GET", "/connection-types", nil, nil},
		{"guide", []string{"dashboards", "guide"}, "GET", "/dashboards/guide", nil, nil},
		{"models", []string{"semantic-models", "list"}, "GET", "/semantic-models", nil, nil},
		{"model", []string{"semantic-models", "get", "--name", "orders"}, "GET", "/semantic-models/orders", nil, nil},
		{"pipeline filters", []string{"pipelines", "search", "--name", "daily", "--has-schedule=false", "--limit", "2"}, "GET", "/pipelines", map[string]string{"has_schedule": "0", "include_assets": "0", "limit": "2"}, nil},
		{"asset filters", []string{"assets", "search", "--pipeline", "daily", "--name", "orders"}, "GET", "/pipeline-assets", map[string]string{"name": "daily", "asset_name": "orders"}, nil},
		{"instance filters", append([]string{"instances", "search", "--run-id", "r", "--status", "failed", "--limit", "3"}, scope...), "POST", "/asset-instances-for-run", nil, map[string]any{"status": "failed", "limit": float64(3)}},
		{"run filters", []string{"runs", "list", "--pipelines", "daily", "--pipelines", "weekly", "--tag", "urgent", "--status", "failed", "--limit", "3"}, "GET", "/pipeline-runs", map[string]string{"pipelines[]": "daily", "tags[]": "urgent", "limit": "3"}, nil},
		{"intersecting list filters", []string{"runs", "list", "--pipeline", "daily", "--pipelines", "weekly"}, "GET", "/pipeline-runs", map[string]string{"name": "daily", "pipelines[]": "weekly"}, nil},
		{"intersecting search filters", []string{"runs", "search", "--pipeline", "daily", "--pipelines", "weekly"}, "GET", "/pipeline-runs", map[string]string{"name": "daily", "pipelines[]": "weekly"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, tc.path, r.URL.Path)
				for key, value := range tc.query {
					assert.Equal(t, value, r.URL.Query().Get(key), key)
				}
				if tc.body != nil {
					var body map[string]any
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					for key, value := range tc.body {
						assert.Equal(t, value, body[key], key)
					}
				}
				_, _ = w.Write([]byte(`{"success":true}`))
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
			t.Chdir(t.TempDir())
			_, err := runCloudCLI(t, tc.args...)
			require.NoError(t, err)
			require.True(t, called)
		})
	}
}

func TestCloudMutationNeedsConfirmation(t *testing.T) {
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "delete", "-p", "p", "--pipeline", "daily", "--run-id", "r")
	require.ErrorContains(t, err, "--yes")
}

func TestCloudSemanticQueryUsesGovernedEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/connection-sets/7/query", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		query, ok := body["semantic_query"].(map[string]any)
		if assert.True(t, ok) {
			assert.Equal(t, "orders", query["model"])
			assert.Equal(t, []any{"revenue"}, query["metrics"])
			assert.Equal(t, []any{map[string]any{"name": "created_at", "granularity": "month"}}, query["dimensions"])
			assert.InDelta(t, 3, query["limit"], 0)
		}
		assert.NotContains(t, body, "query")
		_, _ = w.Write([]byte(`{"rows":[{"order_id":9007199254740993}]}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	output, err := runCloudCLI(t, "semantic-models", "query", "--connection-set-id", "7", "--model", "orders", "--metric", "revenue", "--dimension", "created_at:month", "--limit", "3")
	require.NoError(t, err)
	require.Contains(t, output, "9007199254740993")
}

func TestCloudLogPaginationAndLatestAttempt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instance-logs", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, true, body["latest_attempt"])
		assert.NotContains(t, body, "try_number")
		assert.InDelta(t, 3, body["page"], 0)
		assert.InDelta(t, 40, body["page_size"], 0)
		assert.Equal(t, "asc", body["order"])
		_, _ = w.Write([]byte(`{"order":"asc","try_number":4,"logs":{"sections":[{"rows":[{"level":"info","message":"SELECT"},{"level":"info","message":"FROM"}]}]}}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	out, err := runCloudCLI(t, "instances", "logs", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--step-id", "step", "--latest-attempt", "--page", "3", "--page-size", "40", "--order", "asc")
	require.NoError(t, err)
	require.Contains(t, out, "[info] SELECT\n  [info] FROM")
}

func TestCloudFailedLogsPaginationHintCanBeRun(t *testing.T) {
	logCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "acme", r.Header.Get("X-Bruin-Team"))
		switch r.URL.Path {
		case "/asset-instances-for-run":
			_, _ = w.Write([]byte(`{"asset_instances":{"orders":{"asset":"orders","steps":{"main":[{"name":"query","stepId":"orders.query","tryNumber":4,"status":"failed"}]}}}}`))
		case "/asset-instance-logs":
			logCalls++
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.Equal(t, "r'1", body["run_id"])
			assert.Equal(t, "orders.query", body["step_id"])
			assert.InDelta(t, 4, body["try_number"], 0)
			if logCalls == 1 {
				_, _ = w.Write([]byte(`{"project":"p","pipeline":"daily","run_id":"r'1","step_id":"orders.query","order":"asc","try_number":4,"logs":{"pagination":{"page":1,"pageSize":20,"hasMorePages":true},"sections":[]}}`))
			} else {
				assert.InDelta(t, 2, body["page"], 0)
				assert.InDelta(t, 20, body["page_size"], 0)
				assert.Equal(t, "asc", body["order"])
				_, _ = w.Write([]byte(`{"logs":{"sections":[]}}`))
			}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	out, err := runCloudCLI(t, "instances", "failed-logs", "-p", "p", "--pipeline", "daily", "--run-id", "r'1", "--team", "acme", "--environment", "staging")
	require.NoError(t, err)
	require.Contains(t, out, "--team 'acme' --environment 'staging'")
	_, hint, found := strings.Cut(out, "More logs: ")
	require.True(t, found)
	args, err := shlex.Split(strings.TrimSpace(hint))
	require.NoError(t, err)
	require.Equal(t, []string{"bruin", "cloud", "instances", "logs"}, args[:4])
	_, err = runCloudCLI(t, args[2:]...)
	require.NoError(t, err)
	require.Equal(t, 2, logCalls)
}

func TestCloudExternalDependencyReusesInstanceEndpoints(t *testing.T) {
	requests := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path)
		if r.URL.Path == "/asset-instance-details" {
			_, _ = w.Write([]byte(`{"asset_instance":{"steps":{"prerequisites":[{"name":"upstream","instance":{"taskId":"orders.prerequisite.upstream"}}]}}}`))
			return
		}
		assert.Equal(t, "/mark-asset-instances", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, []any{"orders.prerequisite.upstream"}, body["asset_instance_ids"])
		assert.Equal(t, "success", body["status"])
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "mark-dependency", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--asset", "orders", "--dependency", "upstream", "--status", "success", "--yes")
	require.NoError(t, err)
	require.Equal(t, []string{"/asset-instance-details", "/mark-asset-instances"}, requests)
}

func TestCloudTriggerForwardsPriorityAndOverrides(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.InDelta(t, 0, body["priority"], 0)
		assert.Equal(t, "custom", body["run_id"])
		assert.Equal(t, map[string]any{"orders": map[string]any{"FULL_REFRESH": float64(1)}}, body["asset_overrides"])
		_, _ = w.Write([]byte(`{"run_id":"custom"}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "trigger", "-p", "p", "--pipeline", "daily", "--start-date", "2026-01-01", "--end-date", "2026-01-02", "--priority", "0", "--run-id", "custom", "--asset-overrides", `{"orders":{"FULL_REFRESH":1}}`)
	require.NoError(t, err)
}

func TestCloudDiagnoseBoundsFailuresAndIgnoresRecoveredAttempts(t *testing.T) {
	logCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pipeline-run":
			_, _ = w.Write([]byte(`{"data":{"run_id":"r","status":"failed"}}`))
		case "/asset-instances-for-run":
			_, _ = w.Write([]byte(`{"asset_instances":{"orders":{"asset":"orders","status":"degraded","steps":{"main":[{"name":"query","stepId":"orders.query","tryNumber":1,"status":"failed"},{"name":"query","stepId":"orders.query","tryNumber":2,"status":"success"}],"checks":{"custom":[{"name":"quality","instance":{"stepId":"orders.check","tryNumber":3,"status":"failed"}}]}}},"other":{"asset":"other","status":"failed","steps":{"main":[{"stepId":"other.query","status":"failed","tryNumber":1}]}},"blocked":{"asset":"blocked","status":"upstream_failed"}}}`))
		case "/asset-instance-logs":
			logCalls++
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.Equal(t, "orders.check", body["step_id"])
			assert.InDelta(t, 3, body["try_number"], 0)
			_, _ = w.Write([]byte(`{"logs":{"sections":[{"rows":[{"level":"error","message":"ERROR: broken check"}]}]}}`))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	output, err := runCloudCLI(t, "runs", "diagnose", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--max-failed-steps", "1", "-o", "json")
	require.NoError(t, err)
	var report map[string]any
	require.NoError(t, json.Unmarshal([]byte(output), &report))
	require.InDelta(t, 2, report["total_failed_steps"], 0)
	require.Equal(t, true, report["failed_steps_truncated"])
	require.Equal(t, []any{"blocked"}, report["upstream_blocked_assets"])
	require.Equal(t, 1, logCalls)
}
