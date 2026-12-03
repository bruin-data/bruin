package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloudRunsListFiltersOnServer(t *testing.T) {
	for _, response := range []string{`[{"run_id":"older-failure","status":"failed"}]`, `[]`} {
		t.Run(response, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/pipeline-runs", r.URL.Path)
				assert.Equal(t, "failed", r.URL.Query().Get("status"))
				assert.Equal(t, "3", r.URL.Query().Get("limit"))
				assert.Equal(t, "2", r.URL.Query().Get("offset"))
				_, _ = w.Write([]byte(response))
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
			t.Chdir(t.TempDir())
			output, err := captureStdout(t, func() error {
				return cloudRunsList().Run(t.Context(), []string{"list", "-p", "project", "--pipeline", "daily", "--status", "failed", "--limit", "3", "--offset", "2", "-o", "json"})
			})
			require.NoError(t, err)
			if response == `[]` {
				require.JSONEq(t, `[]`, output)
			} else {
				var runs []map[string]any
				require.NoError(t, json.Unmarshal([]byte(output), &runs))
				require.Len(t, runs, 1)
				require.Equal(t, "older-failure", runs[0]["run_id"])
				require.Equal(t, "failed", runs[0]["status"])
			}
		})
	}
}

func TestPrintFormattedLogsChronological(t *testing.T) { //nolint:paralleltest // Captures process stdout.
	output, err := captureStdout(t, func() error {
		printFormattedLogs(json.RawMessage(`{"logs":{"sections":[{"rows":[{"level":"info","message":"Task finished with status: Failed"},{"level":"info","message":"FROM source"},{"level":"info","message":"SELECT *"},{"level":"info","message":"Running Bruin"}]}]}}`), nil)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "[info] Running Bruin\n  [info] SELECT *\n  [info] FROM source\n  [info] Task finished with status: Failed", strings.TrimSpace(output))
}
