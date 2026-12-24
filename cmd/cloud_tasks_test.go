package cmd

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func TestCloudTaskRollout(t *testing.T) {
	for _, flag := range []string{"", "false", "1"} {
		t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", flag)
		cloud := Cloud(nil)
		legacy := cloud.Command("scheduled-agents")
		require.NotNil(t, legacy)
		assert.NotNil(t, legacy.Command("run-states"))
		assert.Contains(t, cloud.VisibleCommands(), legacy)
		assert.Nil(t, cloud.Command("tasks"))
	}

	t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", "true")
	cloud := Cloud(nil)
	legacy := cloud.Command("scheduled-agents")
	require.NotNil(t, legacy)
	assert.NotNil(t, legacy.Command("run-states"))
	assert.NotContains(t, cloud.VisibleCommands(), legacy)
	assert.Contains(t, cloud.VisibleCommands(), cloud.Command("tasks"))
}

func TestCloudTasks(t *testing.T) {
	t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", "true")
	const create = `{"title":"Daily","instructions":"Report","timezone":"UTC","rules":[{"dtstart":"2027-01-01T09:00","rule":{"freq":"DAILY"}}]}`
	const patch = `{"status":"paused","max_runs":null}`
	const queries = `{"verified_sqls":[{"sql":"SELECT * FROM orders\nWHERE status = 'paid' AND total > 5","description":"Paid orders"}]}`
	for _, tt := range []struct {
		name               string
		args               []string
		method, path, body string
	}{
		{"first page", []string{"list"}, "GET", "/tasks", ""},
		{"list", []string{"list", "--page", "2"}, "GET", "/tasks?page=2", ""},
		{"get", []string{"get", "--task-id", "42"}, "GET", "/tasks/42", ""},
		{"create", []string{"create", "--data", create}, "POST", "/tasks", create},
		{"update", []string{"update", "--task-id", "42", "--data", patch}, "PATCH", "/tasks/42", patch},
		{"update SQL queries", []string{"update", "--task-id", "42", "--data", queries}, "PATCH", "/tasks/42", queries},
		{"trigger", []string{"trigger", "--task-id", "42"}, "POST", "/tasks/42/trigger", ""},
		{"delete", []string{"delete", "--task-id", "42", "--yes"}, "DELETE", "/tasks/42", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				assert.Equal(t, tt.method, r.Method)
				assert.Equal(t, tt.path, r.URL.RequestURI())
				assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
				assert.Equal(t, "analytics", r.Header.Get("X-Bruin-Team"))
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				if tt.body != "" {
					assert.JSONEq(t, tt.body, string(body))
				} else {
					assert.Empty(t, body)
				}
				if tt.method == http.MethodDelete {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				_, _ = io.WriteString(w, `{"id":42}`)
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			args := append([]string{"cloud", "tasks"}, tt.args...)
			args = append(args, "--api-key", "test-key", "--team", "analytics", "--output", "json")
			require.NoError(t, runCLI(t.Context(), Cloud(nil), args))
			assert.Equal(t, 1, calls)
		})
	}
}

func TestCloudTaskInput(t *testing.T) {
	t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", "true")
	t.Setenv("BRUIN_CLOUD_BASE_URL", "http://127.0.0.1:1")
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	require.ErrorContains(t, runCLI(t.Context(), Cloud(nil), []string{"cloud", "tasks", "delete", "--task-id", "42"}), "--yes")
	for _, args := range [][]string{{"list", "--page", "0"}, {"get", "--task-id", "-1"}, {"trigger", "--task-id", "0"}, {"delete", "--task-id", "0", "--yes"}} {
		require.ErrorContains(t, runCLI(t.Context(), Cloud(nil), append([]string{"cloud", "tasks"}, args...)), "positive integer")
	}
	for _, data := range []string{"[]", "null", "{}", "bad"} {
		_, err := taskFields(map[string]any{"data": data})
		require.ErrorContains(t, err, "JSON object")
	}
}

func TestCloudTasksAccessDenied(t *testing.T) {
	t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", "true")
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				assert.Equal(t, "/tasks", r.URL.Path)
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"message":"Task unavailable"}`)
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			command := Cloud(nil)
			command.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			err := runCLI(t.Context(), command, []string{"cloud", "tasks", "create", "--data", `{"title":"Daily"}`, "--api-key", "test-key", "--output", "json"})
			require.Error(t, err)
			assert.Equal(t, 1, calls, "a denied task must not fall back to a legacy schedule")
		})
	}
}
