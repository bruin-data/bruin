package cmd

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
	const sql = "SELECT * FROM orders\nWHERE status = 'paid' AND total > 5, region IN ('a','b')"
	for _, tt := range []struct {
		name               string
		args               []string
		method, path, body string
	}{
		{"first page", []string{"list"}, "GET", "/tasks", ""},
		{"list", []string{"list", "--page", "2"}, "GET", "/tasks?page=2", ""},
		{"get", []string{"get", "--task-id", "42"}, "GET", "/tasks/42", ""},
		{
			"create recurring",
			[]string{"create", "--title", "Daily", "--instructions", "Report", "--timezone", "UTC", "--schedule", "2027-01-01T09:00 FREQ=WEEKLY;INTERVAL=2;BYDAY=mo,fr;BYHOUR=9,17;UNTIL=20271231T000000Z"},
			"POST", "/tasks",
			`{"title":"Daily","instructions":"Report","timezone":"UTC","rules":[{"dtstart":"2027-01-01T09:00","rule":{"freq":"WEEKLY","interval":2,"by_day":["MO","FR"],"by_hour":[9,17],"until":"2027-12-31T00:00:00Z"}}]}`,
		},
		{
			"create one-time with SQL",
			[]string{"create", "--title", "Once", "--instructions", "Report", "--timezone", "Europe/Istanbul", "--schedule", "2027-01-01T09:00", "--sql", sql, "--sql-description", "Paid orders", "--sql", "SELECT 1", "--sql-description", "", "--max-runs", "3"},
			"POST", "/tasks",
			`{"title":"Once","instructions":"Report","timezone":"Europe/Istanbul","rules":[{"dtstart":"2027-01-01T09:00","rule":{}}],"verified_sqls":[{"sql":` + strconv.Quote(sql) + `,"description":"Paid orders"},{"sql":"SELECT 1","description":""}],"max_runs":3}`,
		},
		{
			"create replying to the conversation",
			[]string{"create", "--title", "T", "--instructions", "I", "--timezone", "UTC", "--schedule", "2027-01-01T09:00"},
			"POST", "/tasks",
			`{"title":"T","instructions":"I","timezone":"UTC","rules":[{"dtstart":"2027-01-01T09:00","rule":{}}]}`,
		},
		{
			"create Slack channel post by bare name",
			[]string{"create", "--title", "T", "--instructions", "I", "--timezone", "UTC", "--channel", "sales-team", "--schedule", "2027-01-01T09:00"},
			"POST", "/tasks",
			`{"title":"T","instructions":"I","timezone":"UTC","mode":"new_thread","platform":"slack","channel_name":"sales-team","rules":[{"dtstart":"2027-01-01T09:00","rule":{}}]}`,
		},
		{"update title", []string{"update", "--task-id", "42", "--title", "New"}, "PATCH", "/tasks/42", `{"title":"New"}`},
		{
			"create Slack channel post with several rules",
			[]string{"create", "--title", "Check-in", "--instructions", "Check in", "--timezone", "Etc/UTC", "--channel", "C0123ABCD", "--max-runs", "4", "--schedule", "2027-01-01T12:46 FREQ=MINUTELY;INTERVAL=5;UNTIL=20270101T125600Z", "--schedule", "2027-01-01T13:06"},
			"POST", "/tasks",
			`{"title":"Check-in","instructions":"Check in","timezone":"Etc/UTC","mode":"new_thread","platform":"slack","channel_id":"C0123ABCD","max_runs":4,"rules":[{"dtstart":"2027-01-01T12:46","rule":{"freq":"MINUTELY","interval":5,"until":"2027-01-01T12:56:00Z"}},{"dtstart":"2027-01-01T13:06","rule":{}}]}`,
		},
		{
			"create Slack channel post by name",
			[]string{"create", "--title", "T", "--instructions", "I", "--timezone", "UTC", "--channel", "#sales", "--schedule", "2027-01-01T09:00"},
			"POST", "/tasks",
			`{"title":"T","instructions":"I","timezone":"UTC","mode":"new_thread","platform":"slack","channel_name":"#sales","rules":[{"dtstart":"2027-01-01T09:00","rule":{}}]}`,
		},
		{"update schedule", []string{"update", "--task-id", "42", "--schedule", "2027-02-01T08:30 RRULE:FREQ=DAILY"}, "PATCH", "/tasks/42", `{"rules":[{"dtstart":"2027-02-01T08:30","rule":{"freq":"DAILY"}}]}`},
		{"restart ended task", []string{"update", "--task-id", "42", "--schedule", "2027-02-01T08:30", "--status", "active"}, "PATCH", "/tasks/42", `{"status":"active","rules":[{"dtstart":"2027-02-01T08:30","rule":{}}]}`},
		{"update SQL queries", []string{"update", "--task-id", "42", "--sql", sql}, "PATCH", "/tasks/42", `{"verified_sqls":[{"sql":` + strconv.Quote(sql) + `}]}`},
		{"clear SQL queries", []string{"update", "--task-id", "42", "--clear-sql"}, "PATCH", "/tasks/42", `{"verified_sqls":[]}`},
		{"end time", []string{"update", "--task-id", "42", "--ends-at", "2027-06-01T03:00:00+03:00"}, "PATCH", "/tasks/42", `{"ends_at":"2027-06-01T00:00:00Z"}`},
		{"no end", []string{"update", "--task-id", "42", "--no-end"}, "PATCH", "/tasks/42", `{"max_runs":null,"ends_at":null}`},
		{"pause", []string{"update", "--task-id", "42", "--status", "paused"}, "PATCH", "/tasks/42", `{"status":"paused"}`},
		{"resume", []string{"update", "--task-id", "42", "--status", "active"}, "PATCH", "/tasks/42", `{"status":"active"}`},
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
}

//nolint:paralleltest // Sets env vars and swaps os.Stdout, so neither it nor its subtests can run in parallel.
func TestCloudTaskFieldErrors(t *testing.T) {
	t.Setenv("BRUIN_SCHEDULED_TASKS_ENABLED", "true")
	t.Setenv("BRUIN_CLOUD_BASE_URL", "http://127.0.0.1:1")
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	create := []string{"create", "--title", "T", "--instructions", "I", "--timezone", "UTC"}
	for _, tt := range []struct {
		args []string
		err  string
	}{
		{[]string{"create", "--title", "T"}, "Required flag"},
		{[]string{"update", "--task-id", "42"}, "at least one field"},
		{[]string{"update", "--task-id", "42", "--schedule", "FREQ=DAILY"}, "must start with the first run"},
		{append(create, "--schedule", "tomorrow 9am"), "must start with the first run"},
		{[]string{"update", "--task-id", "42", "--status", "ended"}, "active or paused"},
		{[]string{"update", "--task-id", "42", "--channel", "C1"}, "flag provided but not defined"},
		{append(create, "--schedule", "2027-01-01T09:00", "--channel", "Sales Team"), "must be a Slack channel name"},
		{append(create, "--schedule", "2027-01-01T09:00", "--channel", "#Sales"), "must be a Slack channel name"},
		{append(create, "--schedule", "2027-01-01T09:00 BYDAY=MO"), "needs FREQ"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=FORTNIGHTLY"), "FREQ"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;COUNT=3"), "does not support COUNT"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;FREQ=WEEKLY"), "twice"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;INTERVAL=0"), "INTERVAL"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;BYHOUR=nine"), "integers"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;UNTIL=2027"), "UNTIL"},
		{append(create, "--schedule", "2027-01-01T09:00", "--sql", "SELECT 1", "--sql-description", "a", "--sql-description", "b"), "one --sql-description per --sql"},
		{append(create, "--schedule", "2027-01-01T09:00", "--sql", " "), "cannot be empty"},
		{append(create, "--schedule", "2027-01-01T09:00", "--ends-at", "2027-06-01"), "RFC 3339"},
		{append(create, "--schedule", "2027-01-01T09:00", "--ends-at", "2027-06-01T00:00:00.900Z"), "whole seconds"},
		{append(create, "--schedule", "2027-01-01T09:00 FREQ=DAILY;UNTIL=2027-06-01T00:00:00.5Z"), "whole seconds"},
		{append(create, "--schedule", "2027-01-01T09:00", "--max-runs", "0"), "positive integer"},
		{[]string{"update", "--task-id", "42", "--sql", "SELECT 1", "--clear-sql"}, "either --sql or --clear-sql"},
		{[]string{"update", "--task-id", "42", "--max-runs", "2", "--no-end"}, "either --max-runs or --no-end"},
		{[]string{"update", "--task-id", "42", "--data", `{"title":"x"}`}, "flag provided but not defined"},
	} {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			var output strings.Builder
			command := Cloud(nil)
			command.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			command.Writer, command.ErrWriter = &output, &output
			stdout, err := captureStdout(t, func() error {
				return runCLI(t.Context(), command, append(append([]string{"cloud", "tasks"}, tt.args...), "--output", "json"))
			})
			require.Error(t, err)
			assert.Contains(t, output.String()+stdout+err.Error(), tt.err)
		})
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
			err := runCLI(t.Context(), command, []string{"cloud", "tasks", "create", "--title", "Daily", "--instructions", "Report", "--timezone", "UTC", "--schedule", "2027-01-01T09:00", "--api-key", "test-key", "--output", "json"})
			require.Error(t, err)
			assert.Equal(t, 1, calls, "a denied task must not fall back to a legacy schedule")
		})
	}
}
