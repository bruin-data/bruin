package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeUpdateProject(t *testing.T) string {
	t.Helper()
	configPath := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(configPath, []byte(`default_environment: default
environments:
  default:
    connections:
      postgres:
        - name: analytics_pg
          host: old-db.internal
          port: 5432
          bruin_external_vault: op://Dev/dev_analytics_pg
        - name: other_pg
          host: other.internal
`), 0o600))
	return configPath
}

//nolint:paralleltest // it captures the process stdout.
func TestConnectionsUpdateReplacesSettingsAndKeepsTheLink(t *testing.T) {
	configPath := writeUpdateProject(t)

	out, code := runConnectionsCommand(t, "update", "--config-file", configPath, "-e", "default", "-n", "analytics_pg",
		"--new-name", "warehouse_pg", "--credentials", `{"host":"db.internal","database":"analytics"}`, "-o", "json")
	assert.Equal(t, 0, code)
	assert.JSONEq(t, `{"status":"success","message":"Successfully updated connection: analytics_pg, now named warehouse_pg, in environment: default"}`, out)

	saved, err := os.ReadFile(configPath)
	require.NoError(t, err)
	assert.Contains(t, string(saved), "name: warehouse_pg")
	assert.Contains(t, string(saved), "bruin_external_vault: op://Dev/dev_analytics_pg")
	assert.Contains(t, string(saved), "host: db.internal")
	assert.NotContains(t, string(saved), "name: analytics_pg")
	assert.NotContains(t, string(saved), "old-db.internal")
}

//nolint:paralleltest // it captures the process stdout.
func TestConnectionsUpdateReportsErrors(t *testing.T) {
	for name, test := range map[string]struct {
		args []string
		want string
	}{
		"unknown connection": {
			[]string{"-n", "missing", "--credentials", `{}`},
			`{"error":"failed to update connection: connection 'missing' does not exist in environment 'default'"}`,
		},
		"name taken": {
			[]string{"-n", "analytics_pg", "--new-name", "other_pg", "--credentials", `{}`},
			`{"error":"failed to update connection: a connection named 'other_pg' already exists in the 'default' environment"}`,
		},
		"credentials null": {
			[]string{"-n", "analytics_pg", "--credentials", `null`},
			`{"error":"--credentials must be a JSON object"}`,
		},
		"credentials not JSON": {
			[]string{"-n", "analytics_pg", "--credentials", `not json`},
			`{"error":"failed to parse --credentials as a JSON object: invalid character 'o' in literal null (expecting 'u')"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			configPath := writeUpdateProject(t)
			before, err := os.ReadFile(configPath)
			require.NoError(t, err)

			out, code := runConnectionsCommand(t, append([]string{"update", "--config-file", configPath, "-e", "default", "-o", "json"}, test.args...)...)
			assert.Equal(t, 1, code)
			assert.JSONEq(t, test.want, out)

			after, err := os.ReadFile(configPath)
			require.NoError(t, err)
			assert.Equal(t, string(before), string(after), "a failed update must not change the file")
		})
	}
}
