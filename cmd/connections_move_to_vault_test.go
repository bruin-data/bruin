package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const moveCommandConfig = `default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          host: dev-db.lessmore.io
          password: sup3r-s3cret
          max_concurrent_assets: 4
`

func writeMoveConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte(moveCommandConfig), 0o600))
	return path
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultDryRunShowsThePlanWithoutContactingTheVault(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls.log")
	fakeOnePasswordCLI(t, "echo called >> '"+calls+"'; exit 1")
	path := writeMoveConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://lessmore_dev", "--dry-run")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, `Moving 'analytics_pg' (postgres) in environment 'dev' would link it to op://lessmore_dev/dev_analytics_pg

Moves to the item:
  host
  password (secret)

Stays in the config file:
  max_concurrent_assets   Bruin reads it before opening any connection
`, out)
	assert.NotContains(t, out, "sup3r-s3cret")

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://lessmore_dev", "--dry-run", "-o", "json")
	assert.Equal(t, 0, code, out)
	var plan config.VaultMovePlan
	require.NoError(t, json.Unmarshal([]byte(out), &plan))
	assert.Equal(t, "op://lessmore_dev/dev_analytics_pg", plan.Link)
	assert.Len(t, plan.Moves, 2)
	assert.NotContains(t, out, "sup3r-s3cret")

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, moveCommandConfig, string(saved))
	assert.NoFileExists(t, calls)
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultNeedsDryRunForNow(t *testing.T) {
	fakeOnePasswordCLI(t, "exit 1")
	path := writeMoveConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://lessmore_dev", "-o", "json")
	assert.Equal(t, 1, code)
	assert.Contains(t, out, "only --dry-run is available for now")

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, moveCommandConfig, string(saved))
}
