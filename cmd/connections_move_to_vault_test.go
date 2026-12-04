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
func TestMoveToVaultAsksBeforeMovingWithoutATerminal(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls.log")
	fakeOnePasswordCLI(t, "echo called >> '"+calls+"'; exit 1")
	path := writeMoveConfig(t)

	for _, output := range []string{"plain", "json"} {
		out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://lessmore_dev", "-o", output)
		assert.Equal(t, 1, code, output)
		assert.Contains(t, out, "it needs a confirmation", output)
	}

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, moveCommandConfig, string(saved))
	assert.NoFileExists(t, calls)
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultCreatesTheItemOverStdinAndLinksTheConnection(t *testing.T) {
	dir := t.TempDir()
	calls, created := filepath.Join(dir, "calls.log"), filepath.Join(dir, "created.json")
	fakeOnePasswordCLI(t, `echo "$@" >> '`+calls+`'
case "$1 $2" in
  "item list") echo '[]' ;;
  "item create") cat > '`+created+`'; echo '{"id":"new"}' ;;
  "item get") cat '`+created+`' ;;
  *) exit 1 ;;
esac`)
	path := writeMoveConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://lessmore_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)
	assert.JSONEq(t, `{"status":"success","bruin_external_vault":"op://lessmore_dev/dev_analytics_pg","attached":[],"warnings":[]}`, out)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, `default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          max_concurrent_assets: 4
          bruin_external_vault: op://lessmore_dev/dev_analytics_pg
`, string(saved))

	item, err := os.ReadFile(created)
	require.NoError(t, err)
	assert.Contains(t, string(item), `"type":"CONCEALED","label":"password","value":"sup3r-s3cret"`)
	assert.Contains(t, string(item), `"tags":["bruin"]`)

	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Equal(t, `item list --vault lessmore_dev --format json
item create --vault lessmore_dev --format json -
item get dev_analytics_pg --vault lessmore_dev --format json --reveal
`, string(logged))
	assert.NotContains(t, string(logged), "sup3r-s3cret")
	assert.NotContains(t, out, "sup3r-s3cret")
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultAttachesAKeyFile(t *testing.T) {
	project := t.TempDir()
	key := filepath.Join(project, "keys", "bq.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o755))
	require.NoError(t, os.WriteFile(key, []byte(`{"type":"service_account","private_key":"k3y"}`), 0o600))
	path := filepath.Join(project, ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte(`default_environment: dev
environments:
  dev:
    connections:
      google_cloud_platform:
        - name: bq
          project_id: analytics
          service_account_file: keys/bq.json
`), 0o600))

	logs := t.TempDir()
	calls, created := filepath.Join(logs, "calls.log"), filepath.Join(logs, "created.json")
	fakeOnePasswordCLI(t, `printf '%s\n' "$*" >> '`+calls+`'
case "$1 $2" in
  "item list") echo '[]' ;;
  "item create") cat > '`+created+`'; echo '{"id":"item1"}' ;;
  "item get") sed 's/}$/,"id":"item1","vault":{"id":"vault1"},"files":[{"name":"bq.json","size":48}]}/' '`+created+`' ;;
  "read --no-newline") cat '`+key+`' ;;
  *) exit 1 ;;
esac`)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "bq", "--vault", "op://lessmore_dev", "--dry-run")
	require.Equal(t, 0, code, out)
	assert.Contains(t, out, "  service_account_file (attaches keys/bq.json)\n")

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "bq", "--vault", "op://lessmore_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)
	assert.JSONEq(t, `{"status":"success","bruin_external_vault":"op://lessmore_dev/dev_bq","attached":["keys/bq.json"],"warnings":[]}`, out)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.NotContains(t, string(saved), "service_account_file")
	assert.Contains(t, string(saved), "bruin_external_vault: op://lessmore_dev/dev_bq")
	assert.FileExists(t, key, "the local key file is never deleted")

	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Contains(t, string(logged), `item create --vault lessmore_dev --format json - bq\.json[file]=`+key+"\n")
	assert.Contains(t, string(logged), "read --no-newline op://vault1/item1/bq.json\n")
	assert.NotContains(t, string(logged), "k3y", "the key never reaches op's arguments")
}
