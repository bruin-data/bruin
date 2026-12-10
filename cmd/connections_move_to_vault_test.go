package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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
          host: dev-db.acme.io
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

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://acme_dev", "--dry-run")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, `Moving 'analytics_pg' (postgres) in environment 'dev' would link it to op://acme_dev/dev_analytics_pg

Moves to the item:
  host
  password (secret)

Stays in the config file:
  max_concurrent_assets   Bruin reads it before opening any connection
`, out)
	assert.NotContains(t, out, "sup3r-s3cret")

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://acme_dev", "--dry-run", "-o", "json")
	assert.Equal(t, 0, code, out)
	var plan config.VaultMovePlan
	require.NoError(t, json.Unmarshal([]byte(out), &plan))
	assert.Equal(t, "op://acme_dev/dev_analytics_pg", plan.Link)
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
		out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://acme_dev", "-o", output)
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

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "--vault", "op://acme_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)
	assert.JSONEq(t, `{"status":"success","bruin_external_vault":"op://acme_dev/dev_analytics_pg","attached":[],"warnings":[]}`, out)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, `default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          max_concurrent_assets: 4
          bruin_external_vault: op://acme_dev/dev_analytics_pg
`, string(saved))

	item, err := os.ReadFile(created)
	require.NoError(t, err)
	assert.Contains(t, string(item), `"type":"CONCEALED","label":"password","value":"sup3r-s3cret"`)
	assert.Contains(t, string(item), `"tags":["bruin"]`)

	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Equal(t, `item list --vault acme_dev --format json
item create --vault acme_dev --format json -
item get dev_analytics_pg --vault acme_dev --format json --reveal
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

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "bq", "--vault", "op://acme_dev", "--dry-run")
	require.Equal(t, 0, code, out)
	assert.Contains(t, out, "  service_account_file (attaches keys/bq.json)\n")

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "bq", "--vault", "op://acme_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)
	assert.JSONEq(t, `{"status":"success","bruin_external_vault":"op://acme_dev/dev_bq","attached":["keys/bq.json"],"warnings":[]}`, out)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.NotContains(t, string(saved), "service_account_file")
	assert.Contains(t, string(saved), "bruin_external_vault: op://acme_dev/dev_bq")
	assert.FileExists(t, key, "the local key file is never deleted")

	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Contains(t, string(logged), `item create --vault acme_dev --format json - bq\.json[file]=`+key+"\n")
	assert.Contains(t, string(logged), "read --no-newline op://vault1/item1/bq.json\n")
	assert.NotContains(t, string(logged), "k3y", "the key never reaches op's arguments")
}

const severalConnectionsConfig = `default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          host: dev-db.acme.io
          password: sup3r-s3cret
        - name: events_pg
          host: events.acme.io
          password: an0ther-s3cret
        - name: linked_pg
          bruin_external_vault: op://acme_dev/dev_linked_pg
      bruin:
        - name: cloud
          api_token: cloud-t0ken
`

// fakeItemStore is a stand-in op that keeps each created item by title, fails to create the titles in failing, and
// logs each call with the ID of the process that ran it.
func fakeItemStore(t *testing.T, failing string) (calls, parents string) {
	t.Helper()
	dir := t.TempDir()
	calls, parents = filepath.Join(dir, "calls.log"), filepath.Join(dir, "parents.log")
	require.NoError(t, os.Mkdir(filepath.Join(dir, "items"), 0o755))
	fakeOnePasswordCLI(t, `echo "$@" >> '`+calls+`'; echo "$PPID" >> '`+parents+`'
case "$1 $2" in
  "item list") echo '[]' ;;
  "item create") body=$(cat); title=$(printf '%s' "$body" | sed -n 's/.*"title":"\([^"]*\)".*/\1/p')
    case " `+failing+` " in *" $title "*) echo "creating $title failed" >&2; exit 1 ;; esac
    printf '%s' "$body" > '`+dir+`/items/'"$title"; echo '{"id":"new"}' ;;
  "item get") cat '`+dir+`/items/'"$3" ;;
  *) exit 1 ;;
esac`)
	return calls, parents
}

func writeSeveralConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte(severalConnectionsConfig), 0o600))
	return path
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultMovesAllUnlinkedConnectionsInOneProcess(t *testing.T) {
	calls, parents := fakeItemStore(t, "")
	path := writeSeveralConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "--all", "--vault", "op://acme_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)

	var result struct {
		Moved   []map[string]any `json:"moved"`
		Failed  []map[string]any `json:"failed"`
		Skipped []map[string]any `json:"skipped"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &result))
	require.Len(t, result.Moved, 2)
	assert.Equal(t, "analytics_pg", result.Moved[0]["name"])
	assert.Equal(t, "op://acme_dev/dev_events_pg", result.Moved[1]["bruin_external_vault"])
	assert.Empty(t, result.Failed)
	require.Len(t, result.Skipped, 1, "the Bruin Cloud connection can't be linked")
	assert.Equal(t, "cloud", result.Skipped[0]["name"])
	assert.Contains(t, result.Skipped[0]["error"], "Bruin Cloud")

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(saved), "bruin_external_vault: op://acme_dev/dev_analytics_pg")
	assert.Contains(t, string(saved), "bruin_external_vault: op://acme_dev/dev_events_pg")
	assert.Contains(t, string(saved), "api_token: cloud-t0ken")
	assert.NotContains(t, string(saved), "s3cret")

	ids, err := os.ReadFile(parents)
	require.NoError(t, err)
	lines := strings.Fields(string(ids))
	require.Len(t, lines, 6, "item list, create and get for each connection")
	for _, id := range lines {
		assert.Equal(t, lines[0], id, "every op call comes from the same Bruin process, so 1Password approves it once")
	}
	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.NotContains(t, string(logged), "s3cret")
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultKeepsGoingWhenOneConnectionFails(t *testing.T) {
	fakeItemStore(t, "dev_analytics_pg")
	path := writeSeveralConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "-n", "events_pg", "--vault", "op://acme_dev", "--yes", "-o", "json")
	assert.Equal(t, 1, code)
	assert.Contains(t, out, `"moved":[{"name":"events_pg","status":"success","bruin_external_vault":"op://acme_dev/dev_events_pg"}]`)
	assert.Contains(t, out, `"failed":[{"name":"analytics_pg","status":"error","error":"could not create op://acme_dev/dev_analytics_pg`)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(saved), "password: sup3r-s3cret", "the failed connection keeps its settings")
	assert.Contains(t, string(saved), "bruin_external_vault: op://acme_dev/dev_events_pg")
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultDryRunPlansSeveralWithoutContactingTheVault(t *testing.T) {
	calls, _ := fakeItemStore(t, "")
	path := writeSeveralConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "analytics_pg", "-n", "missing_pg", "--vault", "op://acme_dev", "--dry-run", "-o", "json")
	assert.Equal(t, 1, code, "a named connection that can't move is a failure")
	var result struct {
		Plans   []config.VaultMovePlan `json:"plans"`
		Skipped []map[string]any       `json:"skipped"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &result))
	require.Len(t, result.Plans, 1)
	assert.Equal(t, "op://acme_dev/dev_analytics_pg", result.Plans[0].Link)
	assert.Equal(t, "missing_pg", result.Skipped[0]["name"])
	assert.NoFileExists(t, calls)

	saved, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, severalConnectionsConfig, string(saved))
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultNeedsNamesOrAll(t *testing.T) {
	fakeItemStore(t, "")
	path := writeSeveralConfig(t)

	for _, args := range [][]string{{}, {"--all", "-n", "analytics_pg"}} {
		out, code := runConnectionsCommand(t, append([]string{"move-to-vault", "--config-file", path, "-e", "dev", "--vault", "op://acme_dev", "--dry-run", "-o", "json"}, args...)...)
		assert.Equal(t, 1, code)
		assert.Contains(t, out, "name the connections to move with --name, or move all of the environment's unlinked connections with --all")
	}
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultMovesARepeatedNameOnce(t *testing.T) {
	calls, _ := fakeItemStore(t, "")
	path := writeSeveralConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "-n", "events_pg", "-n", "events_pg", "--vault", "op://acme_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)
	assert.JSONEq(t, `{"moved":[{"name":"events_pg","status":"success","bruin_external_vault":"op://acme_dev/dev_events_pg"}],"failed":[],"skipped":[]}`, out)

	logged, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(logged), "item create"))
}

//nolint:paralleltest // it replaces PATH.
func TestMoveToVaultAllSucceedsWhenNothingIsLeftToMove(t *testing.T) {
	fakeItemStore(t, "")
	path := writeSeveralConfig(t)

	out, code := runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "--all", "--vault", "op://acme_dev", "--yes", "-o", "json")
	require.Equal(t, 0, code, out)

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "--all", "--vault", "op://acme_dev", "--yes", "-o", "json")
	assert.Equal(t, 0, code, "running --all again only reports the Bruin Cloud connection")
	assert.Contains(t, out, `"moved":[]`)
	assert.Contains(t, out, `"name":"cloud"`)

	out, code = runConnectionsCommand(t, "move-to-vault", "--config-file", path, "-e", "dev", "--all", "--vault", "op://acme_dev", "--yes")
	assert.Equal(t, 0, code)
	assert.Contains(t, out, "Nothing to move.")
}
