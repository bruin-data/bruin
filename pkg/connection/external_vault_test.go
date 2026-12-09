package connection

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeOnePasswordCLI puts a stand-in op on PATH that serves items keyed "<vault>/<item>" and logs each read.
func fakeOnePasswordCLI(t *testing.T, items map[string]string) func() []string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in op CLI is a shell script")
	}

	dir := t.TempDir()
	calls := filepath.Join(dir, "calls.log")
	var script strings.Builder
	script.WriteString("#!/bin/sh\n")
	script.WriteString(`echo "$5/$3" >> '` + calls + "'\n")
	script.WriteString(`case "$5/$3" in` + "\n")
	for key, item := range items {
		script.WriteString("  '" + key + "') echo '" + item + "' ;;\n")
	}
	script.WriteString(`  *) echo "\"$3\" isn't an item in the \"$5\" vault" >&2; exit 1 ;;` + "\n")
	script.WriteString("esac\n")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "op"), []byte(script.String()), 0o755)) //nolint:gosec // the stand-in CLI has to be executable

	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("BRUIN_HOME", t.TempDir())
	return func() []string {
		buf, err := os.ReadFile(calls)
		if os.IsNotExist(err) {
			return nil
		}
		require.NoError(t, err)
		return strings.Fields(string(buf))
	}
}

func loadVaultConfig(t *testing.T, content string) *config.Config {
	t.Helper()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(content), 0o600))
	cm, err := config.LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	return cm
}

// The vault and item names are unique to each test because fetched items are cached for the whole process.
const lazyVaultConfig = `
default_environment: default
environments:
  default:
    connections:
      generic:
        - name: plain
          value: in-file
        - name: from_vault
          bruin_external_vault: op://lazyvault/item-a
        - name: broken
          bruin_external_vault: op://lazyvault/missing
  prod:
    connections:
      generic:
        - name: prod_only
          bruin_external_vault: op://lazyvault/prod-item
`

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerReadsTheVaultOnlyForTheConnectionsAskedFor(t *testing.T) {
	calls := fakeOnePasswordCLI(t, map[string]string{
		"lazyvault/item-a":    `{"fields":[{"label":"value","value":"from-vault"}]}`,
		"lazyvault/prod-item": `{"fields":[{"label":"value","value":"prod-secret"}]}`,
	})
	cm := loadVaultConfig(t, lazyVaultConfig)

	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)
	assert.Empty(t, calls(), "building the manager must not read the vault")

	assert.Equal(t, "generic", manager.GetConnectionType("from_vault"))
	plain, ok := manager.GetConnection("plain").(*config.GenericConnection)
	require.True(t, ok)
	assert.Equal(t, "in-file", plain.Value)
	assert.Empty(t, calls(), "types and plain connections must not read the vault")

	conn, ok := manager.GetConnection("from_vault").(*config.GenericConnection)
	require.True(t, ok)
	assert.Equal(t, "from-vault", conn.Value)
	details, ok := manager.GetConnectionDetails("from_vault").(*config.GenericConnection)
	require.True(t, ok)
	assert.Equal(t, "from-vault", details.Value)
	assert.Equal(t, []string{"lazyvault/item-a"}, calls())

	assert.Nil(t, manager.GetConnection("prod_only"), "another environment's connection is not this manager's")
	assert.Equal(t, []string{"lazyvault/item-a"}, calls())

	inFile := cm.SelectedEnvironment.Connections.Generic[1]
	assert.Equal(t, "from_vault", inFile.Name)
	assert.Empty(t, inFile.Value, "the secret must not be written back into the loaded config")
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerReportsAVaultFailureOnce(t *testing.T) {
	calls := fakeOnePasswordCLI(t, map[string]string{})
	cm := loadVaultConfig(t, lazyVaultConfig)

	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)

	resolver, ok := manager.(config.ConnectionResolver)
	require.True(t, ok)
	conn, err := resolver.ResolveConnection("broken")
	assert.Nil(t, conn)
	require.ErrorContains(t, err, "connection 'broken' (generic) in environment 'default'")
	require.ErrorContains(t, err, "op://lazyvault/missing")

	assert.Nil(t, manager.GetConnection("broken"))
	assert.Nil(t, manager.GetConnectionDetails("broken"))
	assert.Equal(t, []string{"lazyvault/missing"}, calls(), "a failed read is not retried within one command")

	plain, err := resolver.ResolveConnection("plain")
	require.NoError(t, err)
	assert.NotNil(t, plain)
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerReadsTheSelectedEnvironmentOnly(t *testing.T) {
	calls := fakeOnePasswordCLI(t, map[string]string{
		"lazyvault/prod-item": `{"fields":[{"label":"value","value":"prod-secret"}]}`,
	})
	cm := loadVaultConfig(t, lazyVaultConfig)
	require.NoError(t, cm.SelectEnvironment("prod"))

	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)
	conn, ok := manager.GetConnection("prod_only").(*config.GenericConnection)
	require.True(t, ok)
	assert.Equal(t, "prod-secret", conn.Value)
	assert.Equal(t, []string{"lazyvault/prod-item"}, calls())
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerUsesVaultValuesAsStored(t *testing.T) {
	calls := fakeOnePasswordCLI(t, map[string]string{
		"rawvault/item": `{"fields":[{"label":"value","value":"abc${BRUIN_TEST_UNSET_VARIABLE}def"}]}`,
	})
	cm := loadVaultConfig(t, `
environments:
  default:
    connections:
      generic:
        - name: raw
          bruin_external_vault: op://rawvault/item
`)

	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)
	conn, ok := manager.GetConnection("raw").(*config.GenericConnection)
	require.True(t, ok)
	assert.Equal(t, "abc${BRUIN_TEST_UNSET_VARIABLE}def", conn.Value)
	assert.Equal(t, []string{"rawvault/item"}, calls())
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerKeepsTheSnowflakeWarehouseOverride(t *testing.T) {
	fakeOnePasswordCLI(t, map[string]string{})
	cm := loadVaultConfig(t, lazyVaultConfig)

	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)
	getter, ok := manager.(interface {
		GetSfConnectionWithWarehouse(name, warehouse string) (snowflake.SfClient, error)
	})
	require.True(t, ok, "Snowflake assets look for this to run on their own warehouse")

	_, err := getter.GetSfConnectionWithWarehouse("broken", "OTHER_WH")
	require.ErrorContains(t, err, "op://lazyvault/missing")
}

func TestHideSecretsMasksTheConnectionsSecretsInSetupErrors(t *testing.T) {
	t.Parallel()

	connections := &config.Connections{Postgres: []config.PostgresConnection{{ConnectionMetadata: config.ConnectionMetadata{Name: "pg"}, Username: "me", Password: "p@ss word"}}}

	hidden := hideSecrets(errors.New(`cannot parse "postgres://me:p%40ss+word@db/x": bad port`), connections)
	assert.NotContains(t, hidden.Error(), "p%40ss+word")
	assert.Contains(t, hidden.Error(), "bad port")

	unrelated := errors.New("connection refused")
	assert.Same(t, unrelated, hideSecrets(unrelated, connections))
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestManagerAddsSecretsReadFromTheVaultToTheMasker(t *testing.T) {
	fakeOnePasswordCLI(t, map[string]string{
		"maskvault/early": `{"fields":[{"label":"value","value":"read-before-masking"}]}`,
		"maskvault/late":  `{"fields":[{"label":"value","value":"read-during-the-run"}]}`,
	})
	cm := loadVaultConfig(t, `
environments:
  default:
    connections:
      generic:
        - name: early
          bruin_external_vault: op://maskvault/early
        - name: late
          bruin_external_vault: op://maskvault/late
`)
	manager, errs := NewManagerFromConfig(cm)
	require.Empty(t, errs)
	require.NotNil(t, manager.GetConnection("early"))

	masker := mask.New(nil)
	manager.(interface{ MaskSecretsWith(masker *mask.Masker) }).MaskSecretsWith(masker)
	assert.Equal(t, mask.Mask, masker.Mask("read-before-masking"))
	assert.Equal(t, "read-during-the-run", masker.Mask("read-during-the-run"), "not read yet")

	require.NotNil(t, manager.GetConnection("late"))
	assert.Equal(t, mask.Mask, masker.Mask("read-during-the-run"))
}

//nolint:paralleltest // t.Setenv puts the stand-in op on PATH.
func TestPreviewsUseWhatTheLastReadOfTheItemHeld(t *testing.T) {
	calls := fakeOnePasswordCLI(t, map[string]string{
		"previewvault/warehouse": `{"fields":[{"label":"host","value":"ch.internal"},{"label":"password","value":"s3cret"},{"label":"cluster","value":"replicas"}]}`,
	})
	const content = `
default_environment: default
environments:
  default:
    connections:
      clickhouse:
        - name: warehouse
          bruin_external_vault: op://previewvault/warehouse
`
	first := loadVaultConfig(t, content)
	assert.Empty(t, first.PreviewOf(first.SelectedEnvironment.Connections.GetConnection("warehouse")).(*config.ClickHouseConnection).Cluster, "nothing is remembered before the item is read")

	_, err := first.ExternalVaultConnection(t.Context(), "warehouse")
	require.NoError(t, err)

	later := loadVaultConfig(t, content)
	preview, ok := later.PreviewOf(later.SelectedEnvironment.Connections.GetConnection("warehouse")).(*config.ClickHouseConnection)
	require.True(t, ok)
	assert.Equal(t, "replicas", preview.Cluster)
	assert.Empty(t, preview.Host)
	assert.Empty(t, preview.Password)
	assert.Equal(t, []string{"previewvault/warehouse"}, calls(), "previews never read the item")

	remembered, err := os.ReadFile(filepath.Join(os.Getenv("BRUIN_HOME"), "external_vault_previews.json"))
	require.NoError(t, err)
	assert.NotContains(t, string(remembered), "s3cret")
	assert.NotContains(t, string(remembered), "ch.internal")
}
