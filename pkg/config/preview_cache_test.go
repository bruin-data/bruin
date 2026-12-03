package config

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const memoryPreviewCachePath = "/bruin-home/" + previewCacheFile

func preview(cfg *Config, name string) any {
	return cfg.PreviewOf(cfg.SelectedEnvironment.Connections.GetConnection(name))
}

func keyFor(t *testing.T, uri string, conn any) string {
	t.Helper()
	ref, err := parseExternalVaultRef(uri)
	require.NoError(t, err)
	return previewKey(ref, reflect.TypeOf(conn))
}

func memoryPreviewCache() *previewCache {
	return &previewCache{fs: afero.NewMemMapFs(), path: func() (string, error) { return memoryPreviewCachePath, nil }}
}

const previewConfig = `
environments:
  default:
    connections:
      postgres:
        - name: linked_pg
          bruin_external_vault: op://Private/analytics
        - name: linked_with_database_pg
          database: from_file
          bruin_external_vault: op://Private/other
        - name: plain_pg
          password: plain
`

func TestReadingALinkedItemRemembersOnlyItsPreviewSettings(t *testing.T) {
	t.Parallel()

	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/analytics": {"host": "db.internal", "username": "bruin", "password": "s3cret", "database": "analytics"},
	})
	cfg := loadWithVault(t, previewConfig, vault)

	assert.Equal(t, "s3cret", vaultPostgres(t, cfg, "linked_pg").Password)
	assert.Equal(t, map[string]string{"database": "analytics"}, cfg.previews().recall(keyFor(t, "op://Private/analytics", PostgresConnection{})))

	saved, err := afero.ReadFile(cfg.previewCache.fs, memoryPreviewCachePath)
	require.NoError(t, err)
	for _, value := range []string{"s3cret", "db.internal", "bruin"} {
		assert.NotContains(t, string(saved), value)
	}
	info, err := cfg.previewCache.fs.Stat(memoryPreviewCachePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestRememberedPreviewSettingsFollowTheItem(t *testing.T) {
	t.Parallel()

	cache := memoryPreviewCache()
	cache.remember("op://Private/a", map[string]string{"database": "old", "password": "s3cret"})
	cache.remember("op://Private/b", map[string]string{"cluster": "replicas"})
	assert.Equal(t, map[string]string{"database": "old"}, cache.recall("op://Private/a"))

	cache.remember("op://Private/a", map[string]string{"database": "new"})
	assert.Equal(t, map[string]string{"database": "new"}, cache.recall("op://Private/a"))

	cache.remember("op://Private/a", map[string]string{"password": "s3cret"})
	assert.Nil(t, cache.recall("op://Private/a"), "an item without preview settings leaves nothing behind")
	assert.Equal(t, map[string]string{"cluster": "replicas"}, cache.recall("op://Private/b"))

	require.NoError(t, afero.WriteFile(cache.fs, memoryPreviewCachePath, []byte("not json"), 0o600))
	assert.Nil(t, cache.recall("op://Private/b"))
	cache.remember("op://Private/a", map[string]string{"database": "again"})
	assert.Equal(t, map[string]string{"database": "again"}, cache.recall("op://Private/a"), "a damaged file is replaced")

	huge := `{"op://Private/a": {"database": "` + strings.Repeat("x", maxPreviewCacheSize) + `"}}`
	require.NoError(t, afero.WriteFile(cache.fs, memoryPreviewCachePath, []byte(huge), 0o600))
	assert.Nil(t, cache.recall("op://Private/a"), "an oversized file is ignored")
}

func TestPreviewOfFillsEmptySettingsFromWhatWasRemembered(t *testing.T) {
	t.Parallel()

	vault, op := fakeVaults(nil)
	cfg := loadWithVault(t, previewConfig, vault)
	require.NoError(t, cfg.previewCache.write(map[string]map[string]string{
		keyFor(t, "op://Private/analytics", PostgresConnection{}): {"database": "remembered_db", "password": "planted"},
		keyFor(t, "op://Private/other", PostgresConnection{}):     {"database": "from_item"},
	}))

	linked, ok := preview(cfg, "linked_pg").(*PostgresConnection)
	require.True(t, ok)
	assert.Equal(t, "remembered_db", linked.Database)
	assert.Empty(t, linked.Password, "only preview settings are taken from the cache")

	assert.Equal(t, "from_file", preview(cfg, "linked_with_database_pg").(*PostgresConnection).Database)

	plain := cfg.SelectedEnvironment.Connections.GetConnection("plain_pg")
	assert.Same(t, plain, preview(cfg, "plain_pg"))
	assert.Nil(t, preview(cfg, "missing"))
	assert.Nil(t, (*Config)(nil).PreviewOf(nil))

	assert.Empty(t, cfg.SelectedEnvironment.Connections.GetConnection("linked_pg").(*PostgresConnection).Database, "the config itself is not changed")
	saved, err := cfg.ToYAML()
	require.NoError(t, err)
	assert.NotContains(t, string(saved), "remembered_db")
	assert.Empty(t, op.calls, "previews never contact the vault")
}

func TestPreviewSettingsAreNeverSecrets(t *testing.T) {
	t.Parallel()

	found := map[string]bool{}
	connections := reflect.TypeOf(Connections{})
	for i := range connections.NumField() {
		list := connections.Field(i).Type
		if list.Kind() != reflect.Slice {
			continue
		}
		var walk func(reflect.Type)
		walk = func(conn reflect.Type) {
			for j := range conn.NumField() {
				field := conn.Field(j)
				name, inline := yamlTagName(field)
				if inline && field.Type.Kind() == reflect.Struct {
					walk(field.Type)
					continue
				}
				if !previewSettings[name] {
					continue
				}
				found[name] = true
				assert.NotEqual(t, "true", field.Tag.Get("sensitive"), "%s.%s", conn.Name(), field.Name)
			}
		}
		walk(list.Elem())
	}
	for name := range previewSettings {
		assert.True(t, found[name], "%s is not a setting of any connection type", name)
	}
}

func TestEachConnectionTypeRemembersItsOwnSettingsFromASharedItem(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      clickhouse:
        - name: warehouse
          bruin_external_vault: op://Private/shared
      athena:
        - name: lake
          bruin_external_vault: op://Private/shared
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/shared": {"cluster": "replicas", "query_results_path": "s3://results"},
	})
	cfg := loadWithVault(t, config, vault)
	for _, name := range []string{"warehouse", "lake"} {
		_, err := cfg.ExternalVaultConnection(t.Context(), name)
		require.NoError(t, err)
	}

	assert.Equal(t, "replicas", preview(cfg, "warehouse").(*ClickHouseConnection).Cluster)
	assert.Equal(t, "s3://results", preview(cfg, "lake").(*AthenaConnection).QueryResultsPath)
}

//nolint:paralleltest // t.Setenv switches the 1Password account.
func TestPreviewsOfOneAccountAreNotUsedForAnother(t *testing.T) {
	t.Setenv("OP_ACCOUNT", "work")
	vault, _ := fakeVaults(map[string]map[string]string{"op://Private/analytics": {"database": "work_db"}})
	cfg := loadWithVault(t, previewConfig, vault)
	_, err := cfg.ExternalVaultConnection(t.Context(), "linked_pg")
	require.NoError(t, err)
	assert.Equal(t, "work_db", preview(cfg, "linked_pg").(*PostgresConnection).Database)

	t.Setenv("OP_ACCOUNT", "personal")
	assert.Empty(t, preview(cfg, "linked_pg").(*PostgresConnection).Database)
}
