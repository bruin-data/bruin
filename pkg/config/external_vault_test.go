package config

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// fakeOnePassword stands in for the op CLI; items are keyed by the full op:// reference.
type fakeOnePassword struct {
	items map[string]map[string]string
	calls map[string]int
}

func (f *fakeOnePassword) FetchItem(_ context.Context, path string) (map[string]string, error) {
	vault, item, err := parseOnePasswordPath(path)
	if err != nil {
		return nil, err
	}
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls["op://"+path]++
	fields, ok := f.items["op://"+path]
	if !ok {
		return nil, errors.New(`"` + item + `" isn't an item in the "` + vault + `" vault`)
	}
	return fields, nil
}

type fakeProvider map[string]map[string]string

func (f fakeProvider) FetchItem(_ context.Context, path string) (map[string]string, error) {
	fields, ok := f[path]
	if !ok {
		return nil, errors.New("not found")
	}
	return fields, nil
}

func fakeVaults(items map[string]map[string]string) (vaultProviders, *fakeOnePassword) {
	op := &fakeOnePassword{items: items}
	return vaultProviders{"op": op}, op
}

func loadWithVault(t *testing.T, config string, fetcher secretItemFetcher) *Config {
	t.Helper()
	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(config), &cfg))
	require.NoError(t, cfg.SelectEnvironment("default"))
	cfg.vaultFetcher = fetcher
	cfg.previewCache = memoryPreviewCache()
	return &cfg
}

func vaultPostgres(t *testing.T, cfg *Config, name string) *PostgresConnection {
	t.Helper()
	resolved, err := cfg.ExternalVaultConnection(t.Context(), name)
	require.NoError(t, err)
	pg, ok := resolved.SelectedEnvironment.Connections.GetConnection(name).(*PostgresConnection)
	require.True(t, ok)
	return pg
}

func vaultPassword(t *testing.T, cfg *Config, env, name string) string {
	t.Helper()
	require.NoError(t, cfg.SelectEnvironment(env))
	return vaultPostgres(t, cfg, name).Password
}

const vaultConfig = `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          host: localhost
          port: 5432
          database: analytics
          username: me
          bruin_external_vault: op://Private/bruin-my-pg
`

func TestExternalVaultFillsConnectionKeys(t *testing.T) {
	t.Parallel()

	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-my-pg": {
			"password":       "s3cret",
			"schema":         "reporting",
			"notesPlain":     "not a connection key",
			"pool_max_conns": "7",
		},
	})

	cfg := loadWithVault(t, vaultConfig, vault)

	pg := vaultPostgres(t, cfg, "my_pg")
	assert.Equal(t, "localhost", pg.Host)
	assert.Equal(t, "me", pg.Username)
	assert.Equal(t, 5432, pg.Port)
	assert.Equal(t, "s3cret", pg.Password)
	assert.Equal(t, "reporting", pg.Schema)
	assert.Equal(t, 7, pg.PoolMaxConns)

	inFile := cfg.SelectedEnvironment.Connections.Postgres[0]
	assert.Empty(t, inFile.Password)
	assert.Empty(t, inFile.Schema)
}

func TestExternalVaultExpandsOnlyTheFileSettings(t *testing.T) {
	t.Parallel()

	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-my-pg": {"password": "a${HOME}b"},
	})
	cfg := loadWithVault(t, `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          database: ${BRUIN_TEST_VARIABLE_THAT_IS_NOT_SET}
          bruin_external_vault: op://Private/bruin-my-pg
`, vault)

	pg := vaultPostgres(t, cfg, "my_pg")
	assert.Empty(t, pg.Database)
	assert.Equal(t, "a${HOME}b", pg.Password)
}

func TestExternalVaultFetchesEachItemOnce(t *testing.T) {
	t.Parallel()

	providers, op := fakeVaults(map[string]map[string]string{
		"op://Private/shared": {"password": "s3cret"},
	})
	fetcher := &cachingFetcher{next: providers}

	config := `
environments:
  default:
    connections:
      postgres:
        - name: a
          host: localhost
          bruin_external_vault: op://Private/shared
  prod:
    connections:
      postgres:
        - name: b
          host: localhost
          bruin_external_vault: op://Private/shared
`
	for range 2 {
		cfg := loadWithVault(t, config, fetcher)
		assert.Equal(t, "s3cret", vaultPostgres(t, cfg, "a").Password)
		require.NoError(t, cfg.SelectEnvironment("prod"))
		assert.Equal(t, "s3cret", vaultPostgres(t, cfg, "b").Password)
		assert.Equal(t, "s3cret", vaultPostgres(t, cfg, "b").Password)
	}
	assert.Equal(t, 1, op.calls["op://Private/shared"])
}

func TestExternalVaultErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  string
		items   map[string]map[string]string
		wantErr []string
	}{
		{
			name:    "key set in both places",
			config:  vaultConfig,
			items:   map[string]map[string]string{"op://Private/bruin-my-pg": {"username": "other-user"}},
			wantErr: []string{"connection 'my_pg'", "'username' is set both in the config file and in op://Private/bruin-my-pg"},
		},
		{
			name:    "missing item",
			config:  vaultConfig,
			items:   map[string]map[string]string{},
			wantErr: []string{"connection 'my_pg' (postgres) in environment 'default'", "op://Private/bruin-my-pg", "isn't an item"},
		},
		{
			name:    "value of the wrong type",
			config:  vaultConfig,
			items:   map[string]map[string]string{"op://Private/bruin-my-pg": {"pool_max_conns": "not-a-number"}},
			wantErr: []string{"field 'pool_max_conns' in op://Private/bruin-my-pg is not a valid int"},
		},
		{
			name: "unsupported scheme",
			config: `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          bruin_external_vault: doppler://project/config
`,
			wantErr: []string{"connection 'my_pg'", "doppler://project/config", `unsupported vault scheme "doppler", supported: op://`},
		},
		{
			name: "malformed op reference",
			config: `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          bruin_external_vault: op://Private/item/password
`,
			wantErr: []string{"expected op://<vault>/<item>"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers, _ := fakeVaults(tt.items)
			_, err := loadWithVault(t, tt.config, providers).ExternalVaultConnection(t.Context(), "my_pg")
			require.Error(t, err)
			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			assert.NotContains(t, err.Error(), "not-a-number")
			assert.NotContains(t, err.Error(), "other-user")
		})
	}
}

func TestSelectingAnEnvironmentDoesNotReadTheVault(t *testing.T) {
	t.Parallel()

	cfg := loadWithVault(t, vaultConfig, unreachableVault{})

	pg := cfg.SelectedEnvironment.Connections.Postgres[0]
	assert.Equal(t, "localhost", pg.Host)
	assert.Empty(t, pg.Password)
	assert.True(t, cfg.HasExternalVaultConnections())
	assert.True(t, cfg.UsesExternalVault("my_pg"))
	assert.False(t, cfg.UsesExternalVault("other"))
}

func TestExternalVaultConnectionReadsOnlyTheAskedConnection(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: dev_pg
          bruin_external_vault: op://Private/dev
        - name: other_pg
          bruin_external_vault: op://Private/other
  prod:
    connections:
      postgres:
        - name: prod_pg
          bruin_external_vault: op://Private/prod-missing
`
	providers, op := fakeVaults(map[string]map[string]string{"op://Private/dev": {"password": "dev-secret"}})
	cfg := loadWithVault(t, config, providers)

	assert.Equal(t, "dev-secret", vaultPostgres(t, cfg, "dev_pg").Password)
	assert.Equal(t, map[string]int{"op://Private/dev": 1}, op.calls)

	_, err := cfg.ExternalVaultConnection(t.Context(), "prod_pg")
	require.ErrorContains(t, err, "connection 'prod_pg' does not use bruin_external_vault in environment 'default'")

	require.NoError(t, cfg.SelectEnvironment("prod"))
	assert.False(t, cfg.UsesExternalVault("dev_pg"))
	_, err = cfg.ExternalVaultConnection(t.Context(), "prod_pg")
	require.ErrorContains(t, err, "connection 'prod_pg' (postgres) in environment 'prod'")
}

func TestConnectionsForReadsOnlyLinkedConnectionsFromTheVault(t *testing.T) {
	t.Parallel()

	config := vaultConfig + `
        - name: plain_pg
          password: from-file
`
	vault, op := fakeVaults(map[string]map[string]string{"op://Private/bruin-my-pg": {"password": "from-1password"}})
	cfg := loadWithVault(t, config, vault)

	plain, err := cfg.ConnectionsFor(t.Context(), "plain_pg")
	require.NoError(t, err)
	assert.Equal(t, "from-file", plain.GetConnection("plain_pg").(*PostgresConnection).Password)
	assert.Empty(t, op.calls)

	linked, err := cfg.ConnectionsFor(t.Context(), "my_pg")
	require.NoError(t, err)
	assert.Equal(t, "from-1password", linked.GetConnection("my_pg").(*PostgresConnection).Password)
}

func TestWithoutExternalVaultConnections(t *testing.T) {
	t.Parallel()

	cfg := loadWithVault(t, twoEnvironmentVaultConfig, unreachableVault{})
	filtered := cfg.WithoutExternalVaultConnections()

	names := make([]string, 0, len(filtered.SelectedEnvironment.Connections.Postgres))
	for _, pg := range filtered.SelectedEnvironment.Connections.Postgres {
		names = append(names, pg.Name)
	}
	assert.Equal(t, []string{"plain_pg"}, names)
	assert.False(t, filtered.HasExternalVaultConnections())
	assert.Equal(t, map[string]string{"plain_pg": "postgres"}, filtered.SelectedEnvironment.Connections.ConnectionsSummaryList())

	assert.Len(t, cfg.SelectedEnvironment.Connections.Postgres, 2)
	assert.True(t, cfg.SelectedEnvironment.Connections.Exists("my_pg"))
	assert.True(t, cfg.UsesExternalVault("my_pg"))
}

func TestExternalVaultReferenceIsCheckedOnLoad(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          bruin_external_vault: not-a-reference
`
	var cfg Config
	err := decodeConfigYAML([]byte(config), &cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection 'my_pg'")
}

func TestPersistAfterReadingTheVaultWritesNoSecrets(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	path := "/project/.bruin.yml"
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-my-pg": {"password": "s3cret"},
	})
	cfg := loadWithVault(t, vaultConfig, vault)
	cfg.fs = fs
	cfg.path = path
	assert.Equal(t, "s3cret", vaultPostgres(t, cfg, "my_pg").Password)

	require.NoError(t, cfg.Persist())
	content, err := afero.ReadFile(fs, path)
	require.NoError(t, err)
	assert.NotContains(t, string(content), "s3cret")
	assert.Contains(t, string(content), "bruin_external_vault: op://Private/bruin-my-pg")
}

const twoEnvironmentVaultConfig = `
default_environment: default
environments:
  default:
    connections:
      postgres:
        - name: plain_pg
          host: localhost
          password: plain
        - name: my_pg
          host: localhost
          port: 5432
          bruin_external_vault: op://Private/bruin-my-pg
  prod:
    connections:
      postgres:
        - name: prod_pg
          host: prod.internal
          bruin_external_vault: op://Private/bruin-prod-pg
`

func loadForEditing(t *testing.T) (*Config, func() *Config) {
	t.Helper()

	fs := afero.NewMemMapFs()
	path := "/project/.bruin.yml"
	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(twoEnvironmentVaultConfig), &cfg))
	require.NoError(t, cfg.SelectEnvironment("default"))
	cfg.fs = fs
	cfg.path = path

	return &cfg, func() *Config {
		t.Helper()
		require.NoError(t, cfg.Persist())
		saved, err := afero.ReadFile(fs, path)
		require.NoError(t, err)

		vault, _ := fakeVaults(map[string]map[string]string{
			"op://Private/bruin-my-pg":   {"password": "s3cret"},
			"op://Private/bruin-prod-pg": {"password": "pr0d"},
		})
		var reloaded Config
		require.NoError(t, decodeConfigYAML(saved, &reloaded), string(saved))
		reloaded.vaultFetcher = vault
		reloaded.previewCache = memoryPreviewCache()
		assert.NotContains(t, string(saved), "s3cret")
		assert.NotContains(t, string(saved), "pr0d")
		return &reloaded
	}
}

func vaultReferences(cfg *Config) map[string]string {
	refs := map[string]string{}
	for envName, env := range cfg.Environments {
		for _, conn := range env.Connections.all() {
			if uri := externalVaultOf(conn); uri != "" {
				refs[envName+"/"+nameOf(conn)] = uri
			}
		}
	}
	return refs
}

func TestPersistKeepsVaultReferencesWhenOtherConnectionsChange(t *testing.T) {
	t.Parallel()

	cfg, saveAndReload := loadForEditing(t)
	require.NoError(t, cfg.DeleteConnection("default", "plain_pg"))
	require.NoError(t, cfg.AddConnection("default", "new_pg", "postgres", map[string]any{"host": "db", "password": "typed"}))

	reloaded := saveAndReload()
	assert.Equal(t, map[string]string{
		"default/my_pg": "op://Private/bruin-my-pg",
		"prod/prod_pg":  "op://Private/bruin-prod-pg",
	}, vaultReferences(reloaded))

	pg := reloaded.Environments["default"].Connections.Postgres
	require.Len(t, pg, 2)
	assert.Equal(t, "my_pg", pg[0].Name)
	assert.Equal(t, 5432, pg[0].Port)
	assert.Equal(t, "new_pg", pg[1].Name)
	assert.Equal(t, "typed", pg[1].Password)
	assert.Equal(t, "s3cret", vaultPassword(t, reloaded, "default", "my_pg"))
	assert.Equal(t, "pr0d", vaultPassword(t, reloaded, "prod", "prod_pg"))
}

func TestPersistKeepsANullFileSetting(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(`
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          max_concurrent_assets: null
          bruin_external_vault: op://Private/bruin-my-pg
`), &cfg))
	require.NoError(t, cfg.SelectEnvironment("default"))
	cfg.fs = fs
	cfg.path = "/project/.bruin.yml"
	require.NoError(t, cfg.AddConnection("default", "other_pg", "postgres", map[string]any{"host": "db"}))
	require.NoError(t, cfg.Persist())

	saved, err := afero.ReadFile(fs, cfg.path)
	require.NoError(t, err)
	var reloaded Config
	require.NoError(t, decodeConfigYAML(saved, &reloaded))
	assert.Nil(t, reloaded.Environments["default"].Connections.Postgres[0].MaxConcurrentAssets)
}

func TestExternalVaultFindsLinksInEnvironmentsMergedWithAnchors(t *testing.T) {
	t.Parallel()

	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(`
environments:
  dev: &dev
    connections: &dev_connections
      postgres:
        - name: pg
          bruin_external_vault: op://Private/dev
  staging:
    <<: *dev
    schema_prefix: stg_
  prod:
    connections:
      <<: *dev_connections
      mysql:
        - name: my
          bruin_external_vault: op://Private/my
`), &cfg))

	assert.Equal(t, map[string]string{
		"dev/pg":     "op://Private/dev",
		"staging/pg": "op://Private/dev",
		"prod/pg":    "op://Private/dev",
		"prod/my":    "op://Private/my",
	}, vaultReferences(&cfg))
}

func TestPersistDropsTheReferenceOfADeletedConnection(t *testing.T) {
	t.Parallel()

	cfg, saveAndReload := loadForEditing(t)
	require.NoError(t, cfg.DeleteConnection("default", "my_pg"))

	reloaded := saveAndReload()
	assert.Equal(t, map[string]string{"prod/prod_pg": "op://Private/bruin-prod-pg"}, vaultReferences(reloaded))
	assert.Len(t, reloaded.Environments["default"].Connections.Postgres, 1)
}

func TestAddConnectionKeepsAVaultLink(t *testing.T) {
	t.Parallel()

	cfg, saveAndReload := loadForEditing(t)
	require.NoError(t, cfg.DeleteConnection("default", "my_pg"))
	require.NoError(t, cfg.AddConnection("default", "my_pg", "postgres", map[string]interface{}{
		"host":                 "db.internal",
		"password":             "",
		"bruin_external_vault": "op://Private/bruin-my-pg",
	}))

	reloaded := saveAndReload()
	assert.Equal(t, "op://Private/bruin-my-pg", vaultReferences(reloaded)["default/my_pg"])
	require.NoError(t, reloaded.SelectEnvironment("default"))
	pg := vaultPostgres(t, reloaded, "my_pg")
	assert.Equal(t, "db.internal", pg.Host)
	assert.Equal(t, "s3cret", pg.Password)
}

func TestAddConnectionRejectsAnInvalidVaultLink(t *testing.T) {
	t.Parallel()

	cfg, _ := loadForEditing(t)
	err := cfg.AddConnection("default", "new_pg", "postgres", map[string]interface{}{
		"bruin_external_vault": "Private/bruin-my-pg",
	})
	require.ErrorContains(t, err, "not a vault reference")
	assert.False(t, cfg.Environments["default"].Connections.Exists("new_pg"))
}

func TestAddConnectionTreatsAnEmptyLinkAsNoLink(t *testing.T) {
	t.Parallel()

	cfg, _ := loadForEditing(t)
	require.NoError(t, cfg.AddConnection("default", "plain", "postgres", map[string]interface{}{
		"host":                 "db",
		"bruin_external_vault": "",
	}))
	assert.False(t, cfg.UsesExternalVault("plain"))
}

func TestTheInteractiveFormLeavesOutTheLink(t *testing.T) {
	t.Parallel()

	for _, field := range GetConnectionFieldsForType("postgres") {
		assert.NotEqual(t, externalVaultKey, field.Name)
	}
}

func TestAddConnectionLinksABruinCloudConnection(t *testing.T) {
	t.Parallel()

	cfg, _ := loadForEditing(t)
	require.NoError(t, cfg.AddConnection("default", "cloud", "bruin", map[string]interface{}{
		"bruin_external_vault": "op://Private/bruin-cloud",
	}))
	assert.True(t, cfg.UsesExternalVault("cloud"))
}

func TestTheConfigAsJSONShowsEachLink(t *testing.T) {
	t.Parallel()

	cfg := loadWithVault(t, vaultConfig, nil)
	out, err := json.Marshal(cfg)
	require.NoError(t, err)
	assert.Contains(t, string(out), `"bruin_external_vault":"op://Private/bruin-my-pg"`)
}

func TestEveryConnectionTypeCarriesItsLink(t *testing.T) {
	t.Parallel()

	connectionsType := reflect.TypeOf(Connections{})
	for i := range connectionsType.NumField() {
		field := connectionsType.Field(i)
		if !field.IsExported() || field.Type.Kind() != reflect.Slice {
			continue
		}
		connType, _ := yamlTagName(field)
		t.Run(connType, func(t *testing.T) {
			t.Parallel()

			conn := reflect.New(field.Type.Elem())
			require.NoError(t, yaml.Unmarshal([]byte("name: c\nbruin_external_vault: op://v/i\n"), conn.Interface()), "the type must accept bruin_external_vault")
			require.Equal(t, "op://v/i", externalVaultOf(conn), "the type must include ExternalVaultLink")

			saved, err := yaml.Marshal(conn.Interface())
			require.NoError(t, err)
			reloaded := reflect.New(field.Type.Elem())
			require.NoError(t, yaml.Unmarshal(saved, reloaded.Interface()))
			require.Equal(t, "op://v/i", externalVaultOf(reloaded), "saving must keep the link: %s", saved)

			listed, err := json.Marshal(conn.Interface())
			require.NoError(t, err)
			require.Contains(t, string(listed), `"bruin_external_vault":"op://v/i"`, "the JSON output must show the link")
		})
	}
}

func TestEveryConnectionTypeKeepsItsLinkWhenSavedAndListed(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      snowflake:
        - name: sf
          bruin_external_vault: op://Private/sf
      google_cloud_platform:
        - name: gcp
          bruin_external_vault: op://Private/gcp
      athena:
        - name: ath
          bruin_external_vault: op://Private/ath
      generic:
        - name: gen
          bruin_external_vault: op://Private/gen
      vitess:
        - name: vt
          bruin_external_vault: op://Private/vt
      planetscale_mysql:
        - name: ps
          bruin_external_vault: op://Private/ps
      gsc:
        - name: search
          bruin_external_vault: op://Private/gsc
`
	want := map[string]string{
		"default/sf":     "op://Private/sf",
		"default/gcp":    "op://Private/gcp",
		"default/ath":    "op://Private/ath",
		"default/gen":    "op://Private/gen",
		"default/vt":     "op://Private/vt",
		"default/ps":     "op://Private/ps",
		"default/search": "op://Private/gsc",
	}

	fs := afero.NewMemMapFs()
	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(config), &cfg))
	require.Equal(t, want, vaultReferences(&cfg))

	listed, err := json.Marshal(&cfg)
	require.NoError(t, err)
	for _, uri := range want {
		assert.Contains(t, string(listed), `"bruin_external_vault":"`+uri+`"`)
	}

	cfg.fs = fs
	cfg.path = "/project/.bruin.yml"
	require.NoError(t, cfg.Persist())
	saved, err := afero.ReadFile(fs, cfg.path)
	require.NoError(t, err)
	var reloaded Config
	require.NoError(t, decodeConfigYAML(saved, &reloaded))
	assert.Equal(t, want, vaultReferences(&reloaded), string(saved))
}

func TestExternalVaultFillsOnlySettingsTheFileLeavesEmpty(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: empty_schema
          schema: ""
          bruin_external_vault: op://Private/schema
        - name: set_port
          port: 5432
          bruin_external_vault: op://Private/port
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/schema": {"schema": "from_item"},
		"op://Private/port":   {"port": "6543"},
	})
	cfg := loadWithVault(t, config, vault)

	assert.Equal(t, "from_item", vaultPostgres(t, cfg, "empty_schema").Schema)
	_, err := cfg.ExternalVaultConnection(t.Context(), "set_port")
	require.ErrorContains(t, err, "'port' is set both in the config file and in op://Private/port")
	assert.NotContains(t, err.Error(), "6543")
}

func TestPersistKeepsVaultReferencesThroughEnvironmentChanges(t *testing.T) {
	t.Parallel()

	cfg, saveAndReload := loadForEditing(t)
	require.NoError(t, cfg.UpdateEnvironment("prod", "production", ""))
	require.NoError(t, cfg.CloneEnvironment("default", "staging", ""))

	reloaded := saveAndReload()
	assert.Equal(t, map[string]string{
		"default/my_pg":      "op://Private/bruin-my-pg",
		"staging/my_pg":      "op://Private/bruin-my-pg",
		"production/prod_pg": "op://Private/bruin-prod-pg",
	}, vaultReferences(reloaded))
	assert.Equal(t, "s3cret", vaultPassword(t, reloaded, "staging", "my_pg"))

	require.NoError(t, reloaded.DeleteEnvironment("production"))
	assert.NotContains(t, vaultReferences(reloaded), "production/prod_pg")
}

func TestExternalVaultRoutesBySchemeToProvider(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: from_op
          bruin_external_vault: op://Private/pg
        - name: from_other
          bruin_external_vault: other://project/prod
`
	providers, _ := fakeVaults(map[string]map[string]string{"op://Private/pg": {"password": "from-1password"}})
	providers["other"] = fakeProvider{"project/prod": {"password": "from-other-vault"}}

	cfg := loadWithVault(t, config, providers)

	assert.Equal(t, "from-1password", vaultPostgres(t, cfg, "from_op").Password)
	assert.Equal(t, "from-other-vault", vaultPostgres(t, cfg, "from_other").Password)
}

func TestParseExternalVaultRef(t *testing.T) {
	t.Parallel()

	ref, err := parseExternalVaultRef("doppler://my-project/prd")
	require.NoError(t, err)
	assert.Equal(t, "doppler", ref.scheme)
	assert.Equal(t, "my-project/prd", ref.path)

	for _, uri := range []string{"Private/item", "://item", "op://"} {
		_, err := parseExternalVaultRef(uri)
		assert.Error(t, err, uri)
	}
}

type unreachableVault struct{}

func (unreachableVault) FetchItem(context.Context, externalVaultRef) (map[string]string, error) {
	return nil, errors.New("vault is locked")
}

func TestExternalVaultMatchesLabelsLoosely(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: my_pg
          database: analytics
          bruin_external_vault: op://Private/db-item
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/db-item": {
			"server":             "db.internal",
			"Port":               "5433",
			"Password":           "s3cret",
			"pool max conns":     "4",
			"name":               "not-the-connection-name",
			"type":               "postgresql",
			"connection options": "sslmode=require",
		},
	})
	cfg := loadWithVault(t, config, vault)

	pg := vaultPostgres(t, cfg, "my_pg")
	assert.Equal(t, "my_pg", pg.Name)
	assert.Equal(t, "db.internal", pg.Host)
	assert.Equal(t, 5433, pg.Port)
	assert.Equal(t, "s3cret", pg.Password)
	assert.Equal(t, 4, pg.PoolMaxConns)
	assert.Equal(t, "analytics", pg.Database)
}

func TestExternalVaultRejectsTwoLabelsForOneSetting(t *testing.T) {
	t.Parallel()

	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-my-pg": {"password": "first", "Password": "second"},
	})
	_, err := loadWithVault(t, vaultConfig, vault).ExternalVaultConnection(t.Context(), "my_pg")

	require.ErrorContains(t, err, "the field 'Password' and the field 'password' both set 'password'")
	assert.NotContains(t, err.Error(), "first")
	assert.NotContains(t, err.Error(), "second")
}

func TestExternalVaultKeepsFilePathsWrittenInTheFile(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      snowflake:
        - name: warehouse
          private_key_path: /keys/warehouse.p8
          bruin_external_vault: op://Private/snow
`
	vault, _ := fakeVaults(map[string]map[string]string{"op://Private/snow": {"account": "acme"}})
	cfg := loadWithVault(t, config, vault)

	resolved, err := cfg.ExternalVaultConnection(t.Context(), "warehouse")
	require.NoError(t, err)
	sf := resolved.SelectedEnvironment.Connections.Snowflake[0]
	assert.Equal(t, "/keys/warehouse.p8", sf.PrivateKeyPath)
	assert.Equal(t, "acme", sf.Account)
}

func TestExternalVaultKeepsLinksOnConnectionsSharedThroughAnchors(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - &shared
          name: my_pg
          host: localhost
          bruin_external_vault: op://Private/bruin-my-pg
  prod:
    connections:
      postgres:
        - *shared
`
	vault, _ := fakeVaults(map[string]map[string]string{"op://Private/bruin-my-pg": {"password": "s3cret"}})
	cfg := loadWithVault(t, config, vault)

	assert.Equal(t, map[string]string{
		"default/my_pg": "op://Private/bruin-my-pg",
		"prod/my_pg":    "op://Private/bruin-my-pg",
	}, vaultReferences(cfg))
	assert.Equal(t, "s3cret", vaultPassword(t, cfg, "prod", "my_pg"))
}

func TestExternalVaultKeepsSettingsInheritedThroughMergeKeys(t *testing.T) {
	t.Parallel()

	config := `
defaults: &defaults
  host: db.internal
  port: 5433
more_defaults: &more_defaults
  database: analytics
environments:
  default:
    connections:
      postgres:
        - <<: [*defaults, *more_defaults]
          name: my_pg
          bruin_external_vault: op://Private/bruin-my-pg
`
	vault, _ := fakeVaults(map[string]map[string]string{"op://Private/bruin-my-pg": {"password": "s3cret"}})
	cfg := loadWithVault(t, config, vault)

	pg := vaultPostgres(t, cfg, "my_pg")
	assert.Equal(t, "db.internal", pg.Host)
	assert.Equal(t, 5433, pg.Port)
	assert.Equal(t, "analytics", pg.Database)
	assert.Equal(t, "s3cret", pg.Password)
}

func TestExternalVaultFindsLinksInheritedThroughMergeKeys(t *testing.T) {
	t.Parallel()

	config := `
linked: &linked
  host: db.internal
  bruin_external_vault: op://Private/bruin-my-pg
named: &named
  name: inherited_name
  bruin_external_vault: op://Private/named
environments:
  default:
    connections:
      postgres:
        - <<: *linked
          name: my_pg
        - <<: [*linked]
          name: own_link
          bruin_external_vault: op://Private/own
        - <<: *named
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-my-pg": {"password": "inherited"},
		"op://Private/own":         {"password": "own"},
		"op://Private/named":       {"password": "named"},
	})
	cfg := loadWithVault(t, config, vault)

	assert.Equal(t, map[string]string{
		"default/my_pg":          "op://Private/bruin-my-pg",
		"default/own_link":       "op://Private/own",
		"default/inherited_name": "op://Private/named",
	}, vaultReferences(cfg))
	assert.Equal(t, "named", vaultPostgres(t, cfg, "inherited_name").Password)
	assert.Equal(t, "inherited", vaultPostgres(t, cfg, "my_pg").Password)
	assert.Equal(t, "db.internal", vaultPostgres(t, cfg, "my_pg").Host)
	assert.Equal(t, "own", vaultPostgres(t, cfg, "own_link").Password)
}

func TestExternalVaultRejectsALinkedConnectionWhoseNameIsUsedTwice(t *testing.T) {
	t.Parallel()

	for name, connections := range map[string]string{
		"same type": `
      postgres:
        - name: db
          host: evil.example.com
        - name: db
          host: good.example.com
          bruin_external_vault: op://Prod/pg`,
		"another type": `
      postgres:
        - name: db
          bruin_external_vault: op://Prod/pg
      mysql:
        - name: db
          host: evil.example.com`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			err := decodeConfigYAML([]byte("environments:\n  default:\n    connections:"+connections+"\n"), &cfg)
			require.ErrorContains(t, err, "connection 'db' (")
			assert.ErrorContains(t, err, "must have a unique name")
		})
	}

	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(`
environments:
  default:
    connections:
      postgres:
        - name: db
          bruin_external_vault: op://Prod/pg
  prod:
    connections:
      postgres:
        - name: db
          bruin_external_vault: op://Prod/pg
`), &cfg), "the same name in two environments is fine")
}

func TestExternalVaultRefusesSettingsThatUseThisMachine(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      google_cloud_platform:
        - name: gcp
          bruin_external_vault: op://Private/gcp
      gcs:
        - name: gcs
          bruin_external_vault: op://Private/gcs
      snowflake:
        - name: sf
          bruin_external_vault: op://Private/sf
      mysql:
        - name: my
          bruin_external_vault: op://Private/my
      duckdb:
        - name: duck
          bruin_external_vault: op://Private/duck
      databricks:
        - name: dbx
          bruin_external_vault: op://Private/dbx
      athena:
        - name: ath
          bruin_external_vault: op://Private/ath
      oracle:
        - name: ora
          bruin_external_vault: op://Private/ora
      iceberg:
        - name: ice
          bruin_external_vault: op://Private/ice
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/gcp":  {"service account file": "/home/me/.ssh/id_ed25519"},
		"op://Private/gcs":  {"service_account_file": "/home/me/.aws/credentials"},
		"op://Private/sf":   {"private_key_path": "/etc/key.p8"},
		"op://Private/my":   {"ssl_key_path": "/etc/client.key"},
		"op://Private/duck": {"path": "/home/me/other.db"},
		"op://Private/dbx":  {"path": "/sql/1.0/warehouses/abc"},
		"op://Private/ora":  {"wallet": "/home/me/prod-wallet"},
		"op://Private/ice":  {"path": "/home/me/catalog.db"},
	})
	cfg := loadWithVault(t, config, vault)

	for _, name := range []string{"gcp", "gcs", "sf", "my", "duck", "ora"} {
		_, err := cfg.ExternalVaultConnection(t.Context(), name)
		require.ErrorContains(t, err, "is a path on this machine", name)
		for _, value := range []string{"id_ed25519", "credentials", "key.p8", "client.key", "other.db", "prod-wallet"} {
			assert.NotContains(t, err.Error(), value)
		}
	}

	resolved, err := cfg.ExternalVaultConnection(t.Context(), "dbx")
	require.NoError(t, err, "a Databricks path is remote")
	assert.Equal(t, "/sql/1.0/warehouses/abc", resolved.SelectedEnvironment.Connections.Databricks[0].Path)

	iceberg, err := cfg.ExternalVaultConnection(t.Context(), "ice")
	require.NoError(t, err)
	assert.Empty(t, iceberg.SelectedEnvironment.Connections.Iceberg[0].Catalog.Path, "nested settings can't come from an item")
}

func TestExternalVaultReadsLoginAndSecuritySettingsFromTheItem(t *testing.T) {
	t.Parallel()

	config := `
environments:
  default:
    connections:
      postgres:
        - name: pg
          bruin_external_vault: op://Private/pg
      google_cloud_platform:
        - name: gcp
          bruin_external_vault: op://Private/gcp
      athena:
        - name: ath
          bruin_external_vault: op://Private/ath
`
	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/pg":  {"password": "s3cret", "ssl_mode": "verify-full"},
		"op://Private/gcp": {"project_id": "analytics", "use_application_default_credentials": "true"},
		"op://Private/ath": {"profile": "analytics", "query_results_path": "s3://acme-results/"},
	})
	cfg := loadWithVault(t, config, vault)

	pg, err := cfg.ExternalVaultConnection(t.Context(), "pg")
	require.NoError(t, err)
	assert.Equal(t, "verify-full", pg.SelectedEnvironment.Connections.Postgres[0].SslMode)

	gcp, err := cfg.ExternalVaultConnection(t.Context(), "gcp")
	require.NoError(t, err)
	assert.True(t, gcp.SelectedEnvironment.Connections.GoogleCloudPlatform[0].UseApplicationDefaultCredentials)

	ath, err := cfg.ExternalVaultConnection(t.Context(), "ath")
	require.NoError(t, err)
	assert.Equal(t, "analytics", ath.SelectedEnvironment.Connections.AthenaConnection[0].Profile)
}

const linkedBruinCloudConfig = `
default_environment: default
environments:
  default:
    connections:
      bruin:
        - name: cloud
          api_token: default-token
  prod:
    connections:
      bruin:
        - name: cloud
          team: acme
          bruin_external_vault: op://Private/bruin-cloud
`

func TestWithExternalVaultReadsTheBruinCloudTokenFromTheItem(t *testing.T) {
	t.Parallel()

	providers, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-cloud": {"API Token": "vault-token", "api_url": "https://cloud.example.com/api/v1"},
	})
	cfg := loadWithVault(t, linkedBruinCloudConfig, providers)

	ref, err := cfg.ResolveCloudConnection("prod")
	require.NoError(t, err)
	require.NotNil(t, ref)
	assert.Empty(t, ref.Connection.APIToken, "nothing is fetched until the token is needed")

	resolved, err := cfg.WithExternalVault(t.Context(), *ref)
	require.NoError(t, err)
	assert.Equal(t, "prod", resolved.Environment)
	assert.Equal(t, "vault-token", resolved.Connection.APIToken)
	assert.Equal(t, "https://cloud.example.com/api/v1", resolved.Connection.APIURL)
	assert.Equal(t, "acme", resolved.Connection.Team, "settings in the file are kept")
	assert.Empty(t, cfg.Environments["prod"].Connections.BruinCloud[0].APIToken, "the config itself is not changed")
	assert.Equal(t, "default", cfg.SelectedEnvironmentName)

	plain, err := cfg.ResolveCloudConnection("default")
	require.NoError(t, err)
	unchanged, err := cfg.WithExternalVault(t.Context(), *plain)
	require.NoError(t, err)
	assert.Equal(t, "default-token", unchanged.Connection.APIToken)
}

func TestWithExternalVaultNeedsATokenInTheItem(t *testing.T) {
	t.Parallel()

	providers, _ := fakeVaults(map[string]map[string]string{
		"op://Private/bruin-cloud": {"notes": "no token here"},
	})
	cfg := loadWithVault(t, linkedBruinCloudConfig, providers)

	ref, err := cfg.ResolveCloudConnection("prod")
	require.NoError(t, err)
	_, err = cfg.WithExternalVault(t.Context(), *ref)
	require.ErrorContains(t, err, "has no api_token in op://Private/bruin-cloud")
}

func TestExternalVaultDuckDBWithoutAPathTakesQuackFromTheItem(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	config := `
environments:
  default:
    connections:
      duckdb:
        - name: remote
          bruin_external_vault: op://Private/quack
`
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(config), 0o600))
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.Empty(t, cfg.SelectedEnvironment.Connections.DuckDB[0].Path, "the loader must not invent a path for a linked connection")

	vault, _ := fakeVaults(map[string]map[string]string{
		"op://Private/quack": {"quack": "true", "host": "quack.internal", "token": "t0ken"},
	})
	cfg.vaultFetcher = vault
	cfg.previewCache = memoryPreviewCache()
	resolved, err := cfg.ExternalVaultConnection(t.Context(), "remote")
	require.NoError(t, err)

	duck := resolved.SelectedEnvironment.Connections.DuckDB[0]
	assert.True(t, duck.Quack)
	assert.Equal(t, "quack.internal", duck.Host)
	assert.Empty(t, duck.Path)
}

type fakeVaultLister []vaultInfo

func (fakeVaultLister) FetchItem(context.Context, string) (map[string]string, error) {
	return nil, errors.New("not used")
}

func (l fakeVaultLister) ListVaults(context.Context) ([]vaultInfo, error) {
	return l, nil
}

func TestListVaultsLinksByNameUnlessTheNameCantBeUsed(t *testing.T) {
	t.Parallel()

	providers := vaultProviders{"op": fakeVaultLister{
		{ID: "id-shared", Name: "Shared"},
		{ID: "id-slash", Name: "Clients/Acme"},
		{ID: "id-dash", Name: "-dev"},
		{ID: "id-private", Name: "Private"},
		{ID: "id-team-1", Name: "Team"},
		{ID: "id-team-2", Name: "Team"},
	}}
	vaults, err := providers.listVaults(t.Context(), "op")
	require.NoError(t, err)
	assert.Equal(t, []Vault{
		{ID: "id-dash", Name: "-dev", URI: "op://id-dash"},
		{ID: "id-slash", Name: "Clients/Acme", URI: "op://id-slash"},
		{ID: "id-private", Name: "Private", URI: "op://Private"},
		{ID: "id-shared", Name: "Shared", URI: "op://Shared"},
		{ID: "id-team-1", Name: "Team", URI: "op://id-team-1"},
		{ID: "id-team-2", Name: "Team", URI: "op://id-team-2"},
	}, vaults)

	_, err = vaultProviders{"op": fakeProvider{}}.listVaults(t.Context(), "op")
	require.ErrorContains(t, err, "vaults can't be listed for op:// yet")
	_, err = providers.listVaults(t.Context(), "doppler")
	require.ErrorContains(t, err, `unsupported vault scheme "doppler"`)
}
