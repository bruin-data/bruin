package config

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func loadForMove(t *testing.T, content string) *Config {
	t.Helper()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(content), 0o600))
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	return cfg
}

const moveConfig = `
default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          host: dev-db.acme.io
          port: 5432
          username: !!binary YnJ1aW4=
          password: sup3r-s3cret
          database: analytics
          ssl_mode: require
          max_concurrent_assets: 4
          use_cloud: true
          schema: ${PG_SCHEMA}
          read_only: false
          bruin_extra: ignored
`

//nolint:paralleltest // t.Setenv makes ${PG_SCHEMA} resolve, which must not change the plan.
func TestPlanVaultMoveSortsEverySettingWrittenInTheFile(t *testing.T) {
	t.Setenv("PG_SCHEMA", "public")
	cfg := loadForMove(t, moveConfig)

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)

	assert.Equal(t, "postgres", plan.Type)
	assert.Equal(t, "op://acme_dev/dev_analytics_pg", plan.Link)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "host"},
		{Name: "port"},
		{Name: "password", Secret: true},
		{Name: "database"},
		{Name: "ssl_mode"},
	}, plan.Moves, "read_only: false is the same as not set")
	assert.Equal(t, []VaultMoveSetting{
		{Name: "username", Reason: "it uses the YAML tag !!binary"},
		{Name: "max_concurrent_assets", Reason: "Bruin reads it before opening any connection"},
		{Name: "use_cloud", Reason: "Bruin reads it before opening any connection"},
		{Name: "schema", Reason: "it reads an environment variable, and values in an item are used as they are"},
		{Name: "bruin_extra", Reason: "it isn't a setting of postgres connections"},
	}, plan.Stays)
	assert.Empty(t, plan.Warnings)
}

func TestPlanVaultMoveKeepsMachineAndSharedSettingsInTheFile(t *testing.T) {
	t.Parallel()

	cfg := loadForMove(t, `
default_environment: dev
base: &base
  project_id: shared-project
  location: EU
  service_account_json: '{"type": "shared"}'
environments:
  dev:
    connections:
      google_cloud_platform:
        - name: bq
          <<: *base
          service_account_file: /keys/bq.json
          location: US
`)
	plan, err := cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
	require.NoError(t, err)

	assert.Equal(t, []VaultMoveSetting{{Name: "location"}}, plan.Moves)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "service_account_file", Reason: "the connection also sets service_account_json"},
		{Name: "project_id", Reason: sharedInFile},
		{Name: "service_account_json", Secret: true, Reason: sharedInFile},
	}, plan.Stays)
}

func TestPlanVaultMoveWarnsWhenAnotherEnvironmentUsesTheVault(t *testing.T) {
	t.Parallel()

	cfg := loadForMove(t, moveConfig+`
  prod:
    connections:
      postgres:
        - name: analytics_pg
          bruin_external_vault: op://acme_dev/prod_analytics_pg
  staging:
    connections:
      postgres:
        - name: analytics_pg
          bruin_external_vault: op://acme_staging/staging_analytics_pg
`)
	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"environment 'prod' also links to op://acme_dev, so anyone who can open this vault can read the connections of both environments",
	}, plan.Warnings)
}

func TestPlanVaultMoveRefuses(t *testing.T) {
	t.Parallel()

	cfg := loadForMove(t, `
default_environment: dev
shared: &shared
  name: shared_pg
  password: s3cret
environments:
  dev:
    connections:
      postgres:
        - name: linked_pg
          bruin_external_vault: op://acme_dev/dev_linked_pg
        - name: twice
          password: a
        - *shared
        - name: only_bruin_settings
          max_concurrent_assets: 2
      mysql:
        - name: twice
          password: b
      bruin:
        - name: cloud
          api_token: t0ken
`)
	for _, tc := range []struct {
		name, env, conn, vault, err string
	}{
		{name: "unknown environment", env: "prod", conn: "linked_pg", vault: "op://v", err: "environment 'prod' not found"},
		{name: "unknown connection", env: "dev", conn: "missing", vault: "op://v", err: "connection 'missing' not found in environment 'dev'"},
		{name: "already linked", env: "dev", conn: "linked_pg", vault: "op://v", err: "it already uses op://acme_dev/dev_linked_pg"},
		{name: "duplicate name", env: "dev", conn: "twice", vault: "op://v", err: "another connection in the environment has the same name"},
		{name: "shared entry", env: "dev", conn: "shared_pg", vault: "op://v", err: sharedInFile},
		{name: "nothing to move", env: "dev", conn: "only_bruin_settings", vault: "op://v", err: "none of its settings can be moved"},
		{name: "vault with an item", env: "dev", conn: "only_bruin_settings", vault: "op://v/item", err: "op://v/item/dev_only_bruin_settings would not be a valid link: not a valid 1Password reference"},
		{name: "vault like a flag", env: "dev", conn: "only_bruin_settings", vault: "op://-v", err: "not a valid 1Password reference"},
		{name: "no scheme", env: "dev", conn: "only_bruin_settings", vault: "acme_dev", err: "is not a vault reference"},
		{name: "unknown provider", env: "dev", conn: "only_bruin_settings", vault: "bw://v", err: `unsupported vault scheme "bw"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := cfg.PlanVaultMove(tc.env, tc.conn, tc.vault)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestPlanVaultMoveMovesTheBruinCloudToken(t *testing.T) {
	t.Parallel()

	cfg := loadForMove(t, `
default_environment: dev
environments:
  dev:
    connections:
      bruin:
        - name: cloud
          api_token: t0ken
          team: acme
`)
	plan, err := cfg.PlanVaultMove("dev", "cloud", "op://v")
	require.NoError(t, err)
	assert.Equal(t, "op://v/dev_cloud", plan.Link)
	assert.Contains(t, plan.Moves, VaultMoveSetting{Name: "api_token", Secret: true})
}

func TestPlanVaultMoveRefusesAnEntryReachedThroughASharedParent(t *testing.T) {
	t.Parallel()

	for name, content := range map[string]string{
		"shared environment": `
default_environment: dev
environments:
  dev: &dev
    connections:
      postgres:
        - name: pg
          password: s3cret
  prod: *dev
`,
		"shared list": `
default_environment: dev
environments:
  dev:
    connections:
      postgres: &pgs
        - name: pg
          password: s3cret
  prod:
    connections:
      postgres: *pgs
`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := loadForMove(t, content)
			_, err := cfg.PlanVaultMove("dev", "pg", "op://acme_dev")
			require.ErrorContains(t, err, sharedInFile)
		})
	}
}

//nolint:paralleltest // t.Setenv supplies the config through BRUIN_CONFIG_FILE_CONTENT.
func TestPlanVaultMoveRefusesAConfigFromTheEnvironment(t *testing.T) {
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", moveConfig)
	cfg, err := LoadFromFileOrEnv(afero.NewMemMapFs(), "/project/.bruin.yml")
	require.NoError(t, err)

	_, err = cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.ErrorIs(t, err, errConfigFromEnvironment)
}

// fakeVaultWriter is a stand-in 1Password that keeps created items, so they can be read back.
type fakeVaultWriter struct {
	*fakeOnePassword
	created []newVaultItem
	tamper  func(map[string]string)
}

//nolint:unparam // it implements itemCreator.
func (f *fakeVaultWriter) itemTitles(_ context.Context, vault string) ([]string, error) {
	var titles []string
	for uri := range f.items {
		if v, title, _ := strings.Cut(strings.TrimPrefix(uri, "op://"), "/"); v == vault {
			titles = append(titles, title)
		}
	}
	return titles, nil
}

//nolint:unparam // it implements itemCreator.
func (f *fakeVaultWriter) createItem(_ context.Context, vault string, item newVaultItem) error {
	f.created = append(f.created, item)
	fields := map[string]string{}
	for _, field := range item.fields {
		fields[field.label] = field.value
	}
	// Like reading from 1Password: a key-file field naming an attachment is replaced by the attachment's contents.
	for _, file := range item.files {
		for label, value := range fields {
			if value == file.name && isKeyFileSetting(label) {
				delete(fields, label)
				fields[attachmentPrefix+label] = file.contents
			}
		}
	}
	if f.tamper != nil {
		f.tamper(fields)
	}
	if f.items == nil {
		f.items = map[string]map[string]string{}
	}
	f.items["op://"+vault+"/"+item.title] = fields
	return nil
}

const moveFile = `# connections for the analytics team
default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          host: dev-db.acme.io
          port: 5432
          password: sup3r-s3cret # rotated monthly
          database: analytics
          schema: ${PG_SCHEMA}
          max_concurrent_assets: 4
        - name: other_pg
          password: ${OTHER_PASSWORD}
`

func movingConfig(t *testing.T, items map[string]map[string]string) (*Config, *fakeVaultWriter) {
	t.Helper()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(moveFile), 0o600))
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	writer := &fakeVaultWriter{fakeOnePassword: &fakeOnePassword{items: items}}
	cfg.vaultFetcher = vaultProviders{"op": writer}
	cfg.previewCache = memoryPreviewCache()
	return cfg, writer
}

//nolint:paralleltest // t.Setenv makes the ${VAR} references resolve, which must not reach the file.
func TestMoveToVaultCreatesTheItemThenLinksTheConnection(t *testing.T) {
	t.Setenv("PG_SCHEMA", "public")
	t.Setenv("OTHER_PASSWORD", "other-s3cret")
	cfg, writer := movingConfig(t, nil)

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	require.NoError(t, cfg.MoveToVault(t.Context(), plan))

	require.Len(t, writer.created, 1)
	assert.Equal(t, "dev_analytics_pg", writer.created[0].title)
	assert.Equal(t, []vaultItemField{
		{label: "host", value: "dev-db.acme.io"},
		{label: "port", value: "5432"},
		{label: "password", value: "sup3r-s3cret", secret: true},
		{label: "database", value: "analytics"},
	}, writer.created[0].fields)

	saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Equal(t, `# connections for the analytics team
default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: analytics_pg
          schema: ${PG_SCHEMA}
          max_concurrent_assets: 4
          bruin_external_vault: op://acme_dev/dev_analytics_pg
        - name: other_pg
          password: ${OTHER_PASSWORD}
`, string(saved))

	assert.Equal(t, map[string]string{"database": "analytics"}, cfg.previews().recall(postgresKey(t, plan.Link)))
}

func TestMoveToVaultRefusesATakenItemName(t *testing.T) {
	t.Parallel()
	cfg, writer := movingConfig(t, map[string]map[string]string{"op://acme_dev/DEV_analytics_pg": {"password": "x"}})

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	require.ErrorContains(t, cfg.MoveToVault(t.Context(), plan), "op://acme_dev already has an item called 'DEV_analytics_pg'")

	assert.Empty(t, writer.created)
	saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Equal(t, moveFile, string(saved))
}

func TestMoveToVaultLeavesTheFileWhenTheItemDoesNotMatch(t *testing.T) {
	t.Parallel()
	cfg, writer := movingConfig(t, nil)
	writer.tamper = func(fields map[string]string) { fields["password"] = "changed" }

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	err = cfg.MoveToVault(t.Context(), plan)
	require.ErrorContains(t, err, "the new item doesn't give the same value for password")
	require.ErrorContains(t, err, "/project/.bruin.yml was not changed, and op://acme_dev/dev_analytics_pg holds a copy of the moved settings")
	assert.NotContains(t, err.Error(), "sup3r-s3cret")

	saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Equal(t, moveFile, string(saved))
}

func TestMoveToVaultLeavesAFileChangedBeforeOrDuringTheMove(t *testing.T) {
	t.Parallel()
	edited := moveFile + "# edited by hand\n"

	t.Run("before", func(t *testing.T) {
		t.Parallel()
		cfg, writer := movingConfig(t, nil)
		plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
		require.NoError(t, err)
		require.NoError(t, afero.WriteFile(cfg.fs, "/project/.bruin.yml", []byte(edited), 0o600))

		require.ErrorContains(t, cfg.MoveToVault(t.Context(), plan), "the config file changed since it was read")
		assert.Empty(t, writer.created, "nothing is created from a stale plan")
		saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
		require.NoError(t, err)
		assert.Equal(t, edited, string(saved))
	})

	t.Run("during", func(t *testing.T) {
		t.Parallel()
		cfg, writer := movingConfig(t, nil)
		writer.tamper = func(map[string]string) {
			require.NoError(t, afero.WriteFile(cfg.fs, "/project/.bruin.yml", []byte(edited), 0o600))
		}
		plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
		require.NoError(t, err)

		err = cfg.MoveToVault(t.Context(), plan)
		require.ErrorContains(t, err, "the config file changed since it was read")
		require.ErrorContains(t, err, "op://acme_dev/dev_analytics_pg holds a copy of the moved settings")
		saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
		require.NoError(t, err)
		assert.Equal(t, edited, string(saved))
	})
}

func TestMoveToVaultRefusesAPlanWithoutValues(t *testing.T) {
	t.Parallel()
	cfg, writer := movingConfig(t, nil)
	plan := &VaultMovePlan{Environment: "dev", Name: "analytics_pg", Type: "postgres", Link: "op://acme_dev/dev_analytics_pg", Moves: []VaultMoveSetting{{Name: "password"}}}

	require.ErrorContains(t, cfg.MoveToVault(t.Context(), plan), "the plan has no values to move")
	assert.Empty(t, writer.created)
}

func TestMoveToVaultNeedsAProviderThatCreatesItems(t *testing.T) {
	t.Parallel()
	cfg, _ := movingConfig(t, nil)
	cfg.vaultFetcher = vaultProviders{"op": fakeProvider{}}

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	require.ErrorContains(t, cfg.MoveToVault(t.Context(), plan), "items can't be created in op:// vaults yet")
}

const keyFileConfig = `default_environment: dev
environments:
  dev:
    connections:
      google_cloud_platform:
        - name: bq
          project_id: analytics
          service_account_file: keys/bq.json
      snowflake:
        - name: sf
          account: acme
          private_key_path: ${SF_KEY_PATH}
`

// projectPath is a file of the /project test project as the loader sees it, made absolute for this OS.
func projectPath(t *testing.T, parts ...string) string {
	t.Helper()
	dir, err := filepath.Abs("/project")
	require.NoError(t, err)
	return filepath.Join(append([]string{dir}, parts...)...)
}

func keyFileProject(t *testing.T, key []byte) *Config {
	t.Helper()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(keyFileConfig), 0o600))
	if key != nil {
		require.NoError(t, afero.WriteFile(fs, projectPath(t, "keys", "bq.json"), key, 0o600))
	}
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	return cfg
}

func TestPlanVaultMoveAttachesKeyFiles(t *testing.T) {
	t.Parallel()
	cfg := keyFileProject(t, []byte(`{"type":"service_account"}`))

	plan, err := cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "project_id"},
		{Name: "service_account_file", File: "keys/bq.json"},
	}, plan.Moves)
	assert.Empty(t, plan.Stays)
	assert.Equal(t, "bq.json", plan.values["service_account_file"])
	assert.Equal(t, keyFileUpload{name: "bq.json", path: projectPath(t, "keys", "bq.json"), contents: `{"type":"service_account"}`}, plan.uploads["service_account_file"])
}

func TestPlanVaultMoveKeepsKeyFilesItCannotAttach(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		key    []byte
		reason string
	}{
		"missing":   {nil, "keys/bq.json can't be read, so the key file can't be attached"},
		"too large": {[]byte(strings.Repeat("k", maxAttachmentSize+1)), "keys/bq.json is larger than 1 MiB, so the key file can't be attached"},
		"not text":  {[]byte{0xff, 0xfe}, "keys/bq.json is not text, so the key file can't be attached"},
		"a folder":  {nil, "keys/bq.json isn't a regular file, so the key file can't be attached"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := keyFileProject(t, tc.key)
			if name == "a folder" {
				require.NoError(t, cfg.fs.MkdirAll(projectPath(t, "keys", "bq.json"), 0o755))
			}
			plan, err := cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
			require.NoError(t, err)
			assert.Equal(t, []VaultMoveSetting{{Name: "service_account_file", Reason: tc.reason}}, plan.Stays)
			assert.Empty(t, plan.uploads)
		})
	}
}

func TestPlanVaultMoveKeepsAKeyFileFromAnEnvironmentVariable(t *testing.T) {
	t.Parallel()
	cfg := keyFileProject(t, nil)

	plan, err := cfg.PlanVaultMove("dev", "sf", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, []VaultMoveSetting{{Name: "private_key_path", Reason: "it is a path on this machine"}}, plan.Stays)
	assert.Empty(t, plan.uploads)
}

func TestMoveToVaultAttachesTheKeyFileAndDropsItsPath(t *testing.T) {
	t.Parallel()
	cfg := keyFileProject(t, []byte(`{"type":"service_account"}`))
	writer := &fakeVaultWriter{fakeOnePassword: &fakeOnePassword{}}
	cfg.vaultFetcher = vaultProviders{"op": writer}
	cfg.previewCache = memoryPreviewCache()

	plan, err := cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
	require.NoError(t, err)
	require.NoError(t, cfg.MoveToVault(t.Context(), plan))

	require.Len(t, writer.created, 1)
	assert.Equal(t, []vaultItemField{
		{label: "project_id", value: "analytics"},
		{label: "service_account_file", value: "bq.json"},
	}, writer.created[0].fields)
	assert.Equal(t, []keyFileUpload{{name: "bq.json", path: projectPath(t, "keys", "bq.json"), contents: `{"type":"service_account"}`}}, writer.created[0].files)

	saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Equal(t, `default_environment: dev
environments:
  dev:
    connections:
      google_cloud_platform:
        - name: bq
          bruin_external_vault: op://acme_dev/dev_bq
      snowflake:
        - name: sf
          account: acme
          private_key_path: ${SF_KEY_PATH}
`, string(saved))
	kept, err := afero.Exists(cfg.fs, projectPath(t, "keys", "bq.json"))
	require.NoError(t, err)
	assert.True(t, kept, "the local key file is never deleted")
}

func TestPlanVaultMoveGivesEachAttachedKeyFileItsOwnName(t *testing.T) {
	t.Parallel()
	fs := afero.NewMemMapFs()
	files := map[string]string{
		"client":  projectPath(t, "certs", "client.pem"),
		"client2": projectPath(t, "keys", "client.pem"),
		"keyPath": projectPath(t, "certs", "key_path.pem"),
		"client1": projectPath(t, "keys", "client (1).pem"),
		"spaced":  projectPath(t, "keys", "my key (1).json"),
		"oddExt":  projectPath(t, "keys", "bq.json(1)"),
	}
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(`default_environment: dev
environments:
  dev:
    connections:
      payrails:
        - name: pay
          client_id: acme
          cert_path: '`+files["client"]+`'
          key_path: '`+files["client2"]+`'
        - name: clash
          client_id: acme
          cert_path: '`+files["keyPath"]+`'
          key_path: '`+files["client1"]+`'
      google_cloud_platform:
        - name: bq
          service_account_file: keys/my key (1).json
        - name: odd
          service_account_file: keys/bq.json(1)
`), 0o600))
	for _, file := range files {
		require.NoError(t, afero.WriteFile(fs, file, []byte("contents of "+file), 0o600))
	}
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)

	plan, err := cfg.PlanVaultMove("dev", "pay", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, "client.pem", plan.uploads["cert_path"].name)
	assert.Equal(t, "key_path.pem", plan.uploads["key_path"].name, "a second client.pem gets the setting's name")

	plan, err = cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, "service_account_file.json", plan.uploads["service_account_file"].name, "a name a reference can't hold gets the setting's name")

	plan, err = cfg.PlanVaultMove("dev", "odd", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, "service_account_file", plan.uploads["service_account_file"].name, "an extension a reference can't hold is dropped")

	plan, err = cfg.PlanVaultMove("dev", "clash", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, "key_path.pem", plan.uploads["cert_path"].name)
	assert.Equal(t, "key_path_2.pem", plan.uploads["key_path"].name, "a fallback name another file has is numbered")
	for _, upload := range plan.uploads {
		assert.True(t, validReferencePart(upload.name), upload.name)
	}
}

func TestPlanVaultMoveKeepsARelativeKeyPathBruinDoesNotResolve(t *testing.T) {
	t.Parallel()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(`default_environment: dev
environments:
  dev:
    connections:
      payrails:
        - name: pay
          client_id: acme
          key_path: keys/client.pem
      snowflake:
        - name: sf
          account: acme
          private_key_path: keys/rsa_key.p8
`), 0o600))
	for _, file := range []string{"client.pem", "rsa_key.p8"} {
		require.NoError(t, afero.WriteFile(fs, projectPath(t, "keys", file), []byte("key"), 0o600))
	}
	cfg, err := LoadFromFileOrEnv(fs, "/project/.bruin.yml")
	require.NoError(t, err)

	plan, err := cfg.PlanVaultMove("dev", "pay", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, []VaultMoveSetting{{Name: "key_path", Reason: "keys/client.pem is a relative path that Bruin reads from where it runs, so the key file can't be attached; write it as an absolute path to move it"}}, plan.Stays)
	assert.Empty(t, plan.uploads)

	plan, err = cfg.PlanVaultMove("dev", "sf", "op://acme_dev")
	require.NoError(t, err)
	assert.Equal(t, projectPath(t, "keys", "rsa_key.p8"), plan.uploads["private_key_path"].path, "a path the loader resolves is attached from there")
}

func TestMoveToVaultLeavesTheFileWhenTheAttachedKeyDoesNotMatch(t *testing.T) {
	t.Parallel()
	cfg := keyFileProject(t, []byte(`{"type":"service_account"}`))
	writer := &fakeVaultWriter{fakeOnePassword: &fakeOnePassword{}}
	writer.tamper = func(fields map[string]string) { fields[attachmentPrefix+"service_account_file"] = `{"type":"other"}` }
	cfg.vaultFetcher = vaultProviders{"op": writer}
	cfg.previewCache = memoryPreviewCache()

	plan, err := cfg.PlanVaultMove("dev", "bq", "op://acme_dev")
	require.NoError(t, err)
	err = cfg.MoveToVault(t.Context(), plan)
	require.ErrorContains(t, err, "the new item doesn't give the same value for service_account_file")
	assert.NotContains(t, err.Error(), "service_account\"")

	saved, err := afero.ReadFile(cfg.fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Equal(t, keyFileConfig, string(saved))
}

func TestVaultMovePlanSameAsNoticesAnyChangeToWhatMoves(t *testing.T) {
	t.Parallel()

	approved, err := loadForMove(t, moveConfig).PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	again, err := loadForMove(t, moveConfig).PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
	require.NoError(t, err)
	assert.True(t, again.SameAs(approved))

	for name, edited := range map[string]string{
		"a changed value":  strings.Replace(moveConfig, "password: sup3r-s3cret", "password: an0ther-s3cret", 1),
		"an added setting": strings.Replace(moveConfig, "database: analytics", "database: analytics\n          sslrootcert: /etc/ca.pem", 1),
	} {
		changed, err := loadForMove(t, edited).PlanVaultMove("dev", "analytics_pg", "op://acme_dev")
		require.NoError(t, err, name)
		assert.False(t, changed.SameAs(approved), name)
	}
}
