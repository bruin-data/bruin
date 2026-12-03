package config

import (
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
          host: dev-db.lessmore.io
          port: 5432
          username: bruin
          password: sup3r-s3cret
          database: analytics
          ssl_mode: require
          max_concurrent_assets: 4
          use_cloud: false
          schema: ${PG_SCHEMA}
          read_only: false
          bruin_extra: ignored
`

//nolint:paralleltest // t.Setenv makes ${PG_SCHEMA} resolve, which must not change the plan.
func TestPlanVaultMoveSortsEverySettingWrittenInTheFile(t *testing.T) {
	t.Setenv("PG_SCHEMA", "public")
	cfg := loadForMove(t, moveConfig)

	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://lessmore_dev")
	require.NoError(t, err)

	assert.Equal(t, "postgres", plan.Type)
	assert.Equal(t, "op://lessmore_dev/dev_analytics_pg", plan.Link)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "host"},
		{Name: "port"},
		{Name: "username"},
		{Name: "password", Secret: true},
		{Name: "database"},
		{Name: "read_only"},
	}, plan.Moves)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "ssl_mode", Reason: "it controls how the connection is secured"},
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
environments:
  dev:
    connections:
      google_cloud_platform:
        - name: bq
          <<: *base
          service_account_file: /keys/bq.json
          service_account_json: '{"type": "service_account"}'
          location: US
`)
	plan, err := cfg.PlanVaultMove("dev", "bq", "op://lessmore_dev")
	require.NoError(t, err)

	assert.Equal(t, []VaultMoveSetting{
		{Name: "service_account_json", Secret: true},
		{Name: "location"},
	}, plan.Moves)
	assert.Equal(t, []VaultMoveSetting{
		{Name: "service_account_file", Reason: "it makes Bruin use a file, folder or login on this machine"},
		{Name: "project_id", Reason: sharedInFile},
	}, plan.Stays)
}

func TestPlanVaultMoveWarnsWhenAnotherEnvironmentUsesTheVault(t *testing.T) {
	t.Parallel()

	cfg := loadForMove(t, moveConfig+`
  prod:
    connections:
      postgres:
        - name: analytics_pg
          bruin_external_vault: op://lessmore_dev/prod_analytics_pg
  staging:
    connections:
      postgres:
        - name: analytics_pg
          bruin_external_vault: op://lessmore_staging/staging_analytics_pg
`)
	plan, err := cfg.PlanVaultMove("dev", "analytics_pg", "op://lessmore_dev")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"environment 'prod' also links to op://lessmore_dev, so anyone who can open this vault can read the connections of both environments",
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
          bruin_external_vault: op://lessmore_dev/dev_linked_pg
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
		{name: "already linked", env: "dev", conn: "linked_pg", vault: "op://v", err: "it already uses op://lessmore_dev/dev_linked_pg"},
		{name: "duplicate name", env: "dev", conn: "twice", vault: "op://v", err: "another connection in the environment has the same name"},
		{name: "shared entry", env: "dev", conn: "shared_pg", vault: "op://v", err: sharedInFile},
		{name: "nothing to move", env: "dev", conn: "only_bruin_settings", vault: "op://v", err: "none of its settings can be moved"},
		{name: "Bruin Cloud", env: "dev", conn: "cloud", vault: "op://v", err: "the Bruin Cloud connection can't use bruin_external_vault"},
		{name: "vault with an item", env: "dev", conn: "only_bruin_settings", vault: "op://v/item", err: "op://v/item/dev_only_bruin_settings would not be a valid link: not a valid 1Password reference"},
		{name: "vault like a flag", env: "dev", conn: "only_bruin_settings", vault: "op://-v", err: "not a valid 1Password reference"},
		{name: "no scheme", env: "dev", conn: "only_bruin_settings", vault: "lessmore_dev", err: "is not a vault reference"},
		{name: "unknown provider", env: "dev", conn: "only_bruin_settings", vault: "bw://v", err: `unsupported vault scheme "bw"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := cfg.PlanVaultMove(tc.env, tc.conn, tc.vault)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

//nolint:paralleltest // t.Setenv supplies the config through BRUIN_CONFIG_FILE_CONTENT.
func TestPlanVaultMoveRefusesAConfigFromTheEnvironment(t *testing.T) {
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", moveConfig)
	cfg, err := LoadFromFileOrEnv(afero.NewMemMapFs(), "/project/.bruin.yml")
	require.NoError(t, err)

	_, err = cfg.PlanVaultMove("dev", "analytics_pg", "op://lessmore_dev")
	require.ErrorIs(t, err, errConfigFromEnvironment)
}
