package config

import (
	"encoding/json"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fileForListing = `default_environment: dev
environments:
  dev:
    connections:
      postgres:
        - name: ${PG_NAME}
          host: db.internal
          port: ${PG_PORT}
          username: app
          password: ${DB_PASSWORD}
          database: analytics
      snowflake:
        - name: sf
          account: acme
          username: svc
          private_key_path: keys/sf.p8
          database: DW
      google_cloud_platform:
        - &gcp
          name: gcp
          project_id: analytics
          service_account_file: keys/sa.json
  prod:
    connections:
      google_cloud_platform:
        - <<: *gcp
          project_id: ${PROD_PROJECT}
`

func loadForListing(t *testing.T) *Config {
	t.Helper()
	t.Setenv("PG_NAME", "pg")
	t.Setenv("PG_PORT", "5433")
	t.Setenv("DB_PASSWORD", "sup3r-s3cret")
	t.Setenv("PROD_PROJECT", "analytics-prod")
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(fileForListing), 0o600))
	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	return cfg
}

//nolint:paralleltest // it sets environment variables.
func TestConnectionsAsWrittenKeepsTheFilesText(t *testing.T) {
	cfg := loadForListing(t)

	written, err := cfg.ConnectionsAsWritten()
	require.NoError(t, err)

	assert.Equal(t, []any{map[string]any{
		"name":     "pg",
		"host":     "db.internal",
		"port":     5433,
		"username": "app",
		"password": "${DB_PASSWORD}",
		"database": "analytics",
	}}, written["dev"]["postgres"], "names and numbers show their values, text its references")
	assert.Equal(t, []any{map[string]any{
		"name":             "sf",
		"account":          "acme",
		"username":         "svc",
		"private_key_path": "keys/sf.p8",
		"database":         "DW",
	}}, written["dev"]["snowflake"], "key files stay paths as written, and aren't read")
	assert.Equal(t, []any{map[string]any{
		"name":                 "gcp",
		"project_id":           "${PROD_PROJECT}",
		"service_account_file": "keys/sa.json",
	}}, written["prod"]["google_cloud_platform"], "settings shared through an anchor are shown too")

	listed, err := json.Marshal(written)
	require.NoError(t, err)
	assert.NotContains(t, string(listed), "sup3r-s3cret")
	assert.Equal(t, "sup3r-s3cret", cfg.Environments["dev"].Connections.Postgres[0].Password, "the loaded config is unchanged")
}

//nolint:paralleltest // it sets environment variables.
func TestMarshalJSONAsWrittenShowsEveryEnvironmentAsWritten(t *testing.T) {
	cfg := loadForListing(t)

	out, err := cfg.MarshalJSONAsWritten()
	require.NoError(t, err)
	assert.NotContains(t, string(out), "sup3r-s3cret")

	var listed struct {
		DefaultEnvironment  string `json:"default_environment_name"`
		SelectedEnvironment struct {
			Connections map[string][]map[string]any `json:"connections"`
		} `json:"selected_environment"`
		Environments map[string]struct {
			Connections map[string][]map[string]any `json:"connections"`
		} `json:"environments"`
	}
	require.NoError(t, json.Unmarshal(out, &listed))
	assert.Equal(t, "dev", listed.DefaultEnvironment)
	assert.Equal(t, "${DB_PASSWORD}", listed.SelectedEnvironment.Connections["postgres"][0]["password"])
	assert.Equal(t, "${DB_PASSWORD}", listed.Environments["dev"].Connections["postgres"][0]["password"])
	assert.Equal(t, "${PROD_PROJECT}", listed.Environments["prod"].Connections["google_cloud_platform"][0]["project_id"])
}

//nolint:paralleltest // it sets BRUIN_CONFIG_FILE_CONTENT.
func TestConnectionsAsWrittenWithoutAFileShowsTheLoadedSettings(t *testing.T) {
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "environments:\n  default:\n    connections:\n      generic:\n        - name: g\n          value: v\n")
	cfg, err := LoadOrCreate(afero.NewMemMapFs(), "/project/.bruin.yml")
	require.NoError(t, err)

	written, err := cfg.ConnectionsAsWritten()
	require.NoError(t, err)
	assert.Equal(t, []any{map[string]any{"name": "g", "value": "v"}}, written["default"]["generic"])
}
