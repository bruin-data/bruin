package config

import (
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const fileWithReferences = `default_environment: default
environments:
  default:
    connections:
      postgres:
        # the team's warehouse
        - name: kept_pg
          host: db.internal
          password: ${DB_PASSWORD}
        - name: other_pg
          host: other.internal
      google_cloud_platform:
        - name: gcp
          project_id: analytics
          service_account_file: keys/sa.json
`

// editAndSave loads content the way the editing commands do, applies edit, saves and returns the file.
func editAndSave(t *testing.T, content string, edit func(*Config) error) string {
	t.Helper()
	t.Setenv("DB_PASSWORD", "sup3r-s3cret")
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(content), 0o600))

	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.NoError(t, edit(cfg))
	require.NoError(t, cfg.Persist())

	saved, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.NotContains(t, string(saved), "sup3r-s3cret", "a ${VAR} value must never be written to the file")
	return string(saved)
}

func assertUntouchedEntriesKept(t *testing.T, saved string) {
	t.Helper()
	assert.Contains(t, saved, "password: ${DB_PASSWORD}")
	assert.Contains(t, saved, "service_account_file: keys/sa.json")
	assert.Contains(t, saved, "# the team's warehouse")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingAfterADeleteKeepsTheOtherConnectionsAsWritten(t *testing.T) {
	saved := editAndSave(t, fileWithReferences, func(cfg *Config) error {
		return cfg.DeleteConnection("default", "other_pg")
	})
	assertUntouchedEntriesKept(t, saved)
	assert.NotContains(t, saved, "other_pg")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingAfterAnAddKeepsTheOtherConnectionsAsWritten(t *testing.T) {
	saved := editAndSave(t, fileWithReferences, func(cfg *Config) error {
		return cfg.AddConnection("default", "new_pg", "postgres", map[string]interface{}{"host": "new.internal", "password": "${NEW_PASSWORD}"})
	})
	assertUntouchedEntriesKept(t, saved)
	assert.Contains(t, saved, "name: new_pg")
	assert.Contains(t, saved, "password: ${NEW_PASSWORD}")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingAfterAnUpdateKeepsTheOtherConnectionsAsWritten(t *testing.T) {
	saved := editAndSave(t, fileWithReferences, func(cfg *Config) error {
		return cfg.UpdateConnection("default", "other_pg", "renamed_pg", map[string]interface{}{"host": "moved.internal"})
	})
	assertUntouchedEntriesKept(t, saved)
	assert.Contains(t, saved, "name: renamed_pg")
	assert.Contains(t, saved, "host: moved.internal")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingAfterEnvironmentChangesKeepsReferencesInEveryCopy(t *testing.T) {
	saved := editAndSave(t, fileWithReferences, func(cfg *Config) error {
		if err := cfg.CloneEnvironment("default", "staging", "stg"); err != nil {
			return err
		}
		if err := cfg.UpdateEnvironment("staging", "qa", "qa"); err != nil {
			return err
		}
		return cfg.AddEnvironment("empty", "")
	})
	assert.Equal(t, 2, countOccurrences(saved, "password: ${DB_PASSWORD}"), saved)
	assert.Equal(t, 2, countOccurrences(saved, "service_account_file: keys/sa.json"), saved)
	assert.Contains(t, saved, "qa:")
	assert.NotContains(t, saved, "staging")
}

// reloadSaved loads saved text again and returns each environment's connection names.
func reloadSaved(t *testing.T, saved string) map[string][]string {
	t.Helper()
	var cfg Config
	require.NoError(t, decodeConfigYAML([]byte(saved), &cfg), saved)
	names := map[string][]string{}
	for envName, env := range cfg.Environments {
		for _, conn := range env.Connections.all() {
			names[envName] = append(names[envName], nameOf(conn))
		}
	}
	return names
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingDoesNotLetAnEditReachEntriesThatShareText(t *testing.T) {
	content := `default_environment: dev
environments:
  dev: &dev
    connections:
      postgres:
        - name: kept_pg
          password: ${DB_PASSWORD}
        - name: dropped_pg
          host: x
  staging:
    <<: *dev
    schema_prefix: stg_
  qa: *dev
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		if err := cfg.DeleteConnection("dev", "dropped_pg"); err != nil {
			return err
		}
		return cfg.AddConnection("dev", "new_pg", "postgres", map[string]interface{}{"host": "new.internal"})
	})
	assert.Equal(t, map[string][]string{
		"dev":     {"kept_pg", "new_pg"},
		"staging": {"kept_pg", "dropped_pg"},
		"qa":      {"kept_pg", "dropped_pg"},
	}, reloadSaved(t, saved), saved)
	assert.Equal(t, 3, countOccurrences(saved, "password: ${DB_PASSWORD}"), saved)
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingCanRemoveWhatOtherEntriesShare(t *testing.T) {
	content := `default_environment: staging
environments:
  dev:
    connections: &common
      postgres:
        - &pg
          name: shared_pg
          password: ${DB_PASSWORD}
  staging:
    connections:
      <<: *common
      snowflake:
        - name: sf
  prod:
    connections:
      postgres:
        - *pg
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		if err := cfg.DeleteConnection("staging", "shared_pg"); err != nil {
			return err
		}
		return cfg.DeleteEnvironment("dev")
	})
	assert.Equal(t, map[string][]string{
		"staging": {"sf"},
		"prod":    {"shared_pg"},
	}, reloadSaved(t, saved), saved)
	assert.Contains(t, saved, "password: ${DB_PASSWORD}")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingMatchesNamesWrittenAsReferences(t *testing.T) {
	t.Setenv("CONN_NAME", "pgname")
	content := `environments:
  default:
    connections:
      postgres:
        - name: ${CONN_NAME}
          password: ${DB_PASSWORD}
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		return cfg.AddConnection("default", "other", "postgres", map[string]interface{}{"host": "x"})
	})
	assert.Equal(t, map[string][]string{"default": {"pgname", "other"}}, reloadSaved(t, saved), saved)
	assert.Contains(t, saved, "name: ${CONN_NAME}")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingDeletesOneOfTwoConnectionsWithTheSameName(t *testing.T) {
	content := `environments:
  default:
    connections:
      postgres:
        - name: a
          host: first
        - name: a
          host: second
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		return cfg.DeleteConnection("default", "a")
	})
	// DeleteConnection removes the first of the two, so the second must be what's saved.
	assert.Equal(t, map[string][]string{"default": {"a"}}, reloadSaved(t, saved), saved)
	assert.Contains(t, saved, "host: second")
	assert.NotContains(t, saved, "host: first")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingWritesNewEntriesInBlockStyle(t *testing.T) {
	content := "environments:\n  default:\n    connections: {}\n"
	saved := editAndSave(t, content, func(cfg *Config) error {
		return cfg.AddConnection("default", "pg", "postgres", map[string]interface{}{"host": "db"})
	})
	assert.NotContains(t, saved, "{")
	assert.Contains(t, saved, "- name: pg")
}

//nolint:paralleltest // it sets BRUIN_CONFIG_FILE_CONTENT.
func TestAConfigFromTheEnvironmentIsNotSaved(t *testing.T) {
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "environments:\n  default:\n    connections:\n      generic:\n        - name: g\n          value: v\n")
	fs := afero.NewMemMapFs()
	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.ErrorIs(t, cfg.Persist(), errConfigFromEnvironment)
	exists, err := afero.Exists(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.False(t, exists)
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingKeepsTheFilesIndentation(t *testing.T) {
	saved := editAndSave(t, fileWithReferences, func(cfg *Config) error {
		return cfg.DeleteConnection("default", "other_pg")
	})
	assert.Contains(t, saved, "\n  default:\n    connections:\n")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingSeveralClonesEachUseTheirOwnSource(t *testing.T) {
	t.Setenv("A_PASSWORD", "same")
	t.Setenv("B_PASSWORD", "same")
	content := `default_environment: b
environments:
  a:
    connections:
      postgres:
        - name: pg
          password: ${A_PASSWORD}
  b:
    connections:
      postgres:
        - name: pg
          password: ${B_PASSWORD}
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		if err := cfg.CloneEnvironment("a", "copy", ""); err != nil {
			return err
		}
		if err := cfg.DeleteEnvironment("a"); err != nil {
			return err
		}
		return cfg.CloneEnvironment("b", "a", "")
	})
	var reloaded struct {
		Environments map[string]struct {
			Connections struct {
				Postgres []struct {
					Password string `yaml:"password"`
				} `yaml:"postgres"`
			} `yaml:"connections"`
		} `yaml:"environments"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(saved), &reloaded), saved)
	assert.Equal(t, "${A_PASSWORD}", reloaded.Environments["copy"].Connections.Postgres[0].Password, saved)
	assert.Equal(t, "${B_PASSWORD}", reloaded.Environments["a"].Connections.Postgres[0].Password, saved)
}

func countOccurrences(s, part string) int {
	count := 0
	for i := 0; i+len(part) <= len(s); i++ {
		if s[i:i+len(part)] == part {
			count++
		}
	}
	return count
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingACloneKeepsTheReferencesOfItsOwnSource(t *testing.T) {
	t.Setenv("A_PASSWORD", "same")
	t.Setenv("Z_PASSWORD", "same")
	content := `default_environment: a
environments:
  a:
    connections:
      postgres:
        - name: pg
          password: ${A_PASSWORD}
  z:
    connections:
      postgres:
        - name: pg
          password: ${Z_PASSWORD}
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		if err := cfg.CloneEnvironment("z", "z_copy", ""); err != nil {
			return err
		}
		return cfg.UpdateEnvironment("z_copy", "z_renamed", "")
	})
	var reloaded struct {
		Environments map[string]struct {
			Connections struct {
				Postgres []struct {
					Password string `yaml:"password"`
				} `yaml:"postgres"`
			} `yaml:"connections"`
		} `yaml:"environments"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(saved), &reloaded), saved)
	assert.Equal(t, "${Z_PASSWORD}", reloaded.Environments["z_renamed"].Connections.Postgres[0].Password, saved)
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingKeepsTheReferenceOfTheSurvivingSameNamedConnection(t *testing.T) {
	content := `environments:
  default:
    connections:
      postgres:
        - name: a
          password: literal
        - name: a
          password: ${DB_PASSWORD}
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		return cfg.DeleteConnection("default", "a")
	})
	assert.Contains(t, saved, "password: ${DB_PASSWORD}")
	assert.NotContains(t, saved, "literal")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingTwiceKeepsAnEnvironmentNamedLikeAMergeKey(t *testing.T) {
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(fileWithReferences), 0o600))
	for range 2 {
		cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
		require.NoError(t, err)
		if _, ok := cfg.Environments["<<"]; !ok {
			require.NoError(t, cfg.AddEnvironment("<<", ""))
		}
		require.NoError(t, cfg.Persist())
	}
	saved, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	var cfg Config
	require.NoError(t, decodeConfigYAML(saved, &cfg), string(saved))
	assert.Contains(t, cfg.Environments, "<<", string(saved))
	assert.Contains(t, cfg.Environments, "default", string(saved))
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingWritesAReplacedConnectionFromItsNewSettings(t *testing.T) {
	t.Setenv("DB_PASSWORD", "oldsecret")
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(fileWithReferences), 0o600))
	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)

	require.NoError(t, cfg.DeleteConnection("default", "kept_pg"))
	require.NoError(t, cfg.AddConnection("default", "kept_pg", "postgres", map[string]interface{}{"host": "db.internal", "password": "oldsecret"}))
	require.NoError(t, cfg.Persist())

	saved, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Contains(t, string(saved), "password: oldsecret", "the value the user gave replaces the reference")
	assert.NotContains(t, string(saved), "${DB_PASSWORD}")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingWritesAReAddedConnectionWithTheSameValuesAsGiven(t *testing.T) {
	t.Setenv("DB_PASSWORD", "oldsecret")
	content := `environments:
  default:
    connections:
      postgres:
        - name: only_pg
          password: ${DB_PASSWORD}
`
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(content), 0o600))
	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)

	require.NoError(t, cfg.DeleteConnection("default", "only_pg"))
	require.NoError(t, cfg.AddConnection("default", "only_pg", "postgres", map[string]interface{}{"password": "oldsecret"}))
	require.NoError(t, cfg.Persist())

	saved, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Contains(t, string(saved), "password: oldsecret", "the value the user gave replaces the reference")
	assert.NotContains(t, string(saved), "${DB_PASSWORD}")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingACloneIntoADeletedEnvironmentsNameUsesItsSource(t *testing.T) {
	t.Setenv("A_PASSWORD", "same")
	t.Setenv("Z_PASSWORD", "same")
	content := `default_environment: z
environments:
  a:
    connections:
      postgres:
        - name: pg
          password: ${A_PASSWORD}
  z:
    connections:
      postgres:
        - name: pg
          password: ${Z_PASSWORD}
`
	saved := editAndSave(t, content, func(cfg *Config) error {
		if err := cfg.DeleteEnvironment("a"); err != nil {
			return err
		}
		return cfg.CloneEnvironment("z", "a", "")
	})
	assert.Equal(t, 2, countOccurrences(saved, "password: ${Z_PASSWORD}"), saved)
	assert.NotContains(t, saved, "A_PASSWORD")
}

//nolint:paralleltest // it sets DB_PASSWORD.
func TestSavingAfterAnUpdateUsesTheValuesGiven(t *testing.T) {
	t.Setenv("DB_PASSWORD", "oldsecret")
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte(fileWithReferences), 0o600))
	cfg, err := LoadOrCreate(fs, "/project/.bruin.yml")
	require.NoError(t, err)

	require.NoError(t, cfg.UpdateConnection("default", "kept_pg", "", map[string]interface{}{"host": "db.internal", "password": "oldsecret"}))
	require.NoError(t, cfg.Persist())

	saved, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	assert.Contains(t, string(saved), "password: oldsecret")
	assert.NotContains(t, string(saved), "${DB_PASSWORD}")
}
