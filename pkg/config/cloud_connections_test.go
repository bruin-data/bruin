package config

import (
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSaveCloudConnectionPreservesConfig(t *testing.T) {
	t.Parallel()
	files := afero.NewMemMapFs()
	require.NoError(t, files.MkdirAll("/repo", 0o700))
	original := []byte("# retain this\ndefault_environment: prod\nenvironments:\n  prod:\n    connections:\n      generic:\n        - name: unrelated\n          value: ${SECRET}\n      bruin:\n        - name: existing\n          api_token: old-token\ncloud:\n  default_team: old-team\n")
	require.NoError(t, afero.WriteFile(files, "/repo/.bruin.yml", original, 0o644))
	ref := CloudConnectionRef{Environment: "prod", Connection: BruinCloudConnection{ConnectionMetadata: ConnectionMetadata{Name: "existing"}, APIToken: "new-token", APIURL: "https://cloud.getbruin.com/api/v1"}}
	require.NoError(t, SaveCloudConnection(files, "/repo/.bruin.yml", original, ref, "acme"))
	data, err := afero.ReadFile(files, "/repo/.bruin.yml")
	require.NoError(t, err)
	assert.Contains(t, string(data), "# retain this")
	assert.Contains(t, string(data), "${SECRET}")
	assert.NotContains(t, string(data), "old-token")
	loaded, err := LoadFromFileOrEnv(files, "/repo/.bruin.yml")
	require.NoError(t, err)
	selected, err := loaded.ResolveCloudConnection("")
	require.NoError(t, err)
	assert.Equal(t, "new-token", selected.Connection.APIToken)
	assert.Equal(t, "acme", loaded.GetDefaultTeam())
	assert.Contains(t, string(data), "cloud:\n    default_team: acme\n")
	assert.NotContains(t, string(data), "    connection:")
	assert.NotContains(t, string(data), "    environment:")
	info, err := files.Stat("/repo/.bruin.yml")
	require.NoError(t, err)
	assert.EqualValues(t, 0o600, info.Mode().Perm())
	require.ErrorContains(t, SaveCloudConnection(files, "/repo/.bruin.yml", original, ref, "acme"), "changed")
}

func TestResolveCloudConnection(t *testing.T) {
	t.Parallel()
	cm := Config{Environments: map[string]Environment{
		"dev":  {Connections: &Connections{BruinCloud: []BruinCloudConnection{{ConnectionMetadata: ConnectionMetadata{Name: "one"}, APIToken: "read"}}}},
		"prod": {Connections: &Connections{BruinCloud: []BruinCloudConnection{{ConnectionMetadata: ConnectionMetadata{Name: "two"}, APIToken: "write"}}}},
	}}
	_, err := cm.ResolveCloudConnection("")
	require.EqualError(t, err, `no Bruin Cloud connection in environment ""; use --environment with one of: dev, prod`)
	_, err = cm.ResolveCloudConnection("staging")
	require.EqualError(t, err, `no Bruin Cloud connection in environment "staging"; use --environment with one of: dev, prod`)
	ref, err := cm.ResolveCloudConnection("prod")
	require.NoError(t, err)
	assert.Equal(t, "write", ref.Connection.APIToken)
	cm.DefaultEnvironmentName = "dev"
	ref, err = cm.ResolveCloudConnection("")
	require.NoError(t, err)
	assert.Equal(t, "read", ref.Connection.APIToken)
	cm.Environments["dev"].Connections.BruinCloud = append(cm.Environments["dev"].Connections.BruinCloud, BruinCloudConnection{ConnectionMetadata: ConnectionMetadata{Name: "three"}, APIToken: "other"})
	_, err = cm.ResolveCloudConnection("")
	require.ErrorContains(t, err, `multiple Bruin Cloud connections found in environment "dev"`)
	delete(cm.Environments, "dev")
	ref, err = cm.ResolveCloudConnection("dev")
	require.NoError(t, err)
	assert.Equal(t, "write", ref.Connection.APIToken)
	cm.Environments["prod"].Connections.BruinCloud[0].APIToken = ""
	_, err = cm.ResolveCloudConnection("")
	require.ErrorContains(t, err, "no API token")
}

func TestRemoveCloudConnectionKeepsTeamForAliasedLogins(t *testing.T) {
	t.Parallel()
	for name, prod := range map[string]string{
		"alias":     "    connections: *shared\n",
		"merge key": "    connections:\n      <<: *shared\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := afero.NewMemMapFs()
			original := []byte("x-shared: &shared\n  bruin:\n    - name: cloud\n      api_token: prod-token\nenvironments:\n  default:\n    connections:\n      bruin:\n        - name: cloud\n          api_token: default-token\n  prod:\n" + prod + "cloud:\n  default_team: acme\n")
			require.NoError(t, afero.WriteFile(files, "/repo/.bruin.yml", original, 0o600))
			ref := CloudConnectionRef{Environment: "default", Connection: BruinCloudConnection{ConnectionMetadata: ConnectionMetadata{Name: "cloud"}}}
			require.NoError(t, RemoveCloudConnection(files, "/repo/.bruin.yml", original, ref))
			data, err := afero.ReadFile(files, "/repo/.bruin.yml")
			require.NoError(t, err)
			assert.Contains(t, string(data), "default_team: acme")
			assert.NotContains(t, string(data), "default-token")
		})
	}
}
