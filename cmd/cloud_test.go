package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/fatih/color"
	"github.com/google/shlex"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func TestResolveAPIKey_FlagPriority(t *testing.T) {
	t.Setenv("BRUIN_CLOUD_API_KEY", "env-key")

	app := &cli.Command{
		Name: "test",
		Flags: []cli.Flag{
			apiKeyFlag(),
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			key, err := resolveAPIKey(ctx, c)
			require.NoError(t, err)
			assert.Equal(t, "flag-key", key)
			return nil
		},
	}

	err := app.Run(t.Context(), []string{"test", "--api-key", "flag-key"})
	require.NoError(t, err)
}

func TestResolveAPIKey_EnvVarFallback(t *testing.T) {
	t.Setenv("BRUIN_CLOUD_API_KEY", "env-key")

	app := &cli.Command{
		Name: "test",
		Flags: []cli.Flag{
			apiKeyFlag(),
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			key, err := resolveAPIKey(ctx, c)
			require.NoError(t, err)
			assert.Equal(t, "env-key", key)
			return nil
		},
	}

	err := app.Run(t.Context(), []string{"test"})
	require.NoError(t, err)
}

func TestResolveAPIKey_NoKeyError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("BRUIN_CLOUD_API_KEY", "")

	// Run from a temp directory so resolveAPIKey can't find a .bruin.yml in the repo.
	t.Chdir(t.TempDir())

	app := &cli.Command{
		Name: "test",
		Flags: []cli.Flag{
			apiKeyFlag(),
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			_, err := resolveAPIKey(ctx, c)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "API key is required")
			return nil
		},
	}

	err := app.Run(t.Context(), []string{"test"})
	require.NoError(t, err)
}

func TestResolveProjectID_UsesExplicitProject(t *testing.T) {
	t.Parallel()

	called := false
	projectID, err := resolveProjectID("project-123", func() ([]bruincloud.Project, error) {
		called = true
		return nil, nil
	})

	require.NoError(t, err)
	assert.Equal(t, "project-123", projectID)
	assert.False(t, called)
}

func TestResolveProjectID_UsesSingleAccessibleProject(t *testing.T) {
	t.Parallel()

	projectID, err := resolveProjectID("", func() ([]bruincloud.Project, error) {
		return []bruincloud.Project{{ID: "project-123", Name: "only-project"}}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, "project-123", projectID)
}

func TestResolveProjectID_NoProjects(t *testing.T) {
	t.Parallel()

	_, err := resolveProjectID("", func() ([]bruincloud.Project, error) {
		return []bruincloud.Project{}, nil
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no Bruin Cloud projects found")
}

func TestResolveProjectID_MultipleProjects(t *testing.T) {
	t.Parallel()

	_, err := resolveProjectID("", func() ([]bruincloud.Project, error) {
		return []bruincloud.Project{
			{ID: "project-1", Name: "first"},
			{ID: "project-2", Name: "second"},
		}, nil
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "--project-id is required")
}

func TestResolveProjectID_ListProjectsError(t *testing.T) {
	t.Parallel()

	_, err := resolveProjectID("", func() ([]bruincloud.Project, error) {
		return nil, errors.New("boom")
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to list projects")
	assert.Contains(t, err.Error(), "boom")
}

const configWithDefaultTeamYML = `default_environment: default
cloud:
    default_team: acme-corp
environments:
    default:
        connections: {}
`

const configWithoutCloudYML = `default_environment: default
environments:
    default:
        connections: {}
`

// writeTempConfigRepo creates a temporary git repo (a bare .git dir is enough
// for repo detection) holding the given .bruin.yml, and returns its path. Pass
// an empty yaml to omit the config file entirely.
func writeTempConfigRepo(t *testing.T, bruinYML string) string {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, ".git"), 0o755))
	if bruinYML != "" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".bruin.yml"), []byte(bruinYML), 0o644))
	}
	return dir
}

// resolveTeamInDir runs resolveTeam inside dir with the given extra args (e.g.
// "--team", "x"), so precedence can be exercised against a real config on disk.
func resolveTeamInDir(t *testing.T, dir string, args ...string) string {
	t.Helper()
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Chdir(dir)

	var got string
	app := &cli.Command{
		Name:  "test",
		Flags: []cli.Flag{teamFlag()},
		Action: func(ctx context.Context, c *cli.Command) error {
			got = resolveTeam(c)
			return nil
		},
	}
	require.NoError(t, app.Run(t.Context(), append([]string{"test"}, args...)))
	return got
}

func TestResolveTeam_FlagWins(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, configWithDefaultTeamYML)
	assert.Equal(t, "flag-team", resolveTeamInDir(t, dir, "--team", "flag-team"))
}

func TestResolveTeam_DefaultFromConfig(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, configWithDefaultTeamYML)
	assert.Equal(t, "acme-corp", resolveTeamInDir(t, dir))
}

func TestResolveTeam_EmptyFlagFallsToDefault(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, configWithDefaultTeamYML)
	assert.Equal(t, "acme-corp", resolveTeamInDir(t, dir, "--team", ""))
}

func TestResolveTeam_NoneWhenUnset(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, configWithoutCloudYML)
	assert.Empty(t, resolveTeamInDir(t, dir))
}

func TestCloudConfigTeam_RoundTrip(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	// No token available, so set-team's best-effort validation stays offline.
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	dir := writeTempConfigRepo(t, configWithoutCloudYML)
	t.Chdir(dir)
	configPath := filepath.Join(dir, ".bruin.yml")

	setCmd := cloudConfigSetTeam()
	require.NoError(t, setCmd.Run(t.Context(), []string{"set-team", "acme-corp"}))

	cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), configPath)
	require.NoError(t, err)
	assert.Equal(t, "acme-corp", cm.GetDefaultTeam())

	unsetCmd := cloudConfigUnsetTeam()
	require.NoError(t, unsetCmd.Run(t.Context(), []string{"unset-team"}))

	cm, err = config.LoadFromFileOrEnv(afero.NewOsFs(), configPath)
	require.NoError(t, err)
	assert.Empty(t, cm.GetDefaultTeam())
}

func TestCloudConfigSetTeam_DoesNotClobberFileWhenEnvConfigSet(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	// A config injected via BRUIN_CONFIG_FILE_CONTENT (as CI does) must not be
	// persisted back over the on-disk .bruin.yml, which would drop any
	// environments/connections absent from the env-provided config.
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "default_environment: default\nenvironments:\n  default:\n    connections: {}\n")

	onDisk := `default_environment: default
environments:
    default:
        connections:
            bruin:
                - name: cloud
                  api_token: on-disk-token
`
	dir := writeTempConfigRepo(t, onDisk)
	t.Chdir(dir)
	configPath := filepath.Join(dir, ".bruin.yml")

	setCmd := cloudConfigSetTeam()
	require.NoError(t, setCmd.Run(t.Context(), []string{"set-team", "acme-corp"}))

	// Read the file back directly (ignoring the env var): the on-disk connection
	// must survive and the default team must be written.
	cm, err := config.LoadOrCreateWithoutPathAbsolutization(afero.NewOsFs(), configPath)
	require.NoError(t, err)
	assert.Equal(t, "acme-corp", cm.GetDefaultTeam())
	require.NotNil(t, cm.Environments["default"].Connections)
	require.Len(t, cm.Environments["default"].Connections.BruinCloud, 1)
	assert.Equal(t, "on-disk-token", cm.Environments["default"].Connections.BruinCloud[0].APIToken)
}

// runCloudProjectsListCapturingTeam runs the full "cloud projects list" command
// against a stub server and returns the X-Bruin-Team header it received (and
// whether the header was present at all).
func runCloudProjectsListCapturingTeam(t *testing.T, bruinYML string, args ...string) (string, bool) {
	t.Helper()
	return runCloudProjectsListCapturingTeamWithKey(t, "test-key", bruinYML, args...)
}

// runCloudProjectsListCapturingTeamWithKey is runCloudProjectsListCapturingTeam
// with BRUIN_CLOUD_API_KEY set to apiKey; pass "" to authenticate with the
// repository's bruin connection instead.
func runCloudProjectsListCapturingTeamWithKey(t *testing.T, apiKey, bruinYML string, args ...string) (string, bool) {
	t.Helper()

	var gotTeam string
	var present bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTeam = r.Header.Get("X-Bruin-Team")
		_, present = r.Header["X-Bruin-Team"]
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", apiKey)
	t.Setenv("BRUIN_CLOUD_TEAM", "")

	dir := writeTempConfigRepo(t, bruinYML)
	t.Chdir(dir)

	isDebug := false
	cmd := Cloud(&isDebug)
	require.NoError(t, cmd.Run(t.Context(), append([]string{"cloud", "projects", "list"}, args...)))
	return gotTeam, present
}

func TestCloudCommand_SendsDefaultTeamHeader(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	gotTeam, present := runCloudProjectsListCapturingTeam(t, configWithDefaultTeamYML)
	assert.True(t, present, "X-Bruin-Team header should be sent when a default team is set")
	assert.Equal(t, "acme-corp", gotTeam)
}

func TestCloudCommand_FlagOverridesDefaultTeamHeader(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	gotTeam, present := runCloudProjectsListCapturingTeam(t, configWithDefaultTeamYML, "--team", "override-team")
	assert.True(t, present)
	assert.Equal(t, "override-team", gotTeam)
}

func TestCloudCommand_NoTeamHeaderWhenUnset(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	_, present := runCloudProjectsListCapturingTeam(t, configWithoutCloudYML)
	assert.False(t, present, "no X-Bruin-Team header should be sent when neither --team nor a default is set")
}

const configWithConnectionTeamYML = `default_environment: default
cloud:
    default_team: acme-corp
environments:
    default:
        connections:
            bruin:
                - name: cloud
                  api_token: repo-token
                  team: conn-team
`

func TestCloudCommand_ConnectionTeamBeatsDefaultTeam(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	gotTeam, present := runCloudProjectsListCapturingTeamWithKey(t, "", configWithConnectionTeamYML)
	assert.True(t, present)
	assert.Equal(t, "conn-team", gotTeam)
}

func TestCloudCommand_FlagBeatsConnectionTeam(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	gotTeam, present := runCloudProjectsListCapturingTeamWithKey(t, "", configWithConnectionTeamYML, "--team", "override-team")
	assert.True(t, present)
	assert.Equal(t, "override-team", gotTeam)
}

func TestCloudCommand_ConnectionWithoutTeamFallsBackToDefaultTeam(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	yml := strings.Replace(configWithConnectionTeamYML, "                  team: conn-team\n", "", 1)
	require.NotContains(t, yml, "conn-team")
	gotTeam, present := runCloudProjectsListCapturingTeamWithKey(t, "", yml)
	assert.True(t, present)
	assert.Equal(t, "acme-corp", gotTeam)
}

func TestCloudCommand_ConnectionTeamIgnoredForExplicitAPIKey(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	// The connection's team belongs to its token; an --api-key/BRUIN_CLOUD_API_KEY token skips it.
	gotTeam, present := runCloudProjectsListCapturingTeam(t, configWithConnectionTeamYML)
	assert.True(t, present)
	assert.Equal(t, "acme-corp", gotTeam)
}

// runCloudPermissionsCapturingToken runs "cloud permissions" from dir against a stub server and returns the token it
// received.
func runCloudPermissionsCapturingToken(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	var gotToken string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotToken = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "")
	t.Chdir(dir)

	isDebug := false
	cmd := Cloud(&isDebug)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), append([]string{"cloud", "permissions", "-o", "json"}, args...))
	return gotToken, err
}

const twoEnvironmentCloudYML = `default_environment: default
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
                  api_token: prod-token
`

func TestCloudCommand_ConfigFileAndEnvironment(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, "default_environment: default\nenvironments:\n    default:\n        connections:\n            bruin:\n                - name: cloud\n                  api_token: repo-token\n")
	other := filepath.Join(t.TempDir(), "elsewhere.yml")
	require.NoError(t, os.WriteFile(other, []byte(twoEnvironmentCloudYML), 0o600))

	for _, tc := range []struct {
		name, envFile string
		args          []string
		want          string
	}{
		{name: "repository file by default", want: "repo-token"},
		{name: "BRUIN_CONFIG_FILE", envFile: other, want: "default-token"},
		{name: "--config-file", args: []string{"--config-file", other}, want: "default-token"},
		{name: "--env picks the environment", envFile: other, args: []string{"--env", "prod"}, want: "prod-token"},
		{name: "--environment picks the environment", args: []string{"--config-file", other, "--environment", "prod"}, want: "prod-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BRUIN_CONFIG_FILE", tc.envFile)
			got, err := runCloudPermissionsCapturingToken(t, dir, tc.args...)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCloudCommand_MissingExplicitConfigFileFails(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	dir := writeTempConfigRepo(t, "")
	t.Setenv("BRUIN_CONFIG_FILE", filepath.Join(dir, "missing.yml"))
	_, err := runCloudPermissionsCapturingToken(t, dir)
	require.Error(t, err)
}

func TestCloudConfigSetTeam_WritesTheConfigFile(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "")
	dir := writeTempConfigRepo(t, configWithoutCloudYML)
	t.Chdir(dir)
	other := filepath.Join(t.TempDir(), "elsewhere.yml")
	require.NoError(t, os.WriteFile(other, []byte(configWithoutCloudYML), 0o600))
	t.Setenv("BRUIN_CONFIG_FILE", other)

	isDebug := false
	require.NoError(t, Cloud(&isDebug).Run(t.Context(), []string{"cloud", "config", "set-team", "acme-corp"}))

	cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), other)
	require.NoError(t, err)
	assert.Equal(t, "acme-corp", cm.GetDefaultTeam())
	cm, err = config.LoadFromFileOrEnv(afero.NewOsFs(), filepath.Join(dir, ".bruin.yml"))
	require.NoError(t, err)
	assert.Empty(t, cm.GetDefaultTeam(), "the repository file is left alone")
}

func TestCloudConfigGetTeam_AfterUnsetTeamOnAMissingFile(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	t.Setenv("BRUIN_CONFIG_FILE", "")
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "")
	dir := writeTempConfigRepo(t, "")
	t.Chdir(dir)

	isDebug := false
	require.NoError(t, Cloud(&isDebug).Run(t.Context(), []string{"cloud", "config", "unset-team"}))
	out, err := captureStdout(t, func() error {
		return Cloud(&isDebug).Run(t.Context(), []string{"cloud", "config", "get-team"})
	})
	require.NoError(t, err)
	assert.Equal(t, "none\n", out)
}

func TestCloudConfigGetTeam_ExpandsPlaceholders(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	t.Setenv("BRUIN_CONFIG_FILE", "")
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "")
	t.Setenv("BRUIN_TEAM", "acme-corp")
	dir := writeTempConfigRepo(t, "cloud:\n    default_team: ${BRUIN_TEAM}\n")
	t.Chdir(dir)

	isDebug := false
	out, err := captureStdout(t, func() error {
		return Cloud(&isDebug).Run(t.Context(), []string{"cloud", "config", "get-team"})
	})
	require.NoError(t, err)
	assert.Equal(t, "acme-corp\n", out)
}

func TestCloudConfigTeam_MissingExplicitConfigFileFails(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_API_KEY", "")
	t.Setenv("BRUIN_CONFIG_FILE_CONTENT", "")
	dir := writeTempConfigRepo(t, configWithDefaultTeamYML)
	t.Chdir(dir)
	missing := filepath.Join(t.TempDir(), "missing.yml")
	t.Setenv("BRUIN_CONFIG_FILE", missing)

	for _, args := range [][]string{{"get-team"}, {"set-team", "acme-corp"}, {"unset-team"}} {
		isDebug := false
		cmd := Cloud(&isDebug)
		cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
		_, err := captureStdout(t, func() error {
			return cmd.Run(t.Context(), append([]string{"cloud", "config"}, args...))
		})
		require.Error(t, err, args)
		assert.NoFileExists(t, missing, args)
	}
}

//nolint:paralleltest // it replaces PATH.
func TestCloudQueryAPIKey_ReadsTheTokenFromTheVault(t *testing.T) {
	fakeOnePasswordCLI(t, `echo '{"id":"i","vault":{"id":"v"},"fields":[{"label":"api_token","value":"vault-token"}]}'`)
	t.Setenv("BRUIN_CLOUD_BASE_URL", "")
	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte(`default_environment: default
environments:
    default:
        connections:
            bruin:
                - name: cloud
                  team: acme
                  bruin_external_vault: op://Private/bruin-cloud
`), 0o600))
	cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), path)
	require.NoError(t, err)

	app := &cli.Command{
		Name:  "query",
		Flags: []cli.Flag{&cli.StringFlag{Name: "cloud-api-key"}, &cli.StringFlag{Name: "environment"}},
		Action: func(ctx context.Context, c *cli.Command) error {
			token, team, err := cloudQueryAPIKey(ctx, c, cm)
			require.NoError(t, err)
			assert.Equal(t, "vault-token", token)
			assert.Equal(t, "acme", team)
			return nil
		},
	}
	require.NoError(t, app.Run(t.Context(), []string{"query"}))
}

func TestAPIErrorHint(t *testing.T) {
	t.Parallel()

	assert.Contains(t, apiErrorHint(&bruincloud.APIError{Code: "team_required", StatusCode: 409}), "set-team")
	assert.Contains(t, apiErrorHint(&bruincloud.APIError{Code: "team_not_in_scope", StatusCode: 403}), "unset-team")
	assert.Contains(t, apiErrorHint(&bruincloud.APIError{Code: "reconnect_required", StatusCode: 409}), "--git-token")
	assert.Contains(t, apiErrorHint(&bruincloud.APIError{Code: "repo_not_accessible", StatusCode: 422}), "GitHub App")
	assert.Empty(t, apiErrorHint(&bruincloud.APIError{Code: "something_else", StatusCode: 400}))
	assert.Empty(t, apiErrorHint(errors.New("plain error")))
}

func TestCloudCommand_Help(t *testing.T) {
	t.Parallel()
	isDebug := false
	cmd := Cloud(&isDebug)
	require.NotNil(t, cmd)
	assert.Equal(t, "cloud", cmd.Name)
	assert.Len(t, cmd.Commands, 27)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "login")
	assert.Contains(t, subNames, "logout")
	assert.Contains(t, subNames, "auth")
	assert.Contains(t, subNames, "act-as")
	assert.Contains(t, subNames, "permissions")
	assert.Contains(t, subNames, "teams")
	assert.Contains(t, subNames, "cost")
	assert.Contains(t, subNames, "queries")
	assert.Contains(t, subNames, "data-apps")
	assert.Contains(t, subNames, "projects")
	assert.Contains(t, subNames, "pipelines")
	assert.Contains(t, subNames, "runs")
	assert.Contains(t, subNames, "backfills")
	assert.Contains(t, subNames, "assets")
	assert.Contains(t, subNames, "instances")
	assert.Contains(t, subNames, "glossary")
	assert.Contains(t, subNames, "agents")
	assert.Contains(t, subNames, "connections")
	assert.Contains(t, subNames, "connection-sets")
	assert.Contains(t, subNames, "dashboards")
	assert.Contains(t, subNames, "notification-rules")
	assert.Contains(t, subNames, "semantic-layers")
	assert.Contains(t, subNames, "scheduled-agents")
	assert.Contains(t, subNames, "skills")
	assert.Contains(t, subNames, "audit-logs")
	assert.Contains(t, subNames, "config")
}

func TestCloudTeamsCommand_Subcommands(t *testing.T) {
	t.Parallel()
	cmd := CloudTeams()
	require.NotNil(t, cmd)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Equal(t, []string{"list", "roles", "members", "groups"}, subNames)
}

func TestCloudSkillsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudSkills()
	require.NotNil(t, cmd)
	assert.Equal(t, "skills", cmd.Name)
	require.Len(t, cmd.Commands, 5)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "list")
	assert.Contains(t, subNames, "create")
	assert.Contains(t, subNames, "update")
	assert.Contains(t, subNames, "delete")
	assert.Contains(t, subNames, "set-agents")
}

func TestCloudConnectionSetsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudConnectionSets()
	require.NotNil(t, cmd)
	assert.Equal(t, "connection-sets", cmd.Name)
	require.Len(t, cmd.Commands, 6)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "list")
	assert.Contains(t, subNames, "get")
	assert.Contains(t, subNames, "create")
	assert.Contains(t, subNames, "update")
	assert.Contains(t, subNames, "delete")
	assert.Contains(t, subNames, "cost-limit")
}

func TestCloudLeafCommandsHaveTeamFlag(t *testing.T) {
	t.Parallel()
	isDebug := false

	checked := 0
	var walk func(*cli.Command)
	walk = func(c *cli.Command) {
		for _, sub := range c.Commands {
			// "cloud config" manages the default team itself and doesn't act on a
			// team, so its commands intentionally omit --team.
			if sub.Name == "config" || sub.Name == "login" || sub.Name == "logout" {
				continue
			}
			// Every runnable command (a leaf, or a parent like "agents
			// connections" that has its own action) must carry --team.
			if sub.Action != nil || len(sub.Commands) == 0 {
				teamFlags := 0
				for _, f := range sub.Flags {
					for _, n := range f.Names() {
						if n == "team" {
							teamFlags++
						}
					}
				}
				assert.Equalf(t, 1, teamFlags, "cloud command %q should have exactly one --team", sub.Name)
				checked++
			}
			if len(sub.Commands) > 0 {
				walk(sub)
			}
		}
	}
	walk(Cloud(&isDebug))

	assert.Positive(t, checked)
}

func TestCloudProjectsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudProjects()
	require.NotNil(t, cmd)
	assert.Equal(t, "projects", cmd.Name)
	require.Len(t, cmd.Commands, 2)
	assert.Equal(t, "list", cmd.Commands[0].Name)
	assert.Equal(t, "create", cmd.Commands[1].Name)
}

func TestResolveGitProvider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		provider string
		repoURL  string
		want     string
		wantErr  bool
	}{
		{name: "github inferred", repoURL: "https://github.com/acme/repo", want: "github"},
		{name: "gitlab inferred with www", repoURL: "https://www.gitlab.com/acme/repo.git", want: "gitlab"},
		{name: "bitbucket inferred", repoURL: "https://bitbucket.org/acme/repo", want: "bitbucket"},
		{name: "explicit wins for self-hosted", provider: "gitlab", repoURL: "https://git.acme.internal/repo", want: "gitlab"},
		{name: "self-hosted without provider", repoURL: "https://git.acme.internal/repo", wantErr: true},
		{name: "unknown provider", provider: "gitea", repoURL: "https://github.com/acme/repo", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := resolveGitProvider(tt.provider, tt.repoURL)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCloudProjectsCreate_SendsRequest(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	var gotMethod, gotPath string
	var gotBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"01jabc","name":"analytics","repo_url":"https://github.com/acme/analytics","repo_branch":"main","provider":"github"}`))
	}))
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Setenv("BRUIN_CLOUD_GIT_TOKEN", "ghp_secret")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	cmd := cloudProjectsCreate()
	require.NoError(t, cmd.Run(t.Context(), []string{
		"create", "--api-key", "test-key", "--name", "analytics",
		"--repo-url", "https://github.com/acme/analytics", "--output", "json",
	}))

	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/projects", gotPath)
	assert.Equal(t, map[string]any{
		"name":         "analytics",
		"repo_url":     "https://github.com/acme/analytics",
		"repo_branch":  "main",
		"git_token":    "ghp_secret",
		"provider":     "github",
		"do_not_parse": false,
	}, gotBody)
}

func TestCloudProjectsCreate_GithubAppWithoutToken(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	var gotBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"01jabc","name":"analytics","repo_url":"https://github.com/acme/analytics.git","repo_branch":"develop","provider":"github"}`))
	}))
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Setenv("BRUIN_CLOUD_GIT_TOKEN", "")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	cmd := cloudProjectsCreate()
	require.NoError(t, cmd.Run(t.Context(), []string{
		"create", "--api-key", "test-key", "--name", "analytics",
		"--repo-url", "acme/analytics", "--output", "json",
	}))

	assert.Equal(t, map[string]any{
		"name":         "analytics",
		"repo_url":     "acme/analytics",
		"do_not_parse": false,
	}, gotBody)
}

func TestCreateProjectInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		repoURL  string
		branch   string
		token    string
		provider string
		want     bruincloud.CreateProjectInput
		wantErr  bool
	}{
		{name: "github app keeps branch empty", repoURL: "acme/repo", want: bruincloud.CreateProjectInput{RepoURL: "acme/repo"}},
		{name: "github app with branch", repoURL: "git@github.com:acme/repo.git", branch: "dev", provider: "github", want: bruincloud.CreateProjectInput{RepoURL: "git@github.com:acme/repo.git", RepoBranch: "dev"}},
		{name: "github app rejects other providers", repoURL: "https://gitlab.com/acme/repo", provider: "gitlab", wantErr: true},
		{name: "token defaults branch to main", repoURL: "https://gitlab.com/acme/repo", token: "glpat", want: bruincloud.CreateProjectInput{RepoURL: "https://gitlab.com/acme/repo", RepoBranch: "main", GitToken: "glpat", Provider: "gitlab"}},
		{name: "token needs a known provider", repoURL: "https://git.acme.internal/repo", token: "pat", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := createProjectInput("", tt.repoURL, tt.branch, tt.token, tt.provider, false)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCloudPipelinesCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudPipelines()
	require.NotNil(t, cmd)
	assert.Equal(t, "pipelines", cmd.Name)
	require.Len(t, cmd.Commands, 8)
}

func TestCloudRunsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudRuns()
	require.NotNil(t, cmd)
	assert.Equal(t, "runs", cmd.Name)
	require.Len(t, cmd.Commands, 11)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "diagnose")
}

func TestCloudRunsMarkStatusCommand_MarksAssetInstance(t *testing.T) { //nolint:paralleltest // sets process environment
	var markBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/asset-instance-details":
			w.WriteHeader(http.StatusOK)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"asset_instance": map[string]any{
					"asset":    "analytics.orders",
					"step_ids": []string{"step-1"},
				},
			}))
		case "/mark-asset-instances":
			assert.Equal(t, http.MethodPost, r.Method)
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&markBody))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`200`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

	cmd := cloudRunsMarkStatus()
	err := cmd.Run(t.Context(), []string{
		"mark-status",
		"--api-key", "test-key",
		"--project-id", "proj",
		"--pipeline", "pipe",
		"--run-id", "run-1",
		"--asset", "analytics.orders",
		"--status", "success",
	})
	require.NoError(t, err)
	assert.Equal(t, "success", markBody["status"])
	assert.Equal(t, []any{"step-1"}, markBody["asset_instance_ids"])
}

func TestCloudRunsTriggerCommand_OutputsCreatedRunID(t *testing.T) { //nolint:paralleltest // redirects global output
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{
			"message": "Run triggered successfully",
			"project": "proj",
			"pipeline": "pipe",
			"run_id": "run-123"
		}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

	originalStdout := os.Stdout
	originalColorOutput := color.Output
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = writer
	color.Output = writer
	t.Cleanup(func() {
		os.Stdout = originalStdout
		color.Output = originalColorOutput
		_ = reader.Close()
		_ = writer.Close()
	})

	cmd := cloudRunsTrigger()
	err = cmd.Run(t.Context(), []string{
		"trigger",
		"--api-key", "test-key",
		"--project-id", "proj",
		"--pipeline", "pipe",
		"--start-date", "2026-01-01",
		"--end-date", "2026-01-02",
	})
	require.NoError(t, err)
	os.Stdout = originalStdout
	color.Output = originalColorOutput
	require.NoError(t, writer.Close())

	output, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Contains(t, string(output), "Successfully triggered run 'run-123' for pipeline 'pipe' in project 'proj'")
}

func TestCloudAssetsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudAssets()
	require.NotNil(t, cmd)
	assert.Equal(t, "assets", cmd.Name)
	require.Len(t, cmd.Commands, 10)
}

func TestCloudInstancesCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudInstances()
	require.NotNil(t, cmd)
	assert.Equal(t, "instances", cmd.Name)
	require.Len(t, cmd.Commands, 6)
}

func TestCloudGlossaryCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudGlossary()
	require.NotNil(t, cmd)
	assert.Equal(t, "glossary", cmd.Name)
	require.Len(t, cmd.Commands, 2)
}

func TestCloudAgentsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudAgents()
	require.NotNil(t, cmd)
	assert.Equal(t, "agents", cmd.Name)
	require.Len(t, cmd.Commands, 21)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "usage-stats")
	assert.Contains(t, subNames, "delete")
	assert.Contains(t, subNames, "connections")
	assert.Contains(t, subNames, "mcp")
	assert.Contains(t, subNames, "get-memory")
	assert.Contains(t, subNames, "set-memory")
	assert.Contains(t, subNames, "clear-memory")
	assert.Contains(t, subNames, "export-thread")
	assert.Contains(t, subNames, "request-connection")
	assert.Contains(t, subNames, "steer")
	assert.Contains(t, subNames, "stop")
}

// runRequestConnection runs "cloud agents request-connection" against a stub
// server, returning the request path it hit (empty if never called) and the JSON
// body it received.
func runRequestConnection(t *testing.T, args ...string) (path string, body map[string]any, runErr error) {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"status":"ok","message_pair_id":99}`))
	}))
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	isDebug := false
	cmd := Cloud(&isDebug)
	// A cli.Exit from the action would otherwise os.Exit and kill the test binary;
	// neutralize the handler so Run returns the error for us to assert on.
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	runErr = cmd.Run(t.Context(), append([]string{"cloud", "agents", "request-connection"}, args...))
	return path, body, runErr
}

func TestCloudAgentsRequestConnection_UsesEnvIDsAndBody(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	t.Setenv("BRUIN_CLOUD_AGENT_ID", "7")
	t.Setenv("BRUIN_THREAD_ID", "42")

	path, body, err := runRequestConnection(
		t,
		"--reason", "need snowflake",
		"--connection-types", "snowflake", "--connection-types", "postgres",
	)
	require.NoError(t, err)
	// agent + thread come from the run's env, never from the agent's own flags.
	assert.Equal(t, "/agents/7/threads/42/connection-request", path)
	assert.Equal(t, "need snowflake", body["reason"])
	assert.Equal(t, []any{"snowflake", "postgres"}, body["connection_types"])
}

func TestCloudAgentsRequestConnection_RefusesOutsideCloudChat(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	// No thread in the env → nothing to render a card on; the command refuses
	// instead of calling the API.
	t.Setenv("BRUIN_CLOUD_AGENT_ID", "0")
	t.Setenv("BRUIN_THREAD_ID", "0")

	path, _, err := runRequestConnection(t, "--reason", "need snowflake")
	require.Error(t, err)
	assert.Empty(t, path, "the API must not be called without a thread")
}

func TestCloudAgentsRequestConnection_HasNoIDFlagsToOverrideTheRunBinding(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	// The ids come only from the env; there is no --agent-id flag for an agent to
	// pass, so it can't redirect the card to another thread.
	t.Setenv("BRUIN_CLOUD_AGENT_ID", "7")
	t.Setenv("BRUIN_THREAD_ID", "42")

	path, _, err := runRequestConnection(t, "--reason", "x", "--agent-id", "999")
	require.Error(t, err) // unknown flag
	assert.Empty(t, path, "the API must not be called")
}

func runSteer(t *testing.T, handler http.HandlerFunc, args ...string) (string, error) {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	return runCloudCLI(t, append([]string{"agents", "steer"}, args...)...)
}

func setRunEnv(t *testing.T, agentID, threadID string) {
	t.Helper()
	for k, v := range map[string]string{"BRUIN_CLOUD_AGENT_ID": agentID, "BRUIN_THREAD_ID": threadID} {
		t.Setenv(k, v)
		if v == "" {
			require.NoError(t, os.Unsetenv(k))
		}
	}
}

func TestCloudAgentsSteer_ExplicitIDs(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "1", "2")

	var body map[string]any
	out, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/agents/7/threads/42/messages/99/steer", r.URL.Path)
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"abc","message":"focus on EU","status":"accepted","reason":null,"created_at":"2026-10-22T10:00:00+00:00"}`))
	}, "--agent-id", "7", "--thread-id", "42", "--message-id", "99", "--message", "focus on EU", "--steer-id", "abc")

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"message": "focus on EU", "id": "abc"}, body)
	assert.Contains(t, out, "Steered message 99 in thread 42")
}

func TestCloudAgentsSteer_DefaultsToRunningMessageFromEnv(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "7", "42")

	// 150 messages: the running one is on the last page, and an older steerable
	// one on the first page must be ignored.
	messages := make([]bruincloud.AgentMessage, 150)
	for i := range messages {
		messages[i] = bruincloud.AgentMessage{ID: i + 1, Status: "completed"}
	}
	messages[9].Steerable = true
	messages[148].Steerable = true

	var offsets []string
	var steeredPath string
	out, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			assert.Equal(t, "/agents/7/threads/42/messages", r.URL.Path)
			assert.Equal(t, "100", r.URL.Query().Get("limit"))
			offsets = append(offsets, r.URL.Query().Get("offset"))
			offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
			_ = json.NewEncoder(w).Encode(map[string]any{"messages": messages[offset:min(offset+100, len(messages))], "total_count": len(messages)})
			return
		}
		steeredPath = r.URL.Path
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"abc","status":"accepted"}`))
	}, "--message", "focus on EU", "--output", "json")

	require.NoError(t, err)
	assert.Equal(t, []string{"", "50"}, offsets)
	assert.Equal(t, "/agents/7/threads/42/messages/149/steer", steeredPath)

	var resp struct {
		MessageID int                   `json:"message_id"`
		Steer     bruincloud.AgentSteer `json:"steer"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &resp))
	assert.Equal(t, 149, resp.MessageID)
	assert.Equal(t, "abc", resp.Steer.ID)
}

func TestCloudAgentsSteer_NoRunningMessage(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "7", "42")

	steered := false
	out, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			steered = true
		}
		_, _ = w.Write([]byte(`{"messages":[{"id":1,"status":"completed","steerable":false}]}`))
	}, "--message", "focus on EU")

	require.Error(t, err)
	assert.False(t, steered)
	assert.Contains(t, out, "thread 42 has no running message to steer")
	assert.Contains(t, out, "bruin cloud agents send --agent-id 7 --thread-id 42")
}

func TestCloudAgentsSteer_ConflictPointsToSend(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "", "")

	out, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"message":"This message is not running or its agent cannot be steered; send a new message instead","error":"not_steerable"}`))
	}, "--agent-id", "7", "--thread-id", "42", "--message-id", "99", "--message", "focus on EU", "--output", "json")

	require.Error(t, err)
	var resp map[string]string
	require.NoError(t, json.Unmarshal([]byte(out), &resp))
	assert.Contains(t, resp["error"], "not running or its agent cannot be steered")
	assert.Contains(t, resp["error"], "bruin cloud agents send --agent-id 7 --thread-id 42")
}

func TestCloudAgentsSteer_OtherErrorsHaveNoSendHint(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "7", "42")

	out, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message":"Message not found","error":"not_found"}`))
	}, "--message-id", "99", "--message", "focus on EU")

	require.Error(t, err)
	assert.Contains(t, out, "Message not found")
	assert.NotContains(t, out, "agents send")
}

func TestCloudAgentsSteer_RejectsNonPositiveMessageID(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "7", "42")

	called := false
	_, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	}, "--message-id", "0", "--message", "focus on EU")

	require.Error(t, err)
	assert.False(t, called)
}

func TestCloudAgentsSteer_RequiresAgentAndThread(t *testing.T) { //nolint:paralleltest // uses t.Chdir/t.Setenv
	setRunEnv(t, "", "")

	called := false
	_, err := runSteer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	}, "--message", "focus on EU")

	require.Error(t, err)
	assert.False(t, called, "the API must not be called without an agent and thread")
}

func runStop(t *testing.T, handler http.HandlerFunc, args ...string) (string, error) {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	return runCloudCLI(t, append([]string{"agents", "stop"}, args...)...)
}

//nolint:paralleltest
func TestCloudAgentsStop_ExplicitIDs(t *testing.T) {
	for _, status := range []string{"silenced", "completed", "failed"} {
		t.Run(status, func(t *testing.T) {
			setRunEnv(t, "1", "2")
			out, err := runStop(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/agents/7/threads/42/messages/99/stop", r.URL.Path)
				assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"thread_id": 42, "message_pair_id": 99, "status": status})
			}, "--agent-id", "7", "--thread-id", "42", "--message-id", "99")

			require.NoError(t, err)
			assert.Contains(t, out, "Stop request accepted for message 99 in thread 42 (status: "+status+")")
		})
	}
}

//nolint:paralleltest
func TestCloudAgentsStop_DefaultsToActiveMessageFromEnv(t *testing.T) {
	for _, tc := range []struct {
		name         string
		messageCount int
		messageID    int
		status       string
		offsets      []string
	}{
		{name: "pending", messageCount: 3, messageID: 2, status: "pending", offsets: []string{""}},
		{name: "processing on last page", messageCount: 250, messageID: 249, status: "processing", offsets: []string{"", "150"}},
		{name: "processing on middle page", messageCount: 250, messageID: 149, status: "processing", offsets: []string{"", "150", "50"}},
		{name: "pending on first page", messageCount: 250, messageID: 49, status: "pending", offsets: []string{"", "150", "50"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRunEnv(t, "7", "42")
			messages := make([]bruincloud.AgentMessage, tc.messageCount)
			for i := range messages {
				messages[i] = bruincloud.AgentMessage{ID: i + 1, Status: "completed"}
			}
			messages[0].Status = "processing"
			messages[tc.messageID-1].Status = tc.status
			messages[len(messages)-1].Steerable = true

			var offsets []string
			var stoppedPath string
			out, err := runStop(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					assert.Equal(t, "/agents/7/threads/42/messages", r.URL.Path)
					assert.Equal(t, "100", r.URL.Query().Get("limit"))
					offsets = append(offsets, r.URL.Query().Get("offset"))
					offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
					_ = json.NewEncoder(w).Encode(map[string]any{"messages": messages[offset:min(offset+100, len(messages))], "total_count": len(messages)})
					return
				}
				assert.Equal(t, http.MethodPost, r.Method)
				stoppedPath = r.URL.Path
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"thread_id": 42, "message_pair_id": tc.messageID, "status": "silenced"})
			}, "--output", "json")

			require.NoError(t, err)
			assert.Equal(t, tc.offsets, offsets)
			assert.Equal(t, "/agents/7/threads/42/messages/"+strconv.Itoa(tc.messageID)+"/stop", stoppedPath)
			assert.JSONEq(t, `{"agent_id":7,"thread_id":42,"message_id":`+strconv.Itoa(tc.messageID)+`,"status":"silenced"}`, out)
		})
	}
}

func TestCloudAgentsStop_NoActiveMessage(t *testing.T) { //nolint:paralleltest
	setRunEnv(t, "7", "42")
	stopped := false
	out, err := runStop(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			stopped = true
		}
		_, _ = w.Write([]byte(`{"messages":[{"id":1,"status":"completed"},{"id":2,"status":"failed"},{"id":3,"status":"silenced"}]}`))
	}, "--output", "json")

	require.Error(t, err)
	assert.False(t, stopped)
	var resp map[string]string
	require.NoError(t, json.Unmarshal([]byte(out), &resp))
	assert.Contains(t, resp["error"], "thread 42 has no pending or processing message to stop")
}

//nolint:paralleltest
func TestCloudAgentsStop_APIErrors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		statusCode int
		message    string
		lastPage   bool
	}{
		{name: "stop", args: []string{"--message-id", "99"}, statusCode: http.StatusNotFound, message: "Message not found"},
		{name: "list", statusCode: http.StatusForbidden, message: "Missing permission"},
		{name: "last page", statusCode: http.StatusForbidden, message: "Missing permission", lastPage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRunEnv(t, "7", "42")
			calls := 0
			out, err := runStop(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				if len(tc.args) == 0 {
					assert.Equal(t, http.MethodGet, r.Method)
				}
				if tc.lastPage && calls == 1 {
					_, _ = w.Write([]byte(`{"messages":[],"total_count":150}`))
					return
				}
				w.WriteHeader(tc.statusCode)
				_ = json.NewEncoder(w).Encode(map[string]any{"message": tc.message})
			}, append(tc.args, "--output", "json")...)

			require.Error(t, err)
			var resp map[string]string
			require.NoError(t, json.Unmarshal([]byte(out), &resp))
			assert.Contains(t, resp["error"], tc.message)
			if tc.lastPage {
				assert.Equal(t, 2, calls)
			} else {
				assert.Equal(t, 1, calls)
			}
		})
	}
}

//nolint:paralleltest
func TestCloudAgentsStop_InvalidIDs(t *testing.T) {
	for _, tc := range []struct {
		name     string
		agentID  string
		threadID string
		args     []string
	}{
		{name: "missing IDs"},
		{name: "missing thread", agentID: "7"},
		{name: "negative agent", agentID: "-1", threadID: "42"},
		{name: "zero thread", agentID: "7", threadID: "0"},
		{name: "zero message", agentID: "7", threadID: "42", args: []string{"--message-id", "0"}},
		{name: "negative message", agentID: "7", threadID: "42", args: []string{"--message-id", "-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRunEnv(t, tc.agentID, tc.threadID)
			called := false
			_, err := runStop(t, func(w http.ResponseWriter, r *http.Request) {
				called = true
			}, tc.args...)

			require.Error(t, err)
			assert.False(t, called)
		})
	}
}

func TestCloudAgentsThreadsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := cloudAgentsThreads()
	require.NotNil(t, cmd)
	assert.Equal(t, "threads", cmd.Name)
	// The bare command still lists (default Action); management verbs are subcommands.
	require.NotNil(t, cmd.Action)
	require.Len(t, cmd.Commands, 4)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "rename")
	assert.Contains(t, subNames, "archive")
	assert.Contains(t, subNames, "unarchive")
	assert.Contains(t, subNames, "delete")
}

func TestCloudDashboardsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudDashboards()
	require.NotNil(t, cmd)
	assert.Equal(t, "dashboards", cmd.Name)
	require.Len(t, cmd.Commands, 12)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "list")
	assert.Contains(t, subNames, "get")
	assert.Contains(t, subNames, "versions")
	assert.Contains(t, subNames, "version")
	assert.Contains(t, subNames, "create")
	assert.Contains(t, subNames, "update")
	assert.Contains(t, subNames, "publish")
	assert.Contains(t, subNames, "delete")
	assert.Contains(t, subNames, "folders")
	assert.Contains(t, subNames, "notes")
	assert.Contains(t, subNames, "apply-filters")
}

func TestCloudDashboardsApplyFilters(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	const parameters = `{"period":{"start":"2026-10-19","end":"2026-10-23"},"regions":[],"limit":5,"active":true,"country":"TR"}`
	t.Setenv("BRUIN_THREAD_ID", "")
	t.Setenv("BRUIN_CLOUD_TEAM", "")

	for _, tc := range []struct {
		name       string
		parameters string
		args       []string
		status     int
		wantError  bool
	}{
		{name: "applies filters", parameters: parameters, status: http.StatusOK},
		{name: "forbidden", parameters: parameters, status: http.StatusForbidden, wantError: true},
		{name: "invalid filter", parameters: parameters, status: http.StatusUnprocessableEntity, wantError: true},
		{name: "zero dashboard", parameters: parameters, args: []string{"--dashboard-id", "0"}, wantError: true},
		{name: "negative dashboard", parameters: parameters, args: []string{"--dashboard-id", "-1"}, wantError: true},
		{name: "null", parameters: "null", wantError: true},
		{name: "empty object", parameters: "{}", wantError: true},
		{name: "array", parameters: "[]", wantError: true},
		{name: "malformed JSON", parameters: "{", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/dashboards/42/filters", r.URL.Path)
				assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
				var body map[string]any
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				expected := `{"parameters":` + parameters + `}`
				encoded, err := json.Marshal(body)
				assert.NoError(t, err)
				assert.JSONEq(t, expected, string(encoded))
				w.WriteHeader(tc.status)
				if tc.status == http.StatusOK {
					_, _ = w.Write([]byte(`{"parameters":` + parameters + `}`))
				} else {
					_, _ = w.Write([]byte(`{"message":"Cannot apply filters"}`))
				}
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			command := CloudDashboards()
			command.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			args := []string{"dashboards", "apply-filters", "--api-key", "test-key", "--dashboard-id", "42", "--parameters", tc.parameters, "--output", "json"}
			err := runCLI(t.Context(), command, append(args, tc.args...))
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.status != 0, called)
		})
	}
}

func TestCloudDashboardsApplyFilters_ReportsIgnoredFilters(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	t.Setenv("BRUIN_THREAD_ID", "")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Contains(t, string(body), `"limit":9007199254740993`)
		_, _ = w.Write([]byte(`{"parameters":{"period":"2026-10-23"}}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

	args := []string{"dashboards", "apply-filters", "--api-key", "test-key", "--dashboard-id", "42", "--parameters", `{"period":"2026-10-23","regoins":["Europe"],"limit":9007199254740993}`}
	out, err := runCloudCLI(t, append(args, "--output", "json")...)
	require.NoError(t, err)
	assert.JSONEq(t, `{"parameters":{"period":"2026-10-23"},"ignored":["limit","regoins"]}`, out)

	out, err = runCloudCLI(t, args...)
	require.NoError(t, err)
	assert.Contains(t, out, "Ignored filters not declared on the dashboard: limit, regoins")
}

func TestCloudSemanticLayersCreateUpdate(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	t.Setenv("BRUIN_THREAD_ID", "")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	yamlFile := filepath.Join(t.TempDir(), "model.yaml")
	require.NoError(t, os.WriteFile(yamlFile, []byte("source:\n  table: raw.sales\n"), 0o600))
	missingFile := filepath.Join(t.TempDir(), "missing.yaml")

	for _, tc := range []struct {
		name       string
		args       []string
		wantMethod string
		wantPath   string
		wantBody   string
		wantError  bool
	}{
		{
			name:       "create with JSON state",
			args:       []string{"create", "--name", "sales", "--state", `{"source":{"table":"raw.sales"}}`},
			wantMethod: http.MethodPost,
			wantPath:   "/semantic-layers",
			wantBody:   `{"name":"sales","state":{"source":{"table":"raw.sales"}}}`,
		},
		{
			name:       "create with YAML file",
			args:       []string{"create", "--name", "sales", "--state-file", yamlFile},
			wantMethod: http.MethodPost,
			wantPath:   "/semantic-layers",
			wantBody:   `{"name":"sales","state":{"source":{"table":"raw.sales"}}}`,
		},
		{
			name:       "update name only omits state",
			args:       []string{"update", "--semantic-layer-id", "3", "--name", "sales_v2"},
			wantMethod: http.MethodPatch,
			wantPath:   "/semantic-layers/3",
			wantBody:   `{"name":"sales_v2"}`,
		},
		{
			name:       "update state only omits name",
			args:       []string{"update", "--semantic-layer-id", "3", "--state-file", yamlFile},
			wantMethod: http.MethodPatch,
			wantPath:   "/semantic-layers/3",
			wantBody:   `{"state":{"source":{"table":"raw.sales"}}}`,
		},
		{name: "both state flags", args: []string{"create", "--name", "sales", "--state", "{}", "--state-file", yamlFile}, wantError: true},
		{name: "unreadable state file", args: []string{"create", "--name", "sales", "--state-file", missingFile}, wantError: true},
		{name: "state not an object", args: []string{"create", "--name", "sales", "--state", "[]"}, wantError: true},
		{name: "update with nothing", args: []string{"update", "--semantic-layer-id", "3"}, wantError: true},
		{name: "update non-positive id", args: []string{"update", "--semantic-layer-id", "0", "--name", "x"}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, tc.wantMethod, r.Method)
				assert.Equal(t, tc.wantPath, r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, tc.wantBody, string(body))
				_, _ = w.Write([]byte(`{"id":3,"name":"sales"}`))
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

			command := CloudSemanticLayers()
			command.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			args := append([]string{"semantic-layers"}, tc.args...)
			err := runCLI(t.Context(), command, append(args, "--api-key", "test-key", "--output", "json"))
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, !tc.wantError, called)
		})
	}
}

// cliRunMu serializes cli.Command.Run: urfave/cli's ensureHelp resets the
// package-level cli.HelpFlag on every run, so concurrent runs race on it.
var cliRunMu sync.Mutex

func runCLI(ctx context.Context, cmd *cli.Command, args []string) error {
	cliRunMu.Lock()
	defer cliRunMu.Unlock()

	return cmd.Run(ctx, args)
}

func TestCloudDashboardsCreate_RejectsNonPositiveAgentID(t *testing.T) {
	t.Parallel()
	// An explicit non-positive --agent-id must fail fast (before any request)
	// rather than being silently dropped into the token-agent fallback. The
	// command signals failure via a non-zero exit code, so capture it through
	// the exit handler instead of Run's return value.
	for _, v := range []string{"0", "-3"} {
		cmd := cloudDashboardsCreate()
		exitCode := 0
		cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
			var ec cli.ExitCoder
			if errors.As(err, &ec) {
				exitCode = ec.ExitCode()
			}
		}
		_ = runCLI(t.Context(), cmd, []string{"create", "--title", "T", "--api-key", "k", "--agent-id", v})
		assert.Equalf(t, 1, exitCode, "agent-id %q should be rejected", v)
	}
}

func TestCloudDashboardsPublish_RejectsNonPositiveDashboardID(t *testing.T) {
	t.Parallel()
	// A non-positive --dashboard-id must fail locally rather than sending a bad
	// request that resolves to a route mismatch.
	for _, v := range []string{"0", "-3"} {
		cmd := cloudDashboardsPublish()
		exitCode := 0
		cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
			var ec cli.ExitCoder
			if errors.As(err, &ec) {
				exitCode = ec.ExitCode()
			}
		}
		_ = runCLI(t.Context(), cmd, []string{"publish", "--api-key", "k", "--dashboard-id", v})
		assert.Equalf(t, 1, exitCode, "dashboard-id %q should be rejected", v)
	}
}

func TestCloudAgentsConnections_RejectsNonPositiveAgentID(t *testing.T) {
	t.Parallel()
	// An explicit non-positive --agent-id must fail locally, not become a bad
	// API request with a generic remote error.
	for _, v := range []string{"0", "-3"} {
		cmd := cloudAgentsConnections()
		exitCode := 0
		cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
			var ec cli.ExitCoder
			if errors.As(err, &ec) {
				exitCode = ec.ExitCode()
			}
		}
		_ = runCLI(t.Context(), cmd, []string{"connections", "--api-key", "k", "--agent-id", v})
		assert.Equalf(t, 1, exitCode, "agent-id %q should be rejected", v)
	}
}

func TestCloudAgentsMcp_RejectsNonPositiveAgentID(t *testing.T) {
	t.Parallel()
	// Each mcp subcommand must reject a non-positive --agent-id locally rather
	// than sending a bad request. Required flags are supplied so parsing reaches
	// the Action guard.
	cases := []struct {
		name string
		cmd  func() *cli.Command
		args []string
	}{
		{"list", cloudAgentsMcpList, []string{"list", "--api-key", "k"}},
		{"set", cloudAgentsMcpSet, []string{"set", "--api-key", "k", "--kind", "linear", "--connection", "c"}},
		{"remove", cloudAgentsMcpRemove, []string{"remove", "--api-key", "k", "--kind", "linear"}},
	}
	for _, tc := range cases {
		for _, v := range []string{"0", "-3"} {
			cmd := tc.cmd()
			exitCode := 0
			cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
				var ec cli.ExitCoder
				if errors.As(err, &ec) {
					exitCode = ec.ExitCode()
				}
			}
			_ = runCLI(t.Context(), cmd, append(tc.args, "--agent-id", v))
			assert.Equalf(t, 1, exitCode, "%s: agent-id %q should be rejected", tc.name, v)
		}
	}
}

func TestCloudAgentsConnectionsAdd_RejectsNonPositiveAgentID(t *testing.T) {
	t.Parallel()
	for _, v := range []string{"0", "-3"} {
		cmd := cloudAgentsConnectionsAdd()
		exitCode := 0
		cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
			var ec cli.ExitCoder
			if errors.As(err, &ec) {
				exitCode = ec.ExitCode()
			}
		}
		_ = runCLI(t.Context(), cmd, []string{"add", "--api-key", "k", "--agent-id", v})
		assert.Equalf(t, 1, exitCode, "agent-id %q should be rejected", v)
	}
}

func TestCloudAgentsConnectionsAdd_RequiresName(t *testing.T) {
	t.Parallel()
	// A positive agent-id but no --name must fail locally before any API call.
	cmd := cloudAgentsConnectionsAdd()
	exitCode := 0
	cmd.ExitErrHandler = func(_ context.Context, _ *cli.Command, err error) {
		var ec cli.ExitCoder
		if errors.As(err, &ec) {
			exitCode = ec.ExitCode()
		}
	}
	_ = runCLI(t.Context(), cmd, []string{"add", "--api-key", "k", "--agent-id", "7"})
	assert.Equal(t, 1, exitCode)
}

func TestCloudScheduledAgentsCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudScheduledAgents()
	require.NotNil(t, cmd)
	assert.Equal(t, "scheduled-agents", cmd.Name)
	require.Len(t, cmd.Commands, 9)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "reset-thread")
	assert.Contains(t, subNames, "list")
	assert.Contains(t, subNames, "get")
	assert.Contains(t, subNames, "create")
	assert.Contains(t, subNames, "update")
	assert.Contains(t, subNames, "trigger")
	assert.Contains(t, subNames, "delete")
	assert.Contains(t, subNames, "run-states")
	assert.Contains(t, subNames, "pipeline-trigger")
}

func TestCloudNotificationRulesCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := CloudNotificationRules()
	require.NotNil(t, cmd)
	assert.Equal(t, "notification-rules", cmd.Name)
	require.Len(t, cmd.Commands, 5)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.ElementsMatch(t, []string{"schema", "list", "create", "update", "delete"}, subNames)
}

func TestNotificationRuleFields(t *testing.T) {
	t.Parallel()

	t.Run("parses inline JSON", func(t *testing.T) {
		t.Parallel()
		var fields map[string]any
		cmd := &cli.Command{
			Name:  "test",
			Flags: notificationRuleInputFlags(),
			Action: func(_ context.Context, c *cli.Command) error {
				var err error
				fields, err = notificationRuleFields(c)
				return err
			},
		}
		err := runCLI(t.Context(), cmd, []string{"test", "--rule", `{"name":"Failures","enabled":false}`})
		require.NoError(t, err)
		assert.Equal(t, "Failures", fields["name"])
		assert.Equal(t, false, fields["enabled"])
	})

	t.Run("parses YAML file", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "rule.yml")
		require.NoError(t, os.WriteFile(path, []byte("name: Failures\nenabled: true\n"), 0o600))
		var fields map[string]any
		cmd := &cli.Command{
			Name:  "test",
			Flags: notificationRuleInputFlags(),
			Action: func(_ context.Context, c *cli.Command) error {
				var err error
				fields, err = notificationRuleFields(c)
				return err
			},
		}
		err := runCLI(t.Context(), cmd, []string{"test", "--rule-file", path})
		require.NoError(t, err)
		assert.Equal(t, "Failures", fields["name"])
		assert.Equal(t, true, fields["enabled"])
	})
}

func TestCloudScheduledAgentsRunStatesCommand_Help(t *testing.T) {
	t.Parallel()
	cmd := cloudScheduledAgentsRunStates()
	require.NotNil(t, cmd)
	assert.Equal(t, "run-states", cmd.Name)
	require.Len(t, cmd.Commands, 4)

	subNames := make([]string, len(cmd.Commands))
	for i, sub := range cmd.Commands {
		subNames[i] = sub.Name
	}
	assert.Contains(t, subNames, "list")
	assert.Contains(t, subNames, "get")
	assert.Contains(t, subNames, "set")
	assert.Contains(t, subNames, "delete")
}

func TestMessagePairIDFromEnv(t *testing.T) {
	t.Run("reads a numeric value", func(t *testing.T) {
		t.Setenv("BRUIN_MESSAGE_PAIR_ID", " 42 ")
		id, ok := messagePairIDFromEnv()
		require.True(t, ok)
		assert.Equal(t, 42, id)
	})

	t.Run("skips when unset", func(t *testing.T) {
		t.Setenv("BRUIN_MESSAGE_PAIR_ID", "")
		_, ok := messagePairIDFromEnv()
		assert.False(t, ok)
	})

	t.Run("skips a non-numeric value", func(t *testing.T) {
		t.Setenv("BRUIN_MESSAGE_PAIR_ID", "abc")
		_, ok := messagePairIDFromEnv()
		assert.False(t, ok)
	})

	t.Run("skips zero and negative values", func(t *testing.T) {
		for _, v := range []string{"0", "-5"} {
			t.Setenv("BRUIN_MESSAGE_PAIR_ID", v)
			_, ok := messagePairIDFromEnv()
			assert.Falsef(t, ok, "value %q should be skipped", v)
		}
	})
}

func TestParseDashboardState(t *testing.T) {
	t.Parallel()

	t.Run("parses a JSON object", func(t *testing.T) {
		t.Parallel()
		got, err := parseJSONOrYAMLObject([]byte(`{"name":"d","rows":[]}`))
		require.NoError(t, err)
		assert.Equal(t, "d", got["name"])
	})

	t.Run("parses a YAML object", func(t *testing.T) {
		t.Parallel()
		got, err := parseJSONOrYAMLObject([]byte("name: d\nrows: []\n"))
		require.NoError(t, err)
		assert.Equal(t, "d", got["name"])
	})

	t.Run("preserves an unquoted date-like scalar as a string", func(t *testing.T) {
		t.Parallel()
		got, err := parseJSONOrYAMLObject([]byte("default: 2024-01-01\n"))
		require.NoError(t, err)
		assert.Equal(t, "2024-01-01", got["default"])
	})

	t.Run("returns nil for non-object documents", func(t *testing.T) {
		t.Parallel()
		for _, in := range []string{"", "null", `"scalar"`, "[1, 2]"} {
			got, err := parseJSONOrYAMLObject([]byte(in))
			require.NoError(t, err, "input %q", in)
			assert.Nil(t, got, "input %q", in)
		}
	})

	t.Run("errors on malformed YAML", func(t *testing.T) {
		t.Parallel()
		_, err := parseJSONOrYAMLObject([]byte("name: [unclosed"))
		require.Error(t, err)
	})
}

func TestExtractErrorLines_ErrorLevel(t *testing.T) {
	t.Parallel()
	logJSON := json.RawMessage(`{
		"logs": {
			"sections": [{
				"rows": [
					{"level": "info", "message": "Starting task"},
					{"level": "ERROR", "message": "Something went wrong"},
					{"level": "info", "message": "Cleaning up"},
					{"level": "CRITICAL", "message": "Fatal failure"}
				]
			}]
		}
	}`)
	lines := extractErrorLines(logJSON)
	assert.Equal(t, []string{"Something went wrong", "Fatal failure"}, lines)
}

func TestExtractErrorLines_MessagePatterns(t *testing.T) {
	t.Parallel()
	logJSON := json.RawMessage(`{
		"logs": {
			"sections": [{
				"rows": [
					{"level": "info", "message": "Running Bruin v0.11.479"},
					{"level": "info", "message": "Query:"},
					{"level": "info", "message": "Result: 1 (expected: 999)"},
					{"level": "info", "message": "Error: custom check failed"},
					{"level": "info", "message": "Check Failed"}
				]
			}]
		}
	}`)
	lines := extractErrorLines(logJSON)
	assert.Equal(t, []string{"Result: 1 (expected: 999)", "Error: custom check failed"}, lines)
}

func TestExtractErrorLines_FallbackWhenNoErrors(t *testing.T) {
	t.Parallel()
	logJSON := json.RawMessage(`{
		"logs": {
			"sections": [{
				"rows": [
					{"level": "info", "message": "line1"},
					{"level": "info", "message": "line2"},
					{"level": "info", "message": "line3"},
					{"level": "info", "message": "line4"},
					{"level": "info", "message": "line5"},
					{"level": "info", "message": "line6"},
					{"level": "info", "message": "line7"}
				]
			}]
		}
	}`)
	lines := extractErrorLines(logJSON)
	assert.Equal(t, []string{"line3", "line4", "line5", "line6", "line7"}, lines)
}

func TestExtractErrorLines_StripsANSI(t *testing.T) {
	t.Parallel()
	logJSON := json.RawMessage(`{
		"logs": {
			"sections": [{
				"rows": [
					{"level": "ERROR", "message": "\u001b[31;1mred error\u001b[0m"}
				]
			}]
		}
	}`)
	lines := extractErrorLines(logJSON)
	assert.Equal(t, []string{"red error"}, lines)
}

func TestExtractErrorLines_InvalidJSON(t *testing.T) {
	t.Parallel()
	lines := extractErrorLines(json.RawMessage(`not json`))
	assert.Nil(t, lines)
}

func TestCloudRunsDiagnoseCommand_Flags(t *testing.T) {
	t.Parallel()
	cmd := CloudRuns()
	var diagnoseCmd *cli.Command
	for _, sub := range cmd.Commands {
		if sub.Name == "diagnose" {
			diagnoseCmd = sub
			break
		}
	}
	require.NotNil(t, diagnoseCmd)
	assert.Equal(t, "diagnose", diagnoseCmd.Name)

	flagNames := make([]string, len(diagnoseCmd.Flags))
	for i, f := range diagnoseCmd.Flags {
		flagNames[i] = f.Names()[0]
	}
	assert.Contains(t, flagNames, "api-key")
	assert.Contains(t, flagNames, "output")
	assert.Contains(t, flagNames, "project-id")
	assert.Contains(t, flagNames, "pipeline")
	assert.Contains(t, flagNames, "run-id")
	assert.Contains(t, flagNames, "latest")
}

func TestValidateSplitFlags(t *testing.T) {
	t.Parallel()

	t.Run("no split, no chunk-size is valid", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateSplitFlags("", false, 1))
	})

	t.Run("chunk-size without split errors", func(t *testing.T) {
		t.Parallel()
		err := validateSplitFlags("", true, 7)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "--chunk-size requires --split")
	})

	t.Run("valid split unit", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateSplitFlags("month", true, 2))
	})

	t.Run("invalid split unit errors", func(t *testing.T) {
		t.Parallel()
		err := validateSplitFlags("fortnight", false, 1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid --split")
	})

	t.Run("chunk-size below one errors", func(t *testing.T) {
		t.Parallel()
		err := validateSplitFlags("day", true, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least 1")
	})
}

func TestParseRunVariables(t *testing.T) {
	t.Parallel()

	t.Run("empty input returns nil", func(t *testing.T) {
		t.Parallel()
		got, err := parseRunVariables(nil)
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("quoted string value", func(t *testing.T) {
		t.Parallel()
		got, err := parseRunVariables([]string{`env="prod"`})
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"env": "prod"}, got)
	})

	t.Run("boolean value", func(t *testing.T) {
		t.Parallel()
		got, err := parseRunVariables([]string{"debug=true"})
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"debug": true}, got)
	})

	t.Run("json object form sets multiple keys", func(t *testing.T) {
		t.Parallel()
		got, err := parseRunVariables([]string{`{"region":"eu","retries":3}`})
		require.NoError(t, err)
		assert.Equal(t, "eu", got["region"])
		assert.EqualValues(t, 3, got["retries"])
	})

	t.Run("multiple flags are merged", func(t *testing.T) {
		t.Parallel()
		got, err := parseRunVariables([]string{`a="x"`, "b=true"})
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"a": "x", "b": true}, got)
	})

	t.Run("unquoted bareword value errors", func(t *testing.T) {
		t.Parallel()
		_, err := parseRunVariables([]string{"env=prod"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid variable override")
	})
}

func TestParseCostFilters(t *testing.T) {
	t.Parallel()

	t.Run("eq and repeated in merge by field", func(t *testing.T) {
		t.Parallel()
		// urfave splits on commas, so `in` values arrive as repeated --filter flags.
		filters, err := parseCostFilters([]string{"user_email:eq:a@b.com", "pipeline_id:in:x", "pipeline_id:in:y"})
		require.NoError(t, err)
		require.Len(t, filters, 2)
		assert.Equal(t, bruincloud.CostFilter{Field: "user_email", Op: "eq", Value: "a@b.com"}, filters[0])
		assert.Equal(t, bruincloud.CostFilter{Field: "pipeline_id", Op: "in", Value: []string{"x", "y"}}, filters[1])
	})

	t.Run("bare token is rejected", func(t *testing.T) {
		t.Parallel()
		_, err := parseCostFilters([]string{"pipeline_id:in:a", "b"})
		require.Error(t, err)
	})

	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		filters, err := parseCostFilters(nil)
		require.NoError(t, err)
		assert.Empty(t, filters)
	})

	t.Run("malformed", func(t *testing.T) {
		t.Parallel()
		_, err := parseCostFilters([]string{"pipeline_id=x"})
		require.Error(t, err)
	})
}

func TestFormatCostCell(t *testing.T) {
	t.Parallel()
	assert.Empty(t, formatCostCell(nil))
	assert.Equal(t, "daily-etl", formatCostCell("daily-etl"))
	assert.Equal(t, "74123", formatCostCell(float64(74123)))
	assert.JSONEq(t, `{"pipeline_id":"p"}`, formatCostCell(map[string]any{"pipeline_id": "p"}))
}

func TestUpsertMcpServer(t *testing.T) {
	t.Parallel()

	t.Run("appends a new kind", func(t *testing.T) {
		t.Parallel()
		out := upsertMcpServer([]bruincloud.AgentMcpServer{{Kind: "linear", ConnectionName: "a"}}, "github", "b")
		require.Len(t, out, 2)
		assert.Equal(t, "linear", out[0].Kind)
		assert.Equal(t, "github", out[1].Kind)
		assert.Equal(t, "b", out[1].ConnectionName)
	})

	t.Run("updates an existing kind in place", func(t *testing.T) {
		t.Parallel()
		out := upsertMcpServer([]bruincloud.AgentMcpServer{
			{Kind: "linear", ConnectionName: "old"},
			{Kind: "github", ConnectionName: "gh"},
		}, "linear", "new")
		require.Len(t, out, 2)
		assert.Equal(t, "new", out[0].ConnectionName)
		assert.Equal(t, "gh", out[1].ConnectionName)
	})
}

func TestRemoveMcpServer(t *testing.T) {
	t.Parallel()

	t.Run("drops the kind and reports it", func(t *testing.T) {
		t.Parallel()
		out, removed := removeMcpServer([]bruincloud.AgentMcpServer{
			{Kind: "linear", ConnectionName: "a"},
			{Kind: "github", ConnectionName: "b"},
		}, "linear")
		assert.True(t, removed)
		require.Len(t, out, 1)
		assert.Equal(t, "github", out[0].Kind)
	})

	t.Run("reports when the kind is absent", func(t *testing.T) {
		t.Parallel()
		out, removed := removeMcpServer([]bruincloud.AgentMcpServer{{Kind: "linear", ConnectionName: "a"}}, "github")
		assert.False(t, removed)
		require.Len(t, out, 1)
	})
}

func TestPrintFolderTree(t *testing.T) {
	t.Parallel()

	pid := func(i int) *int { return &i }
	folders := []bruincloud.DashboardFolder{
		{ID: 1, Name: "Marketing"},
		{ID: 2, Name: "Reports", ParentID: pid(1)},
		{ID: 3, Name: "Weekly", ParentID: pid(2)},
		{ID: 4, Name: "Orphan", ParentID: pid(999)}, // parent absent from the list
		{ID: 5, Name: "CycleA", ParentID: pid(6)},   // mutual cycle with CycleB
		{ID: 6, Name: "CycleB", ParentID: pid(5)},
	}

	var buf bytes.Buffer
	printFolderTree(&buf, folders) // must terminate despite the cycle
	out := buf.String()

	assert.Contains(t, out, "Tree:")
	assert.Contains(t, out, "Marketing\n")
	assert.Contains(t, out, "└── Reports")    // sole child of Marketing
	assert.Contains(t, out, "    └── Weekly") // nested under Reports
	assert.Contains(t, out, "Orphan")         // orphan surfaced as a root
	assert.Contains(t, out, "CycleA")         // cyclic component surfaced, not dropped
	assert.Contains(t, out, "CycleB")

	// Empty input renders nothing.
	var empty bytes.Buffer
	printFolderTree(&empty, nil)
	assert.Empty(t, empty.String())
}

func TestScheduledAgentPlanSameThreadFlag(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want any
	}{
		{[]string{"plan", "--same-thread"}, true},
		{[]string{"plan", "--same-thread=false"}, false},
		{[]string{"plan"}, nil},
	} {
		var fields map[string]any
		cmd := &cli.Command{
			Name:  "plan",
			Flags: scheduledAgentPlanFlags(),
			Action: func(_ context.Context, c *cli.Command) error {
				var err error
				fields, err = buildScheduledAgentFields(c)
				return err
			},
		}
		require.NoError(t, runCLI(t.Context(), cmd, tc.args))
		assert.Equal(t, tc.want, fields["same_thread"], tc.args)
	}
}

func TestCloudOutputSchemaFlags(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	t.Setenv("BRUIN_THREAD_ID", "")
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Setenv("BRUIN_MESSAGE_PAIR_ID", "")
	schema := `{"type":"object","properties":{"meta":{"type":"object","properties":{},"required":[],"additionalProperties":false}},"required":["meta"],"additionalProperties":false,"$defs":{}}`
	schemaFile := filepath.Join(t.TempDir(), "schema.json")
	require.NoError(t, os.WriteFile(schemaFile, []byte("{\n  \"type\": \"object\",\n  \"properties\": {}\n}\n"), 0o600))

	for _, tc := range []struct {
		name       string
		command    func() *cli.Command
		args       []string
		wantMethod string
		wantPath   string
		wantBody   string
		wantError  bool
	}{
		{
			name:       "send with inline schema",
			command:    CloudAgents,
			args:       []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema", schema},
			wantMethod: http.MethodPost,
			wantPath:   "/agents/7/messages",
			wantBody:   `{"message":"hi","output_schema":` + schema + `}`,
		},
		{
			name:       "send with schema file",
			command:    CloudAgents,
			args:       []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema-file", schemaFile},
			wantMethod: http.MethodPost,
			wantPath:   "/agents/7/messages",
			wantBody:   `{"message":"hi","output_schema":{"type":"object","properties":{}}}`,
		},
		{name: "send schema with thread", command: CloudAgents, args: []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--thread-id", "3", "--output-schema", schema}, wantError: true},
		{name: "send both schema flags", command: CloudAgents, args: []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema", schema, "--output-schema-file", schemaFile}, wantError: true},
		{name: "send non-object schema", command: CloudAgents, args: []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema", "[1]"}, wantError: true},
		{name: "send null schema", command: CloudAgents, args: []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema", "null"}, wantError: true},
		{name: "send YAML schema", command: CloudAgents, args: []string{"agents", "send", "--agent-id", "7", "--message", "hi", "--output-schema", "type: object"}, wantError: true},
		{
			name:       "scheduled create with schema",
			command:    CloudScheduledAgents,
			args:       []string{"scheduled-agents", "create", "--agent-id", "7", "--title", "Daily", "--output-schema", schema},
			wantMethod: http.MethodPost,
			wantPath:   "/scheduled-agents",
			wantBody:   `{"agent_id":7,"title":"Daily","output_schema":` + schema + `}`,
		},
		{
			name:       "scheduled update with only schema",
			command:    CloudScheduledAgents,
			args:       []string{"scheduled-agents", "update", "--scheduled-agent-id", "42", "--output-schema-file", schemaFile},
			wantMethod: http.MethodPatch,
			wantPath:   "/scheduled-agents/42",
			wantBody:   `{"output_schema":{"type":"object","properties":{}}}`,
		},
		{
			name:       "scheduled update clears schema",
			command:    CloudScheduledAgents,
			args:       []string{"scheduled-agents", "update", "--scheduled-agent-id", "42", "--clear-output-schema"},
			wantMethod: http.MethodPatch,
			wantPath:   "/scheduled-agents/42",
			wantBody:   `{"output_schema":null}`,
		},
		{name: "scheduled update clear with schema", command: CloudScheduledAgents, args: []string{"scheduled-agents", "update", "--scheduled-agent-id", "42", "--clear-output-schema", "--output-schema", schema}, wantError: true},
		{name: "scheduled create non-object schema", command: CloudScheduledAgents, args: []string{"scheduled-agents", "create", "--agent-id", "7", "--output-schema", "[1]"}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, tc.wantMethod, r.Method)
				assert.Equal(t, tc.wantPath, r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, tc.wantBody, string(body))
				_, _ = w.Write([]byte(`{"id":42,"thread_id":1,"message_id":2}`))
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

			command := tc.command()
			command.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			err := runCLI(t.Context(), command, append(tc.args, "--api-key", "test-key", "--output", "json"))
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, !tc.wantError, called)
		})
	}
}

func TestScheduledAgentPlanRejectsOutputSchemaInState(t *testing.T) {
	t.Parallel()
	cmd := &cli.Command{
		Name:  "plan",
		Flags: scheduledAgentPlanFlags(),
		Action: func(_ context.Context, c *cli.Command) error {
			_, err := buildScheduledAgentFields(c)
			return err
		},
	}
	err := runCLI(t.Context(), cmd, []string{"plan", "--state", `{"output_schema":{"type":"object"}}`})
	require.ErrorContains(t, err, "output_schema is not a plan field")
}

func TestOutputSchemaFromFlagsCompacts(t *testing.T) {
	t.Parallel()
	schemaFile := filepath.Join(t.TempDir(), "schema.json")
	require.NoError(t, os.WriteFile(schemaFile, []byte("{\n  \"type\": \"object\",\n  \"properties\": {}\n}\n"), 0o600))

	var got json.RawMessage
	cmd := &cli.Command{
		Name:  "plan",
		Flags: scheduledAgentPlanFlags(),
		Action: func(_ context.Context, c *cli.Command) error {
			var err error
			got, err = outputSchemaFromFlags(c)
			return err
		},
	}
	require.NoError(t, runCLI(t.Context(), cmd, []string{"plan", "--output-schema-file", schemaFile}))
	assert.JSONEq(t, `{"type":"object","properties":{}}`, string(got))
	assert.NotContains(t, string(got), " ")
	assert.NotContains(t, string(got), "\n")
}

func TestCloudConnectionSetsCostLimit_Body(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	for _, tt := range []struct {
		name     string
		args     []string
		wantPath string
		wantBody map[string]any
		wantErr  bool
	}{
		{name: "hard limit on every BigQuery connection", args: []string{"--max-query-cost", "1"}, wantPath: "/connection-sets/7/cost-limit", wantBody: map[string]any{"max_query_cost": 1.0}},
		{name: "soft limit on one connection", args: []string{"--connection", "bq", "--max-query-cost-soft", "0.5"}, wantPath: "/connection-sets/7/connections/bq/cost-limit", wantBody: map[string]any{"max_query_cost_soft": 0.5}},
		{name: "both limits", args: []string{"--max-query-cost", "10", "--max-query-cost-soft", "1"}, wantPath: "/connection-sets/7/cost-limit", wantBody: map[string]any{"max_query_cost": 10.0, "max_query_cost_soft": 1.0}},
		{name: "remove clears both", args: []string{"--remove"}, wantPath: "/connection-sets/7/cost-limit", wantBody: map[string]any{"max_query_cost": nil, "max_query_cost_soft": nil}},
		{name: "remove only the soft limit", args: []string{"--remove-soft"}, wantPath: "/connection-sets/7/cost-limit", wantBody: map[string]any{"max_query_cost_soft": nil}},
		{name: "set hard and remove soft", args: []string{"--max-query-cost", "2", "--remove-soft"}, wantPath: "/connection-sets/7/cost-limit", wantBody: map[string]any{"max_query_cost": 2.0, "max_query_cost_soft": nil}},
		{name: "no action", wantErr: true},
		{name: "set and remove the same limit", args: []string{"--max-query-cost", "2", "--remove-hard"}, wantErr: true},
		{name: "remove combined with a set", args: []string{"--remove", "--max-query-cost-soft", "1"}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var gotPath string
			var gotBody map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.Path
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
				_, _ = w.Write([]byte(`{"id":7,"max_query_cost":null,"max_query_cost_soft":null}`))
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_TEAM", "")
			t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

			cmd := cloudConnectionSetsCostLimit()
			cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			err := cmd.Run(t.Context(), append([]string{"cost-limit", "--api-key", "test-key", "--set-id", "7", "--output", "json"}, tt.args...))

			if tt.wantErr {
				require.Error(t, err)
				assert.Empty(t, gotPath, "no request should be sent for invalid flags")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantPath, gotPath)
			assert.Equal(t, tt.wantBody, gotBody)
		})
	}
}

func TestCloudConnectionSetsCostLimit_PrintsOnlyChangedLimits(t *testing.T) { //nolint:paralleltest // uses t.Setenv and os.Stdout
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id":7,"max_query_cost":1}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_TEAM", "")
	t.Chdir(writeTempConfigRepo(t, configWithoutCloudYML))

	originalStdout := os.Stdout
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = writer
	t.Cleanup(func() {
		os.Stdout = originalStdout
		_ = reader.Close()
		_ = writer.Close()
	})

	cmd := cloudConnectionSetsCostLimit()
	err = cmd.Run(t.Context(), []string{"cost-limit", "--api-key", "test-key", "--set-id", "7", "--output", "json", "--max-query-cost", "1"})
	require.NoError(t, err)
	os.Stdout = originalStdout
	require.NoError(t, writer.Close())

	output, err := io.ReadAll(reader)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(output, &got))
	assert.Equal(t, map[string]any{"id": 7.0, "connection": "", "max_query_cost": 1.0}, got)
}

func TestConnectionsToRetain(t *testing.T) {
	t.Parallel()

	kept := bruincloud.ConnectionSetRetain{Type: "clickhouse", Name: "events_db"}
	existing := []bruincloud.Connection{
		{Type: "postgres", Name: "my_pg"},
		{Type: kept.Type, Name: kept.Name},
	}
	inputs := []bruincloud.ConnectionSetInput{
		{Type: "postgres", Name: "my_pg", Config: map[string]any{"password": "new"}},
		{Type: "snowflake", Name: "sf", Config: map[string]any{"account": "acme"}},
	}

	assert.Equal(t, []bruincloud.ConnectionSetRetain{kept}, connectionsToRetain(existing, inputs))
}

func TestCloudConnectionSetsUpdateCommand(t *testing.T) { //nolint:paralleltest // sets process environment
	configFile := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(configFile, []byte(`default_environment: default
environments:
  default:
    connections:
      postgres:
        - name: app_db
          host: localhost
          port: 5432
          username: u
          password: secret
          database: d
`), 0o600))

	tests := []struct {
		name     string
		replace  bool
		wantRead bool
		wantSent []string
	}{
		{name: "keeps the set's other connections", wantRead: true, wantSent: []string{"app_db", "lake"}},
		{name: "replace sends only the named ones", replace: true, wantSent: []string{"app_db"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			read := false
			var body struct {
				Connections []map[string]any `json:"connections"`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/connection-sets/7/connections":
					read = true
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"connections":[{"type":"postgres","name":"app_db"},{"type":"snowflake","name":"lake"}]}`))
				case r.Method == http.MethodPut && r.URL.Path == "/connection-sets/7":
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"success":true}`))
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

			args := []string{"update", "--api-key", "test-key", "--set-id", "7", "--connection", "app_db", "--config-file", configFile, "--skip-validation"}
			if tt.replace {
				args = append(args, "--replace")
			}
			require.NoError(t, cloudConnectionSetsUpdate().Run(t.Context(), args))

			assert.Equal(t, tt.wantRead, read)
			sent := make([]string, 0, len(body.Connections))
			for _, connection := range body.Connections {
				name, _ := connection["name"].(string)
				sent = append(sent, name)
				_, hasConfig := connection["config"]
				assert.Equal(t, name == "app_db", hasConfig)
			}
			assert.Equal(t, tt.wantSent, sent)
		})
	}
}

func TestCloudOperationalCommands(t *testing.T) {
	scope := []string{"-p", "p", "--pipeline", "daily"}
	for _, tc := range []struct {
		name         string
		args         []string
		method, path string
		query        map[string]string
		body         map[string]any
	}{
		{"history", append([]string{"assets", "runs", "--asset", "orders", "--offset", "2"}, scope...), "GET", "/asset-runs", map[string]string{"asset": "orders", "limit": "10", "offset": "2"}, nil},
		{"lineage", append([]string{"assets", "lineage", "--asset", "orders", "--direction", "both"}, scope...), "GET", "/asset-lineage", map[string]string{"direction": "both", "depth": "1"}, nil},
		{"metrics", append([]string{"instances", "metrics", "--run-id", "r", "--step-id", "step"}, scope...), "GET", "/asset-instance-metrics", map[string]string{"try_number": "1"}, nil},
		{"health", append([]string{"assets", "health-create", "--asset", "orders", "--start", "2026-01-01", "--end", "2026-01-02", "--status", "failed", "--yes"}, scope...), "POST", "/asset-health/manual-entries", nil, map[string]any{"confirm": true, "status": "failed", "asset": "orders"}},
		{"rerun", append([]string{"assets", "rerun", "--asset", "orders", "--run-id", "r", "--step-id", "query", "--downstream=false", "--yes"}, scope...), "POST", "/rerun-asset", nil, map[string]any{"confirm": true, "downstream": false, "step_ids": []any{"query"}}},
		{"skip external dependencies", append([]string{"assets", "skip-external-dependencies", "--asset", "orders", "--run-id", "r", "--yes"}, scope...), "POST", "/skip-external-dependencies", nil, map[string]any{"confirm": true, "asset": "orders", "run_id": "r"}},
		{"delete run", append([]string{"runs", "delete", "--run-id", "r", "--reason", "test", "--yes"}, scope...), "DELETE", "/pipeline-run", nil, map[string]any{"confirm": true, "run_id": "r", "reason": "test"}},
		{"edit note", append([]string{"runs", "set-note", "--run-id", "r", "--note", "", "--yes"}, scope...), "PATCH", "/pipeline-run", nil, map[string]any{"note": ""}},
		{"delete backfill", []string{"backfills", "delete", "--id", "group", "--yes"}, "DELETE", "/backfills/group", nil, map[string]any{"confirm": true}},
		{"mark backfill", []string{"backfills", "mark", "--id", "group", "--status", "failed", "--yes"}, "POST", "/backfills/group/mark", nil, map[string]any{"status": "failed"}},
		{"skip assets", []string{"backfills", "skip-assets", "--id", "group", "--asset", "orders", "--yes"}, "POST", "/backfills/group/skip-assets", nil, map[string]any{"assets": []any{"orders"}}},
		{"types", []string{"connections", "types"}, "GET", "/connection-types", nil, nil},
		{"guide", []string{"dashboards", "guide"}, "GET", "/dashboards/guide", nil, nil},
		{"models", []string{"semantic-models", "list"}, "GET", "/semantic-models", nil, nil},
		{"model", []string{"semantic-models", "get", "--name", "orders"}, "GET", "/semantic-models/orders", nil, nil},
		{"pipeline filters", []string{"pipelines", "search", "--name", "daily", "--has-schedule=false", "--limit", "2"}, "GET", "/pipelines", map[string]string{"has_schedule": "0", "include_assets": "0", "limit": "2"}, nil},
		{"asset filters", []string{"assets", "search", "--pipeline", "daily", "--name", "orders"}, "GET", "/pipeline-assets", map[string]string{"name": "daily", "asset_name": "orders"}, nil},
		{"instance filters", append([]string{"instances", "search", "--run-id", "r", "--status", "failed", "--limit", "3"}, scope...), "POST", "/asset-instances-for-run", nil, map[string]any{"status": "failed", "limit": float64(3)}},
		{"run filters", []string{"runs", "list", "--pipelines", "daily", "--pipelines", "weekly", "--tag", "urgent", "--status", "failed", "--limit", "3"}, "GET", "/pipeline-runs", map[string]string{"pipelines[]": "daily", "tags[]": "urgent", "limit": "3"}, nil},
		{"intersecting list filters", []string{"runs", "list", "--pipeline", "daily", "--pipelines", "weekly"}, "GET", "/pipeline-runs", map[string]string{"name": "daily", "pipelines[]": "weekly"}, nil},
		{"intersecting search filters", []string{"runs", "search", "--pipeline", "daily", "--pipelines", "weekly"}, "GET", "/pipeline-runs", map[string]string{"name": "daily", "pipelines[]": "weekly"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, tc.path, r.URL.Path)
				for key, value := range tc.query {
					assert.Equal(t, value, r.URL.Query().Get(key), key)
				}
				if tc.body != nil {
					var body map[string]any
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					for key, value := range tc.body {
						assert.Equal(t, value, body[key], key)
					}
				}
				_, _ = w.Write([]byte(`{"success":true}`))
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
			t.Chdir(t.TempDir())
			_, err := runCloudCLI(t, tc.args...)
			require.NoError(t, err)
			require.True(t, called)
		})
	}
}

func TestCloudMutationNeedsConfirmation(t *testing.T) {
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "delete", "-p", "p", "--pipeline", "daily", "--run-id", "r")
	require.ErrorContains(t, err, "--yes")
}

func TestCloudSemanticModelsPruneConfirmsOnlyWithYes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		args        []string
		wantConfirm bool
		wantErr     string
	}{
		{"dry run", []string{"--dry-run"}, false, ""},
		{"dry run wins over yes", []string{"--dry-run", "--yes"}, false, ""},
		{"yes deletes", []string{"--yes"}, true, ""},
		{"neither", nil, false, "--dry-run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				assert.Equal(t, "POST", r.Method)
				assert.Equal(t, "/semantic-models/prune", r.URL.Path)
				var body map[string]any
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				_, confirm := body["confirm"]
				assert.Equal(t, tc.wantConfirm, confirm)
				_, _ = w.Write([]byte(`{"dry_run":true,"complete":true,"models":[]}`))
			}))
			defer server.Close()
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
			t.Chdir(t.TempDir())
			_, err := runCloudCLI(t, append([]string{"semantic-models", "prune"}, tc.args...)...)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.False(t, called)
				return
			}
			require.NoError(t, err)
			require.True(t, called)
		})
	}
}

func TestCloudSemanticQueryUsesGovernedEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/connection-sets/7/query", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		query, ok := body["semantic_query"].(map[string]any)
		if assert.True(t, ok) {
			assert.Equal(t, "orders", query["model"])
			assert.Equal(t, []any{"revenue"}, query["metrics"])
			assert.Equal(t, []any{map[string]any{"name": "created_at", "granularity": "month"}}, query["dimensions"])
			assert.InDelta(t, 3, query["limit"], 0)
		}
		assert.NotContains(t, body, "query")
		_, _ = w.Write([]byte(`{"rows":[{"order_id":9007199254740993}]}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	output, err := runCloudCLI(t, "semantic-models", "query", "--connection-set-id", "7", "--model", "orders", "--metric", "revenue", "--dimension", "created_at:month", "--limit", "3")
	require.NoError(t, err)
	require.Contains(t, output, "9007199254740993")
}

func TestCloudSemanticModelsOutput(t *testing.T) {
	const list = `{"models":[{"name":"orders","connection":"warehouse","metrics":[{"name":"revenue","description":"Paid order total"}]}]}`
	const get = `{"name":"orders","source":"repo","project":"shop","yaml":"name: orders\nmetrics:\n  - name: revenue\ndescription: |+\n  Orders\n\n"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/semantic-models" {
			_, _ = w.Write([]byte(list))
			return
		}
		assert.Equal(t, "/semantic-models/orders", r.URL.Path)
		_, _ = w.Write([]byte(get))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())

	output, err := runCloudCLI(t, "semantic-models", "list")
	require.NoError(t, err)
	assert.Equal(t, "orders  (connection: warehouse)\n  metrics (1): revenue\n", output)

	output, err = runCloudCLI(t, "semantic-models", "list", "--output", "json")
	require.NoError(t, err)
	assert.JSONEq(t, list, output)

	output, err = runCloudCLI(t, "semantic-models", "get", "--name", "orders")
	require.NoError(t, err)
	assert.Equal(t, "name: orders\nmetrics:\n  - name: revenue\ndescription: |+\n  Orders\n\n", output, "trailing blank lines are part of the YAML")

	output, err = runCloudCLI(t, "semantic-models", "get", "--name", "orders", "--output", "json")
	require.NoError(t, err)
	assert.JSONEq(t, get, output)
}

func TestSemanticModelsPlain(t *testing.T) {
	t.Parallel()
	output, ok := semanticModelsPlain(json.RawMessage(`{"models":[
		{"name":"orders","label":"Orders","description":"One row per order.\nAlways filter created_at.","connection":"warehouse",
		 "dimensions":[{"name":"created_at","type":"time","granularities":["day","month"]},{"name":"status","description":"Order status","granularities":[]}],
		 "metrics":[{"name":"revenue","description":"Paid order total"},{"name":"order_count"}],
		 "segments":[{"name":"paid"}],
		 "joins":[{"name":"customers","model":"customers"},{"name":"buyer","model":"users"}]},
		{"name":"stores","description":null,"connection":null,"dimensions":[],"metrics":[],"segments":[],"joins":[]}]}`))
	require.True(t, ok)
	assert.Equal(t, `orders  (connection: warehouse)
  One row per order. Always filter created_at.
  metrics (2): revenue, order_count
  dimensions (2): created_at (day|month), status
  segments (1): paid
  joins (2): customers, buyer (model users)

stores
`, output)

	output, ok = semanticModelsPlain(json.RawMessage(`{"models":[]}`))
	require.True(t, ok)
	assert.Equal(t, "No semantic models found.", output)

	_, ok = semanticModelsPlain(json.RawMessage(`{"success":true}`))
	assert.False(t, ok, "an unexpected response falls back to JSON")
	_, ok = semanticModelYAML(json.RawMessage(`{"success":true}`))
	assert.False(t, ok, "an unexpected response falls back to JSON")
}

func TestSemanticModelsPlainShortensLongListings(t *testing.T) {
	t.Parallel()
	description := strings.Repeat("ş", 200)
	for _, tc := range []struct {
		name            string
		models, metrics int
		contain, absent string
	}{
		{"10 models keep full descriptions", 10, 1, description, "..."},
		{"11 models shorten descriptions", 11, 1, strings.Repeat("ş", 150) + "...", strings.Repeat("ş", 151)},
		{"50 metrics are all shown", 1, 50, "metrics (50): metric_1, ", "more in"},
		{"51 metrics are cut", 1, 51, "metric_50, ... 1 more in 'bruin cloud semantic-models get --name model_1'", "metric_51"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metrics := make([]map[string]any, tc.metrics)
			for i := range metrics {
				metrics[i] = map[string]any{"name": fmt.Sprintf("metric_%d", i+1)}
			}
			models := make([]map[string]any, tc.models)
			for i := range models {
				models[i] = map[string]any{"name": fmt.Sprintf("model_%d", i+1), "description": description, "metrics": metrics}
			}
			data, err := json.Marshal(map[string]any{"models": models})
			require.NoError(t, err)

			output, ok := semanticModelsPlain(data)
			require.True(t, ok)
			assert.Contains(t, output, tc.contain)
			assert.NotContains(t, output, tc.absent)
		})
	}
}

func TestCloudLogPaginationAndLatestAttempt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/asset-instance-logs", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, true, body["latest_attempt"])
		assert.NotContains(t, body, "try_number")
		assert.InDelta(t, 3, body["page"], 0)
		assert.InDelta(t, 40, body["page_size"], 0)
		assert.Equal(t, "asc", body["order"])
		_, _ = w.Write([]byte(`{"order":"asc","try_number":4,"logs":{"sections":[{"rows":[{"level":"info","message":"SELECT"},{"level":"info","message":"FROM"}]}]}}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	out, err := runCloudCLI(t, "instances", "logs", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--step-id", "step", "--latest-attempt", "--page", "3", "--page-size", "40", "--order", "asc")
	require.NoError(t, err)
	require.Contains(t, out, "[info] SELECT\n  [info] FROM")
}

func TestCloudFailedLogsPaginationHintCanBeRun(t *testing.T) {
	logCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "acme", r.Header.Get("X-Bruin-Team"))
		switch r.URL.Path {
		case "/asset-instances-for-run":
			_, _ = w.Write([]byte(`{"asset_instances":{"orders":{"asset":"orders","steps":{"main":[{"name":"query","stepId":"orders.query","tryNumber":4,"status":"failed"}]}}}}`))
		case "/asset-instance-logs":
			logCalls++
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.Equal(t, "r'1", body["run_id"])
			assert.Equal(t, "orders.query", body["step_id"])
			assert.InDelta(t, 4, body["try_number"], 0)
			if logCalls == 1 {
				_, _ = w.Write([]byte(`{"project":"p","pipeline":"daily","run_id":"r'1","step_id":"orders.query","order":"asc","try_number":4,"logs":{"pagination":{"page":1,"pageSize":20,"hasMorePages":true},"sections":[]}}`))
			} else {
				assert.InDelta(t, 2, body["page"], 0)
				assert.InDelta(t, 20, body["page_size"], 0)
				assert.Equal(t, "asc", body["order"])
				_, _ = w.Write([]byte(`{"logs":{"sections":[]}}`))
			}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	out, err := runCloudCLI(t, "instances", "failed-logs", "-p", "p", "--pipeline", "daily", "--run-id", "r'1", "--team", "acme", "--environment", "staging")
	require.NoError(t, err)
	require.Contains(t, out, "--team 'acme' --environment 'staging'")
	_, hint, found := strings.Cut(out, "More logs: ")
	require.True(t, found)
	args, err := shlex.Split(strings.TrimSpace(hint))
	require.NoError(t, err)
	require.Equal(t, []string{"bruin", "cloud", "instances", "logs"}, args[:4])
	_, err = runCloudCLI(t, args[2:]...)
	require.NoError(t, err)
	require.Equal(t, 2, logCalls)
}

func TestCloudExternalDependencyReusesInstanceEndpoints(t *testing.T) {
	requests := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path)
		if r.URL.Path == "/asset-instance-details" {
			_, _ = w.Write([]byte(`{"asset_instance":{"steps":{"prerequisites":[{"name":"upstream","instance":{"taskId":"orders.prerequisite.upstream"}}]}}}`))
			return
		}
		assert.Equal(t, "/mark-asset-instances", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, []any{"orders.prerequisite.upstream"}, body["asset_instance_ids"])
		assert.Equal(t, "success", body["status"])
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "mark-dependency", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--asset", "orders", "--dependency", "upstream", "--status", "success", "--yes")
	require.NoError(t, err)
	require.Equal(t, []string{"/asset-instance-details", "/mark-asset-instances"}, requests)
}

func TestCloudTriggerForwardsPriorityAndOverrides(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/trigger-pipeline-run", r.URL.Path)
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.InDelta(t, 0, body["priority"], 0)
		assert.Equal(t, "custom", body["run_id"])
		assert.Equal(t, map[string]any{"orders": map[string]any{"FULL_REFRESH": float64(1)}}, body["asset_overrides"])
		_, _ = w.Write([]byte(`{"run_id":"custom"}`))
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	_, err := runCloudCLI(t, "runs", "trigger", "-p", "p", "--pipeline", "daily", "--start-date", "2026-01-01", "--end-date", "2026-01-02", "--priority", "0", "--run-id", "custom", "--asset-overrides", `{"orders":{"FULL_REFRESH":1}}`)
	require.NoError(t, err)
}

func TestCloudDiagnoseBoundsFailuresAndIgnoresRecoveredAttempts(t *testing.T) {
	logCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pipeline-run":
			_, _ = w.Write([]byte(`{"data":{"run_id":"r","status":"failed"}}`))
		case "/asset-instances-for-run":
			_, _ = w.Write([]byte(`{"asset_instances":{"orders":{"asset":"orders","status":"degraded","steps":{"main":[{"name":"query","stepId":"orders.query","tryNumber":1,"status":"failed"},{"name":"query","stepId":"orders.query","tryNumber":2,"status":"success"}],"checks":{"custom":[{"name":"quality","instance":{"stepId":"orders.check","tryNumber":3,"status":"failed"}}]}}},"other":{"asset":"other","status":"failed","steps":{"main":[{"stepId":"other.query","status":"failed","tryNumber":1}]}},"blocked":{"asset":"blocked","status":"upstream_failed"}}}`))
		case "/asset-instance-logs":
			logCalls++
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			assert.Equal(t, "orders.check", body["step_id"])
			assert.InDelta(t, 3, body["try_number"], 0)
			_, _ = w.Write([]byte(`{"logs":{"sections":[{"rows":[{"level":"error","message":"ERROR: broken check"}]}]}}`))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_API_KEY", "test-key")
	t.Chdir(t.TempDir())
	output, err := runCloudCLI(t, "runs", "diagnose", "-p", "p", "--pipeline", "daily", "--run-id", "r", "--max-failed-steps", "1", "-o", "json")
	require.NoError(t, err)
	var report map[string]any
	require.NoError(t, json.Unmarshal([]byte(output), &report))
	require.InDelta(t, 2, report["total_failed_steps"], 0)
	require.Equal(t, true, report["failed_steps_truncated"])
	require.Equal(t, []any{"blocked"}, report["upstream_blocked_assets"])
	require.Equal(t, 1, logCalls)
}
