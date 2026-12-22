package lint_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

type agentConnections map[string]string

func (c agentConnections) GetConnectionType(name string) string { return c[name] }

func (c agentConnections) GetConnectionDetails(name string) any {
	if name == "local" {
		return config.APIKeyConnection{}
	}
	return config.APIKeyConnection{APIKey: "test-" + name}
}

func TestInvalidAgentRule(t *testing.T) {
	t.Parallel()
	for _, def := range []*lint.RuleDefinition{
		{Prompt: "Check grain"},
		{Prompt: "  ", Connection: "ci"},
		{Prompt: "Check grain", Connection: "ci", Criteria: "true"},
		{Criteria: "true", Connection: "ci"},
		{Criteria: "true", Model: "example"},
	} {
		def.Name, def.Description = "check", "Check grain"
		spec := lint.PolicySpecification{Definitions: []*lint.RuleDefinition{def}}
		_, err := spec.Rules(nil)
		require.Error(t, err)
	}
}

func TestAgentPolicy(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses shell CLI fixtures")
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("UNRELATED_SECRET", "private")
	require.NoError(t, os.Mkdir(filepath.Join(dir, ".git"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "policy.yml"), []byte(`
custom_rules:
  - name: explain
    description: Explain the grain
    prompt: Check the grain
    connection: reviewer
  - name: consistent
    target: pipeline
    description: Use consistent units
    prompt: Compare units
    connection: team
rulesets:
  - name: sales
    selector:
      - pipeline: sales
      - tag: public
    rules: [explain, consistent]
`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "codex"), []byte(`#!/bin/sh
set -eu
test "$CODEX_API_KEY" = test-reviewer
test -z "${UNRELATED_SECRET:-}"
test -s schema.json
input=$(cat)
case "$input" in *hidden*|*private*|*test-reviewer*) exit 1;; esac
case "$input" in *'Check the grain'*'select 42'*) echo '{"issues":["Missing key","Missing time period"]}';; *) exit 1;; esac
`), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "claude"), []byte(`#!/bin/sh
set -eu
test "$ANTHROPIC_API_KEY" = test-team
input=$(cat)
case "$input" in *private*) exit 1;; esac
case "$input" in *'Compare units'*'select 42'*'hidden'*) echo '{"is_error":false,"structured_output":{"issues":["Mixed units"]}}';; *) exit 1;; esac
`), 0o700))
	yamlPath := filepath.Join(dir, "hidden.asset.yml")
	require.NoError(t, os.WriteFile(yamlPath, []byte(`
name: hidden
type: ingestr
parameters:
  token: private-value
secrets:
  - key: private-key
    inject_as: TOKEN
`), 0o600))
	hidden, err := pipeline.CreateTaskFromYamlDefinition(afero.NewOsFs())(yamlPath)
	require.NoError(t, err)
	hidden.DefinitionFile.Type = pipeline.YamlTask
	asset := &pipeline.Asset{
		Name: "orders", Tags: []string{"public"}, Parameters: pipeline.ParameterMap{"password": "private"},
		DefinitionFile: pipeline.TaskDefinitionFile{Type: pipeline.CommentTask},
		ExecutableFile: pipeline.ExecutableFile{Content: "select 42"},
	}
	p := &pipeline.Pipeline{Name: "sales", DefinitionFile: pipeline.DefinitionFile{Path: filepath.Join(dir, "pipeline.yml")}, Assets: []*pipeline.Asset{asset, hidden}}
	linter := lint.NewLinter(nil, nil, nil, nil, nil)
	ctx := lint.WithAgentPolicies(t.Context(), agentConnections{"reviewer": "openai", "team": "anthropic"})
	result, err := linter.LintPipelines(ctx, []*pipeline.Pipeline{p})
	require.NoError(t, err)
	require.Equal(t, 3, result.ErrorCount())
	data, err := json.Marshal(result)
	require.NoError(t, err)
	require.JSONEq(t, `[{"pipeline":"sales","issues":{
		"orders":[{"asset":"orders","description":"Explain the grain","context":["Missing key"],"severity":"critical"},
		          {"asset":"orders","description":"Explain the grain","context":["Missing time period"],"severity":"critical"}],
		"_pipeline":[{"asset":"_pipeline","description":"Use consistent units","context":["Mixed units"],"severity":"critical"}]
	}}]`, string(data))
	fast, err := linter.LintPipeline(t.Context(), p)
	require.NoError(t, err)
	require.Empty(t, fast.Issues)
	_, err = linter.LintPipeline(lint.WithAgentPolicies(t.Context(), agentConnections{}), p)
	require.ErrorContains(t, err, `policy rule "explain" on asset "orders" (connection "reviewer"): connection not found`)
	p.Name = "other"
	skipped, err := linter.LintPipeline(ctx, p)
	require.NoError(t, err)
	require.Empty(t, skipped.Issues)
}

func TestAgentLocalLogin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses shell CLI fixtures")
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	t.Setenv("HOME", dir)
	for _, key := range []string{"ANTHROPIC_API_KEY", "CODEX_API_KEY", "OPENAI_API_KEY", "OPENCODE_API_KEY", "UNRELATED_SECRET"} {
		t.Setenv(key, "ambient")
	}
	for _, tc := range []struct{ provider, binary, model, script string }{
		{"anthropic", "claude", "", `
case "$*" in *--bare*) exit 1;; *--safe-mode*--restricted*--no-session-persistence*) ;; *) exit 1;; esac
echo '{"structured_output":{"issues":[]}}'`},
		{"openai", "codex", "", `
case "$*" in *--ignore-user-config*--ignore-rules*) ;; *) exit 1;; esac
echo '{"issues":[]}'`},
		{"opencode", "opencode", "opencode/example", `
test "$*" = 'run --pure --format json --model opencode/example'
test "$OPENCODE_CONFIG_CONTENT" = '{"permission":"deny"}'
echo '{"type":"text","part":{"text":"{\"issues\":[]}"}}'
echo '{"type":"step_finish","part":{"reason":"stop"}}'`},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			t.Parallel()
			script := `#!/bin/sh
set -eu
test "$HOME" = "$PATH"
test "$PWD" != "$HOME"
test -z "${ANTHROPIC_API_KEY+x}${CODEX_API_KEY+x}${OPENAI_API_KEY+x}${OPENCODE_API_KEY+x}${UNRELATED_SECRET+x}"
` + tc.script
			require.NoError(t, os.WriteFile(filepath.Join(dir, tc.binary), []byte(script), 0o700))
			spec := lint.PolicySpecification{
				Definitions: []*lint.RuleDefinition{{Name: "check", Description: "Check", Prompt: "Review", Connection: "local", Model: tc.model}},
				RuleSets:    []lint.RuleSet{{Name: "ci", Rules: []string{"check"}}},
			}
			rules, err := spec.Rules(nil)
			require.NoError(t, err)
			ctx := lint.WithAgentPolicies(t.Context(), agentConnections{"local": tc.provider})
			issues, err := rules[0].ValidateAsset(ctx, &pipeline.Pipeline{}, &pipeline.Asset{Name: "orders"})
			require.NoError(t, err)
			require.Empty(t, issues)
		})
	}
}

func TestAgentRuleResponses(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses shell CLI fixtures")
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	spec := lint.PolicySpecification{
		Definitions: []*lint.RuleDefinition{{Name: "check", Description: "Check", Prompt: "Review", Connection: "ci", Model: "opencode/example"}},
		RuleSets:    []lint.RuleSet{{Name: "ci", Rules: []string{"check"}}},
	}
	rules, err := spec.Rules(nil)
	require.NoError(t, err)
	require.False(t, rules[0].IsFast())
	ctx := lint.WithAgentPolicies(t.Context(), agentConnections{"ci": "opencode"})
	validate := func(ctx context.Context) ([]*lint.Issue, error) {
		return rules[0].ValidateAsset(ctx, &pipeline.Pipeline{}, &pipeline.Asset{Name: "orders"})
	}
	for _, response := range []string{
		`{}`, `{"issues":null}`, `{"issues":[" "]}`, `{"issues":[],"extra":[]}`,
		`{"issues":["error"],"issues":[]}`, `{"issues":[]} trailing`, `not json`, `{"issues":[]}`,
	} {
		event, err := json.Marshal(map[string]any{"type": "text", "part": map[string]string{"text": response}})
		require.NoError(t, err)
		script := `#!/bin/sh
set -eu
test "$OPENCODE_API_KEY" = test-ci
test "$*" = 'run --pure --format json --model opencode/example'
printf '%s\n' '` + string(event) + `'
echo '{"type":"step_finish","part":{"reason":"stop"}}'`
		require.NoError(t, os.WriteFile(filepath.Join(dir, "opencode"), []byte(script), 0o700))
		issues, err := validate(ctx)
		if response == `{"issues":[]}` {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "invalid output")
		}
		require.Empty(t, issues)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = validate(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "opencode"), []byte("#!/bin/sh\necho private >&2\nexit 1"), 0o700))
	_, err = validate(ctx)
	require.ErrorContains(t, err, "running opencode")
	require.NotContains(t, err.Error(), "private")
}
