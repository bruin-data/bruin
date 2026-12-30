package lint_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

func TestPolicyRoot(t *testing.T) {
	t.Parallel()

	workspace := t.TempDir()
	if _, err := git.FindRepoFromPath(workspace); err == nil {
		t.Skip("the temporary directory is inside a git repository")
	}
	outer := filepath.Join(workspace, "outer")
	nested := filepath.Join(outer, "nested")
	for repo, description := range map[string]string{outer: "outer policy", nested: "nested policy"} {
		require.NoError(t, os.MkdirAll(filepath.Join(repo, ".git"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(repo, "policy.yml"), []byte(`
custom_rules:
  - name: always-fails
    description: `+description+`
    criteria: "false"
rulesets:
  - name: all
    selector:
      - asset: .*
    rules: [always-fails]
`), 0o600))
	}

	asset := &pipeline.Asset{Name: "orders"}
	p := &pipeline.Pipeline{
		Name:           "sales",
		DefinitionFile: pipeline.DefinitionFile{Path: filepath.Join(nested, "sales", "pipeline.yml")},
		Assets:         []*pipeline.Asset{asset},
	}

	for _, tt := range []struct{ name, root, want string }{
		{name: "outer repository", root: outer, want: "outer policy"},
		{name: "directory in outer repository", root: filepath.Join(outer, "pipelines"), want: "outer policy"},
		{name: "nested repository", root: nested, want: "nested policy"},
		{name: "not in a repository", root: workspace, want: "nested policy"},
		{name: "no root", want: "nested policy"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			if tt.root != "" {
				ctx = lint.WithPolicyRoot(ctx, tt.root)
			}
			result, err := lint.RunLintRulesOnPipeline(ctx, p, nil, nil)
			require.NoError(t, err)
			var got []string
			for _, issues := range result.Issues {
				for _, issue := range issues {
					got = append(got, issue.Description)
				}
			}
			require.Equal(t, []string{tt.want}, got)
		})
	}
}
