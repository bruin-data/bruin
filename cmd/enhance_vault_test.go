package cmd

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // t.Setenv puts a stand-in op on PATH.
func TestGetAnthropicAPIKeyReadsALinkedConnection(t *testing.T) {
	if runtime.GOOS == osWindows {
		t.Skip("the stand-in op CLI is a shell script")
	}

	bin := t.TempDir()
	op := "#!/bin/sh\necho '{\"fields\":[{\"label\":\"api_key\",\"value\":\"sk-from-1password\"}]}'\n"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "op"), []byte(op), 0o755)) //nolint:gosec // the stand-in CLI has to be executable
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("BRUIN_HOME", t.TempDir())

	root := t.TempDir()
	gitInit := exec.CommandContext(t.Context(), "git", "init")
	gitInit.Dir = root
	output, err := gitInit.CombinedOutput()
	require.NoError(t, err, string(output))
	require.NoError(t, os.WriteFile(filepath.Join(root, ".bruin.yml"), []byte(`default_environment: default
environments:
  default:
    connections:
      anthropic:
        - name: claude
          bruin_external_vault: op://enhancevault/anthropic
`), 0o600))

	key, err := getAnthropicAPIKey(t.Context(), afero.NewOsFs(), root, "")
	require.NoError(t, err)
	require.Equal(t, "sk-from-1password", key)
}
