package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParsePipelineLineageIssues(t *testing.T) { //nolint:paralleltest // captureStdout swaps os.Stdout
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, ".git"), 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "assets"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte("name: diagnostics\n"), 0o600))
	for name, sql := range map[string]string{"broken": "SELECT 4 AS id WHERE", "valid": "SELECT 1 AS id"} {
		body := "/* @bruin\nname: " + name + "\ntype: bq.sql\n@bruin */\n" + sql
		require.NoError(t, os.WriteFile(filepath.Join(dir, "assets", name+".sql"), []byte(body), 0o600))
	}
	for _, slim := range []bool{false, true} {
		out, err := captureStdout(t, func() error {
			return (&ParseCommand{}).ParsePipeline(t.Context(), dir, true, slim, "")
		})
		require.NoError(t, err, out)
		var result struct {
			Assets     []json.RawMessage              `json:"assets"`
			Issues     []struct{ Name, Error string } `json:"lineage_issues"`
			Incomplete bool                           `json:"lineage_incomplete"`
		}
		require.NoError(t, json.Unmarshal([]byte(out), &result))
		require.Len(t, result.Assets, 2)
		require.Len(t, result.Issues, 1)
		require.Equal(t, "broken", result.Issues[0].Name)
		require.Contains(t, result.Issues[0].Error, "WHERE")
		require.True(t, result.Incomplete)
	}
}
