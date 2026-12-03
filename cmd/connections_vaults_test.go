package cmd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// fakeOnePasswordCLI puts a stand-in op running script on PATH.
func fakeOnePasswordCLI(t *testing.T, script string) {
	t.Helper()
	if runtime.GOOS == osWindows {
		t.Skip("the stand-in op CLI is a shell script")
	}
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "op"), []byte("#!/bin/sh\n"+script+"\n"), 0o755)) //nolint:gosec // the stand-in CLI has to be executable
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("BRUIN_HOME", t.TempDir())
}

// runConnectionsCommand runs "bruin connections <args>" and returns its output and exit code.
func runConnectionsCommand(t *testing.T, args ...string) (string, int) {
	t.Helper()
	root := &cli.Command{Name: "bruin", Commands: []*cli.Command{Connections()}, ExitErrHandler: func(context.Context, *cli.Command, error) {}}
	out, err := captureStdout(t, func() error {
		return root.Run(t.Context(), append([]string{"bruin", "connections"}, args...))
	})
	code := 0
	if exitErr, ok := err.(cli.ExitCoder); ok { //nolint:errorlint // cli.Exit returns the ExitCoder itself
		code = exitErr.ExitCode()
	} else if err != nil {
		code = 1
	}
	return out, code
}

const fakeVaultList = `echo '[{"id":"z9x8c7","name":"Clients/Acme"},{"id":"q2w3e4","name":"Private"}]'`

//nolint:paralleltest // it replaces PATH.
func TestConnectionsVaultsPrintsEachVaultsLink(t *testing.T) {
	fakeOnePasswordCLI(t, fakeVaultList)

	out, code := runConnectionsCommand(t, "vaults")
	assert.Equal(t, 0, code)
	assert.Equal(t, "op://z9x8c7\tClients/Acme\nop://Private\tPrivate\n", out)
}

//nolint:paralleltest // it replaces PATH.
func TestConnectionsVaultsAsJSON(t *testing.T) {
	fakeOnePasswordCLI(t, fakeVaultList)

	out, code := runConnectionsCommand(t, "vaults", "-o", "json")
	assert.Equal(t, 0, code)
	var vaults []map[string]string
	require.NoError(t, json.Unmarshal([]byte(out), &vaults), out)
	assert.Equal(t, []map[string]string{
		{"id": "z9x8c7", "name": "Clients/Acme", "uri": "op://z9x8c7"},
		{"id": "q2w3e4", "name": "Private", "uri": "op://Private"},
	}, vaults)
}

//nolint:paralleltest // it replaces PATH.
func TestConnectionsVaultsWithNoVaults(t *testing.T) {
	fakeOnePasswordCLI(t, "echo '[]'")

	out, code := runConnectionsCommand(t, "vaults", "-o", "json")
	assert.Equal(t, 0, code)
	assert.Equal(t, "[]\n", out)

	out, code = runConnectionsCommand(t, "vaults")
	assert.Equal(t, 0, code)
	assert.Empty(t, out)
}

//nolint:paralleltest // it replaces PATH.
func TestConnectionsVaultsReportsErrors(t *testing.T) {
	fakeOnePasswordCLI(t, `echo "[ERROR] You are not currently signed in." >&2; exit 1`)

	out, code := runConnectionsCommand(t, "vaults", "-o", "json")
	assert.Equal(t, 1, code)
	assert.JSONEq(t, `{"error":"op vault list failed: [ERROR] You are not currently signed in."}`, out)

	out, code = runConnectionsCommand(t, "vaults", "--provider", "doppler", "-o", "json")
	assert.Equal(t, 1, code)
	assert.JSONEq(t, `{"error":"unsupported vault scheme \"doppler\", supported: op://"}`, out)
}
