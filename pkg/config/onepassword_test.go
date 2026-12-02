package config

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseOnePasswordPath(t *testing.T) {
	t.Parallel()

	vault, item, err := parseOnePasswordPath("Shared Vault/bruin my pg")
	require.NoError(t, err)
	assert.Equal(t, "Shared Vault", vault)
	assert.Equal(t, "bruin my pg", item)

	for _, path := range []string{"Private", "/item", "Private/", "Private/item/password", "-x/item", "Private/--account=other"} {
		_, _, err := parseOnePasswordPath(path)
		assert.Error(t, err, path)
	}
}

// fakeOpCLI puts a stand-in op running script on PATH and shortens the op time limit for the test.
func fakeOpCLI(t *testing.T, script string, timeout time.Duration) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in op CLI is a shell script")
	}
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "op"), []byte("#!/bin/sh\n"+script+"\n"), 0o755)) //nolint:gosec // the stand-in CLI has to be executable
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	previous := onePasswordTimeout
	onePasswordTimeout = timeout
	t.Cleanup(func() { onePasswordTimeout = previous })
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestRunOnePasswordStopsWhenOpDoesNotAnswer(t *testing.T) {
	fakeOpCLI(t, "exec sleep 30", 200*time.Millisecond)

	started := time.Now()
	_, err := runOnePassword(t.Context(), "item", "get", "pg", "--vault", "Private")
	require.ErrorContains(t, err, "op item get did not finish within 200ms")
	require.ErrorContains(t, err, "OP_SERVICE_ACCOUNT_TOKEN")
	assert.Less(t, time.Since(started), 10*time.Second)
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestRunOnePasswordReportsTheCallersDeadline(t *testing.T) {
	fakeOpCLI(t, "exec sleep 30", time.Minute)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := runOnePassword(ctx, "item", "get", "pg", "--vault", "Private")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotContains(t, err.Error(), "did not finish within")
}

func TestOnePasswordGetsNoInputWithoutATerminal(t *testing.T) {
	t.Parallel()

	// go test never gives a test a terminal, so op must get no input here.
	assert.Nil(t, onePasswordInput())
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestOnePasswordListsVaults(t *testing.T) {
	fakeOpCLI(t, `echo '[{"id":"abc","name":"Private","content_version":3},{"id":"def","name":"Shared"}]'`, 5*time.Second)

	vaults, err := onePasswordCLI{}.ListVaults(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []vaultInfo{{ID: "abc", Name: "Private"}, {ID: "def", Name: "Shared"}}, vaults)
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestOnePasswordListVaultsRejectsOutputItCantRead(t *testing.T) {
	fakeOpCLI(t, "echo 'not json'", 5*time.Second)

	_, err := onePasswordCLI{}.ListVaults(t.Context())
	require.EqualError(t, err, "could not parse the output of op vault list")
}
