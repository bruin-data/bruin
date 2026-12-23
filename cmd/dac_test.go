//go:build !windows

package cmd

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/dac"
	"github.com/bruin-data/bruin/pkg/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// fakeDacScript prints its arguments one per line, then the dac variables, and
// exits with FAKE_DAC_EXIT.
const fakeDacScript = `#!/bin/sh
for arg in "$@"; do printf 'arg=%s\n' "$arg"; done
printf 'DAC_BRUIN_PATH=%s\n' "$DAC_BRUIN_PATH"
printf 'DAC_HOST=%s\n' "$DAC_HOST"
printf 'DAC_NO_UPDATE_CHECK=%s\n' "$DAC_NO_UPDATE_CHECK"
printf 'TELEMETRY_OPTOUT=%s\n' "$TELEMETRY_OPTOUT"
printf 'stdin=%s\n' "$(cat)"
echo "dac stderr" >&2
exit "${FAKE_DAC_EXIT:-0}"
`

func runBruinDac(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	app := &cli.Command{
		Name:      "bruin",
		Reader:    strings.NewReader("piped input"),
		Writer:    &stdout,
		ErrWriter: &stderr,
		Commands:  []*cli.Command{Dac()},
		// cli exits the process for ExitCoder errors, which would kill the test binary.
		ExitErrHandler: func(context.Context, *cli.Command, error) {},
	}
	err := app.Run(context.Background(), append([]string{"bruin", "dac"}, args...))
	return stdout.String(), stderr.String(), err
}

func useFakeDac(t *testing.T) {
	t.Helper()
	fake := filepath.Join(t.TempDir(), "dac")
	require.NoError(t, os.WriteFile(fake, []byte(fakeDacScript), 0o755)) //nolint:gosec
	t.Setenv(dacBinaryOverrideEnv, fake)
	t.Setenv("FAKE_DAC_EXIT", "")
	t.Setenv("TELEMETRY_OPTOUT", "")
}

func TestDac_PassesArgumentsUnparsed(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	useFakeDac(t)

	for _, args := range [][]string{
		{"serve", "--dir", "my project", "--port", "8321"},
		{"--help"},
		{"help"},
		{"-c", ".bruin.yml", "check", "--", "--not-a-bruin-flag"},
		{"serve", "install"},
	} {
		stdout, stderr, err := runBruinDac(t, args...)
		require.NoError(t, err)

		var got []string
		for _, line := range strings.Split(stdout, "\n") {
			if value, ok := strings.CutPrefix(line, "arg="); ok {
				got = append(got, value)
			}
		}
		assert.Equal(t, args, got)
		assert.Contains(t, stdout, "stdin=piped input\n")
		assert.Equal(t, "dac stderr\n", stderr)
	}
}

func TestDac_SetsHostEnvironment(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	useFakeDac(t)
	bruinPath, err := os.Executable()
	require.NoError(t, err)

	stdout, _, err := runBruinDac(t, "check")
	require.NoError(t, err)
	assert.Contains(t, stdout, "DAC_BRUIN_PATH="+bruinPath+"\n")
	assert.Contains(t, stdout, "DAC_HOST=bruin\n")
	assert.Contains(t, stdout, "DAC_NO_UPDATE_CHECK=1\n")
	assert.Contains(t, stdout, "TELEMETRY_OPTOUT=\n")
}

func TestDac_TelemetryOptOutReachesDac(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	useFakeDac(t)
	previous := telemetry.OptOut
	telemetry.OptOut = true
	t.Cleanup(func() { telemetry.OptOut = previous })

	stdout, _, err := runBruinDac(t, "check")
	require.NoError(t, err)
	assert.Contains(t, stdout, "TELEMETRY_OPTOUT=1\n")
}

func TestDac_PassesExitCode(t *testing.T) {
	useFakeDac(t)
	t.Setenv("FAKE_DAC_EXIT", "4")

	_, stderr, err := runBruinDac(t, "check")
	var exitCoder cli.ExitCoder
	require.ErrorAs(t, err, &exitCoder)
	assert.Equal(t, 4, exitCoder.ExitCode())
	assert.Empty(t, exitCoder.Error(), "Bruin must not add its own message to dac's failure")
	assert.Equal(t, "dac stderr\n", stderr)
}

func TestDac_ReportsMissingBinary(t *testing.T) {
	t.Setenv(dacBinaryOverrideEnv, filepath.Join(t.TempDir(), "missing-dac"))

	stdout, stderr, err := runBruinDac(t, "check")
	var exitCoder cli.ExitCoder
	require.ErrorAs(t, err, &exitCoder)
	assert.Equal(t, 1, exitCoder.ExitCode())
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "failed to run dac at ")
}

// useTempBruinHome points Bruin's home directory at an empty temp directory and
// returns where `bruin dac` keeps the managed dac there.
func useTempBruinHome(t *testing.T) (string, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("BRUIN_HOME", home)
	installer, err := dac.NewInstaller(home, io.Discard)
	require.NoError(t, err)
	return home, installer.BinaryPath()
}

func TestDacInstall_ReusesManagedBinaryWithoutRunningIt(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	// The override must not be used or run: install always manages its own copy.
	useFakeDac(t)
	_, binaryPath := useTempBruinHome(t)
	marker := filepath.Join(t.TempDir(), "ran")
	require.NoError(t, os.MkdirAll(filepath.Dir(binaryPath), 0o755))
	require.NoError(t, os.WriteFile(binaryPath, []byte("#!/bin/sh\ntouch "+marker+"\n"), 0o755)) //nolint:gosec

	stdout, stderr, err := runBruinDac(t, "install")
	require.NoError(t, err)
	assert.Equal(t, binaryPath+"\n", stdout)
	assert.Empty(t, stderr, "an installed dac is reused without downloading")
	assert.NoFileExists(t, marker, "install must not start dac")
}

func TestDacInstall_Help(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	home, _ := useTempBruinHome(t)

	for _, flag := range []string{"--help", "-h"} {
		stdout, _, err := runBruinDac(t, "install", flag)
		require.NoError(t, err)
		assert.Contains(t, stdout, "Usage: bruin dac install\n")
	}
	assert.NoDirExists(t, filepath.Join(home, "dac"), "help must not install dac")
}

func TestDacInstall_RejectsArguments(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	home, _ := useTempBruinHome(t)

	stdout, stderr, err := runBruinDac(t, "install", "--force")
	var exitCoder cli.ExitCoder
	require.ErrorAs(t, err, &exitCoder)
	assert.Equal(t, 1, exitCoder.ExitCode())
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "`bruin dac install` takes no arguments")
	assert.NoDirExists(t, filepath.Join(home, "dac"))
}
