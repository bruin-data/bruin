package cmd

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

// fakeConnGetter is a config.ConnectionDetailsGetter that returns preconfigured
// connection details by name.
type fakeConnGetter struct{ conns map[string]any }

func (f fakeConnGetter) GetConnectionDetails(name string) any { return f.conns[name] }
func (f fakeConnGetter) GetConnectionType(string) string      { return "" }

// recordingConnGetter records which connections were read, so a test can prove a
// connection was never asked for.
type recordingConnGetter struct {
	fakeConnGetter
	read map[string]bool
}

func (r recordingConnGetter) GetConnectionDetails(name string) any {
	r.read[name] = true
	return r.fakeConnGetter.GetConnectionDetails(name)
}

// lazyMaskingConnGetter stands in for the external-vault manager, which masks each
// vault connection as it reads it.
type lazyMaskingConnGetter struct{ recordingConnGetter }

func (lazyMaskingConnGetter) MaskSecretsWith(*mask.Masker) {}

// TestCollectRunSecrets_ReadsOnlySelectedAssetsConnections proves connections are
// read only for the assets the run selected, not for every asset in the pipeline.
func TestCollectRunSecrets_ReadsOnlySelectedAssetsConnections(t *testing.T) {
	t.Parallel()
	selected := &pipeline.Asset{Name: "selected", Type: pipeline.AssetTypePostgresQuery, Connection: "selected-pg"}
	other := &pipeline.Asset{Name: "other", Type: pipeline.AssetTypePostgresQuery, Connection: "other-pg"}
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{selected, other}}
	connMgr := recordingConnGetter{
		fakeConnGetter: fakeConnGetter{conns: map[string]any{
			"selected-pg": &config.PostgresConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "selected-pg"}, Password: "SELECTED_PASSWORD"},
			"other-pg":    &config.PostgresConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "other-pg"}, Password: "OTHER_PASSWORD"},
		}},
		read: map[string]bool{},
	}

	secrets, _ := collectRunSecrets(p, []*pipeline.Asset{selected}, nil, connMgr)

	if !slices.Contains(secrets, "SELECTED_PASSWORD") {
		t.Errorf("selected asset's connection secret not collected; got %v", secrets)
	}
	if connMgr.read["other-pg"] {
		t.Errorf("connection of an unselected asset was read")
	}
}

// vaultLinkedConfig has one connection linked to an external vault and one local one.
func vaultLinkedConfig() (*config.Config, *pipeline.Pipeline) {
	cfg := &config.Config{
		SelectedEnvironment: &config.Environment{
			Connections: &config.Connections{
				Postgres: []config.PostgresConnection{
					{ConnectionMetadata: config.ConnectionMetadata{Name: "vault-pg", ExternalVaultLink: config.ExternalVaultLink{ExternalVault: "op://Private/pg"}}},
					{ConnectionMetadata: config.ConnectionMetadata{Name: "local-pg"}, Password: "LOCAL_PASSWORD"},
				},
			},
		},
	}
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{
		{Name: "a", Type: pipeline.AssetTypePostgresQuery, Connection: "vault-pg"},
		{Name: "b", Type: pipeline.AssetTypePostgresQuery, Connection: "local-pg"},
	}}
	return cfg, p
}

// TestCollectRunSecrets_SkipsVaultConnections proves a vault-backed connection is
// not read up front when the manager masks it itself as the run opens it.
func TestCollectRunSecrets_SkipsVaultConnections(t *testing.T) {
	t.Parallel()
	cfg, p := vaultLinkedConfig()
	connMgr := lazyMaskingConnGetter{recordingConnGetter{
		fakeConnGetter: fakeConnGetter{conns: map[string]any{
			"local-pg": &config.PostgresConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "local-pg"}, Password: "LOCAL_PASSWORD"},
		}},
		read: map[string]bool{},
	}}

	collectRunSecrets(p, p.Assets, cfg, connMgr)

	if connMgr.read["vault-pg"] {
		t.Errorf("vault-backed connection was read up front")
	}
	if !connMgr.read["local-pg"] {
		t.Errorf("local connection was not read")
	}
}

// TestCollectRunSecrets_ReadsVaultLinkedConnectionsFromOtherBackends proves a
// connection linked to a vault in .bruin.yml is still read when another secrets
// backend (e.g. --secrets-backend aws) serves it: that manager masks nothing itself.
func TestCollectRunSecrets_ReadsVaultLinkedConnectionsFromOtherBackends(t *testing.T) {
	t.Parallel()
	cfg, p := vaultLinkedConfig()
	connMgr := recordingConnGetter{
		fakeConnGetter: fakeConnGetter{conns: map[string]any{
			"vault-pg": &config.PostgresConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "vault-pg"}, Password: "BACKEND_PASSWORD"},
		}},
		read: map[string]bool{},
	}

	secrets, _ := collectRunSecrets(p, p.Assets, cfg, connMgr)

	if !slices.Contains(secrets, "BACKEND_PASSWORD") {
		t.Errorf("secret from the backend's connection not collected; got %v", secrets)
	}
}

// TestCollectRunSecrets_ScopesFileReadsToUsedConnections proves the memory/leak
// balance: inline secrets are collected from every configured connection, but
// credential-file CONTENTS are read only for connections the run actually uses —
// an unused connection's file is never opened.
func TestCollectRunSecrets_ScopesFileReadsToUsedConnections(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	usedFile := dir + "/used.json"
	unusedFile := dir + "/unused.json"
	if err := os.WriteFile(usedFile, []byte("USED_FILE_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unusedFile, []byte("UNUSED_FILE_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		SelectedEnvironment: &config.Environment{
			Connections: &config.Connections{
				GoogleCloudPlatform: []config.GoogleCloudPlatformConnection{
					{ConnectionMetadata: config.ConnectionMetadata{Name: "used-gcp"}, ServiceAccountJSON: "USED_INLINE", ServiceAccountFile: usedFile},
					{ConnectionMetadata: config.ConnectionMetadata{Name: "unused-gcp"}, ServiceAccountJSON: "UNUSED_INLINE", ServiceAccountFile: unusedFile},
				},
			},
		},
	}
	p := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{
			{
				Name:       "a",
				Type:       pipeline.AssetTypeIngestr,
				Connection: "used-gcp",
				Parameters: pipeline.ParameterMap{"source_connection": "used-gcp"},
			},
		},
	}
	connMgr := fakeConnGetter{conns: map[string]any{
		"used-gcp": &config.GoogleCloudPlatformConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "used-gcp"}, ServiceAccountJSON: "USED_INLINE", ServiceAccountFile: usedFile},
	}}

	secrets, unreadable := collectRunSecrets(p, p.Assets, cfg, connMgr)
	got := map[string]bool{}
	for _, s := range secrets {
		got[s] = true
	}

	// Inline secrets from every configured connection (used and unused).
	for _, want := range []string{"USED_INLINE", "UNUSED_INLINE"} {
		if !got[want] {
			t.Errorf("inline secret %q not collected; got %v", want, secrets)
		}
	}
	// The used connection's credential file is read and collected.
	if !got["USED_FILE_SECRET"] {
		t.Errorf("used connection's file contents not collected; got %v", secrets)
	}
	// The unused connection's file is never read.
	if got["UNUSED_FILE_SECRET"] {
		t.Errorf("unused connection's file was read; it should be skipped; got %v", secrets)
	}
	if len(unreadable) != 0 {
		t.Errorf("expected no unreadable files, got %v", unreadable)
	}
}

// TestCollectRunSecrets_ReportsUnreadableUsedFile proves a used connection whose
// credential file cannot be read is reported (not silently dropped).
func TestCollectRunSecrets_ReportsUnreadableUsedFile(t *testing.T) {
	t.Parallel()
	missing := t.TempDir() + "/missing.json" // absolute, does not exist
	p := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{
			{
				Name:       "a",
				Type:       pipeline.AssetTypeIngestr,
				Connection: "gcp",
				Parameters: pipeline.ParameterMap{"source_connection": "gcp"},
			},
		},
	}
	connMgr := fakeConnGetter{conns: map[string]any{
		"gcp": &config.GoogleCloudPlatformConnection{ConnectionMetadata: config.ConnectionMetadata{Name: "gcp"}, ServiceAccountFile: missing},
	}}

	secrets, unreadable := collectRunSecrets(p, p.Assets, nil, connMgr)
	if len(secrets) != 0 {
		t.Errorf("expected no secrets for missing file, got %v", secrets)
	}
	if len(unreadable) != 1 || unreadable[0] != missing {
		t.Errorf("expected unreadable [%s], got %v", missing, unreadable)
	}
}

// TestLogOutputMasksLogFile proves the sink masks anything written to os.Stdout
// before it reaches the log file. Not parallel: it swaps global os.Stdout/Stderr.
func TestLogOutputMasksLogFile(t *testing.T) { //nolint:paralleltest // mutates global os.Stdout
	origOut, origErr := os.Stdout, os.Stderr
	defer func() {
		os.Stdout, os.Stderr = origOut, origErr
		log.SetOutput(origErr)
	}()

	logPath := filepath.Join(t.TempDir(), "run.log")
	masker := mask.New([]string{"supersecret-value"})

	cleanup, err := logOutput(logPath, io.Discard, masker)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("connecting with token=supersecret-value now")
	cleanup() // closes the pipe, flushes, waits for the copy goroutine

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	got := string(data)
	if strings.Contains(got, "supersecret-value") {
		t.Fatalf("secret leaked to log file: %q", got)
	}
	if !strings.Contains(got, mask.Mask) {
		t.Fatalf("mask not applied in log file: %q", got)
	}
}

// TestLogOutputMasksTerminalWithoutLogFile proves the --no-log-file path (empty
// logPath) still masks terminal output and writes no file.
func TestLogOutputMasksTerminalWithoutLogFile(t *testing.T) { //nolint:paralleltest // mutates global os.Stdout
	origOut, origErr := os.Stdout, os.Stderr
	defer func() {
		os.Stdout, os.Stderr = origOut, origErr
		log.SetOutput(origErr)
	}()

	var term bytes.Buffer
	masker := mask.New([]string{"supersecret-value"})

	cleanup, err := logOutput("", &term, masker) // empty logPath => no file
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("connecting with token=supersecret-value now")
	cleanup() // closes the pipe, flushes, waits for the copy goroutine

	got := term.String()
	if strings.Contains(got, "supersecret-value") {
		t.Fatalf("secret leaked to terminal: %q", got)
	}
	if !strings.Contains(got, mask.Mask) {
		t.Fatalf("mask not applied to terminal: %q", got)
	}
}
