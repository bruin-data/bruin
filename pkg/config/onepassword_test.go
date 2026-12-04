package config

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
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

func TestAttachmentSettingDependsOnTheConnectionType(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		conn       any
		file, want string
	}{
		{GoogleCloudPlatformConnection{}, "service_account_json.json", "service_account_json"},
		{GoogleCloudPlatformConnection{}, "service_account_file.json", "service_account_json"},
		{GoogleCloudPlatformConnection{}, "Service Account File.json", "service_account_json"},
		{SnowflakeConnection{}, "private_key.pem", "private_key"},
		{SnowflakeConnection{}, "private-key-path.p8", "private_key"},
		{AppStoreConnection{}, "key_path.p8", "key"},
		{AppleAdsConnection{}, "key_path.p8", "key_path"},
		{MySQLConnection{}, "ssl_ca_path.pem", "ssl_ca_path"},
	} {
		got := settingKeyForLabel(reflect.TypeOf(tc.conn), attachmentPrefix+tc.file)
		assert.Equal(t, tc.want, got, "%T %s", tc.conn, tc.file)
	}

	assert.True(t, isSettingAttachment("private_key.pem"))
	assert.False(t, isSettingAttachment("bq-key.json"))
	assert.False(t, isSettingAttachment("diagram.png"))
	assert.False(t, isSettingAttachment("name.pdf"), "an item can't set name")
	assert.False(t, isSettingAttachment("bruin_external_vault.txt"))
}

// onePasswordItemWithFiles serves an item with the given files and serves each file's content from contents, logging
// every op read to the returned file.
func onePasswordItemWithFiles(t *testing.T, files string, contents map[string]string) string {
	t.Helper()
	return onePasswordItemWithFieldsAndFiles(t, `[{"label":"host","value":"db"}]`, files, contents)
}

func onePasswordItemWithFieldsAndFiles(t *testing.T, fields, files string, contents map[string]string) string {
	t.Helper()
	reads := filepath.Join(t.TempDir(), "reads.log")
	var script strings.Builder
	script.WriteString(`case "$1 $2" in
  "item get") echo '{"id":"item1","vault":{"id":"vault1"},"fields":` + fields + `,"files":` + files + `}' ;;
  "read --no-newline") echo "$3" >> '` + reads + `'
    case "$3" in
`)
	for ref, content := range contents {
		script.WriteString("      '" + ref + "') printf '%b' '" + content + "' ;;\n")
	}
	script.WriteString(`      *) echo "no such file" >&2; exit 1 ;;
    esac ;;
  *) exit 1 ;;
esac`)
	fakeOpCLI(t, script.String(), 5*time.Second)
	return reads
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestOnePasswordReadsOnlyAttachmentsNamedAfterASetting(t *testing.T) {
	reads := onePasswordItemWithFiles(t,
		`[{"name":"service_account_file.json","size":20},{"name":"diagram.png","size":900000}]`,
		map[string]string{"op://vault1/item1/service_account_file.json": `{"type":"key"}`})

	fields, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/bq")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"host": "db", "attachment:service_account_file.json": `{"type":"key"}`}, fields)

	logged, err := os.ReadFile(reads)
	require.NoError(t, err)
	assert.Equal(t, "op://vault1/item1/service_account_file.json\n", string(logged), "the diagram is never downloaded")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestOnePasswordRefusesAttachmentsItCannotUse(t *testing.T) {
	for _, tc := range []struct{ name, files, content, err string }{
		{name: "too large", files: `[{"name":"private_key.pem","size":2000000}]`, err: `the attachment "private_key.pem" is larger than 1 MiB`},
		{name: "unreadable name", files: `[{"name":"private_key.p(8)","size":10}]`, err: `the attachment "private_key.p(8)" can't be read`},
		{name: "larger than reported", files: `[{"name":"private_key.pem","size":10}]`, content: strings.Repeat("k", maxAttachmentSize+1), err: `the attachment "private_key.pem" is larger than 1 MiB`},
		{name: "not text", files: `[{"name":"private_key.pem","size":10}]`, content: `\377\376`, err: `the attachment "private_key.pem" is not text`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onePasswordItemWithFiles(t, tc.files, map[string]string{"op://vault1/item1/private_key.pem": tc.content})
			_, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
			require.ErrorContains(t, err, tc.err)
		})
	}
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestALinkedConnectionReadsAKeyAttachedToItsItem(t *testing.T) {
	onePasswordItemWithFiles(t, `[{"name":"service_account_file.json","size":20}]`,
		map[string]string{"op://vault1/item1/service_account_file.json": `{"type":"service_account"}`})
	cfg := loadWithVault(t, `
environments:
  default:
    connections:
      google_cloud_platform:
        - name: bq
          project_id: analytics
          bruin_external_vault: op://Eng/bq
`, &cachingFetcher{next: defaultVaultProviders})

	resolved, err := cfg.ExternalVaultConnection(t.Context(), "bq")
	require.NoError(t, err)
	bq, ok := resolved.SelectedEnvironment.Connections.GetConnection("bq").(*GoogleCloudPlatformConnection)
	require.True(t, ok)
	assert.JSONEq(t, `{"type":"service_account"}`, bq.ServiceAccountJSON)
	assert.Empty(t, bq.ServiceAccountFile, "an attachment never sets a path on this machine")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAnAttachmentNamedAfterAPathSettingIsRefused(t *testing.T) {
	onePasswordItemWithFiles(t, `[{"name":"ssl_ca_path.pem","size":20}]`,
		map[string]string{"op://vault1/item1/ssl_ca_path.pem": `-----BEGIN CERTIFICATE-----`})
	cfg := loadWithVault(t, `
environments:
  default:
    connections:
      mysql:
        - name: db
          bruin_external_vault: op://Eng/db
`, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "db")
	require.ErrorContains(t, err, "'ssl_ca_path' can't be read from op://Eng/db because it makes Bruin use a file, folder or login on this machine")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAFieldAndAnAttachmentCannotSetTheSameSetting(t *testing.T) {
	onePasswordItemWithFiles(t, `[{"name":"host.txt","size":10}]`, map[string]string{"op://vault1/item1/host.txt": "other"})
	cfg := loadWithVault(t, `
environments:
  default:
    connections:
      postgres:
        - name: db
          bruin_external_vault: op://Eng/db
`, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "db")
	require.ErrorContains(t, err, "the attachment 'host.txt' and the field 'host' both set 'host'")
	assert.NotContains(t, err.Error(), "other")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAnAppleAdsKeyPathAttachmentIsRefusedNotDropped(t *testing.T) {
	onePasswordItemWithFiles(t, `[{"name":"key_path.p8","size":20}]`, map[string]string{"op://vault1/item1/key_path.p8": "-----BEGIN PRIVATE KEY-----"})
	cfg := loadWithVault(t, `
environments:
  default:
    connections:
      appleads:
        - name: ads
          bruin_external_vault: op://Eng/ads
`, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "ads")
	require.ErrorContains(t, err, "'key_path' can't be read from op://Eng/ads because it makes Bruin use a file, folder or login on this machine")
}

func TestCappedBufferKeepsNothingPastItsLimit(t *testing.T) {
	t.Parallel()

	buf := &cappedBuffer{limit: 10}
	_, err := buf.Write([]byte("12345"))
	require.NoError(t, err)
	_, err = buf.Write([]byte("678901"))
	require.ErrorIs(t, err, errOutputTooLarge)
	assert.True(t, buf.exceeded)
	assert.Equal(t, "12345", buf.buf.String())
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestRunOpStopsReadingOutputPastTheLimit(t *testing.T) {
	fakeOpCLI(t, "head -c 52428800 /dev/zero", 30*time.Second)

	out, err := runOp(t.Context(), nil, maxAttachmentSize, "read", "--no-newline", "op://v/i/private_key.pem")
	require.ErrorIs(t, err, errOutputTooLarge)
	assert.Nil(t, out)
}

const linkedBigQuery = `
environments:
  default:
    connections:
      google_cloud_platform:
        - name: bq
          project_id: analytics
          bruin_external_vault: op://Eng/bq
`

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAKeyFileFieldCanNameAnAttachment(t *testing.T) {
	reads := onePasswordItemWithFieldsAndFiles(t,
		`[{"label":"service_account_file","value":"keyfile.json"}]`,
		`[{"name":"keyfile.json","size":20},{"name":"README.md","size":20}]`,
		map[string]string{"op://vault1/item1/keyfile.json": `{"type":"service_account"}`})
	cfg := loadWithVault(t, linkedBigQuery, &cachingFetcher{next: defaultVaultProviders})

	resolved, err := cfg.ExternalVaultConnection(t.Context(), "bq")
	require.NoError(t, err)
	bq, ok := resolved.SelectedEnvironment.Connections.GetConnection("bq").(*GoogleCloudPlatformConnection)
	require.True(t, ok)
	assert.JSONEq(t, `{"type":"service_account"}`, bq.ServiceAccountJSON)
	assert.Empty(t, bq.ServiceAccountFile, "the field never becomes a path on this machine")

	logged, err := os.ReadFile(reads)
	require.NoError(t, err)
	assert.Equal(t, "op://vault1/item1/keyfile.json\n", string(logged), "the README is never downloaded")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAKeyFileFieldThatNamesNoAttachmentIsStillRefused(t *testing.T) {
	onePasswordItemWithFieldsAndFiles(t,
		`[{"label":"service_account_file","value":"/keys/bq.json"}]`,
		`[{"name":"keyfile.json","size":20}]`, nil)
	cfg := loadWithVault(t, linkedBigQuery, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "bq")
	require.ErrorContains(t, err, "'service_account_file' can't be read from op://Eng/bq because it makes Bruin use a file, folder or login on this machine")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAttachmentsNamedByFieldsAreReadOnce(t *testing.T) {
	t.Run("named after a setting too", func(t *testing.T) {
		reads := onePasswordItemWithFieldsAndFiles(t,
			`[{"label":"private_key_path","value":"private_key.pem"}]`,
			`[{"name":"private_key.pem","size":20}]`,
			map[string]string{"op://vault1/item1/private_key.pem": "-----BEGIN PRIVATE KEY-----"})

		fields, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"attachment:private_key_path.pem": "-----BEGIN PRIVATE KEY-----"}, fields)
		logged, err := os.ReadFile(reads)
		require.NoError(t, err)
		assert.Equal(t, "op://vault1/item1/private_key.pem\n", string(logged))
	})

	t.Run("named by two fields", func(t *testing.T) {
		onePasswordItemWithFieldsAndFiles(t,
			`[{"label":"key_path","value":"key.p8"},{"label":"private_key_path","value":"key.p8"}]`,
			`[{"name":"key.p8","size":20}]`, nil)

		_, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
		require.ErrorContains(t, err, `the fields "key_path" and "private_key_path" both name the attachment "key.p8"`)
	})
}

func TestOnlyKeyFileSettingsCanNameAnAttachment(t *testing.T) {
	t.Parallel()

	for _, key := range []string{"service_account_file", "private_key_path", "key_path", "cert_path"} {
		assert.True(t, isKeyFileSetting(key), key)
	}
	for _, key := range []string{"path_to_file", "ssl_ca_path", "path", "temp_directory", "service_account_json"} {
		assert.False(t, isKeyFileSetting(key), key)
	}
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestARemotePathFieldNeverNamesAnAttachment(t *testing.T) {
	reads := onePasswordItemWithFieldsAndFiles(t,
		`[{"label":"path_to_file","value":"data.csv"}]`,
		`[{"name":"data.csv","size":20}]`, nil)

	fields, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/s3")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"path_to_file": "data.csv"}, fields)
	assert.NoFileExists(t, reads, "data.csv is never downloaded")
}
