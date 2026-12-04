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
		conn        any
		field, want string
	}{
		{GoogleCloudPlatformConnection{}, "service_account_file", "service_account_json"},
		{GoogleCloudPlatformConnection{}, "Service Account File", "service_account_json"},
		{SnowflakeConnection{}, "private_key_path", "private_key"},
		{AppStoreConnection{}, "key_path", "key"},
		{AppleAdsConnection{}, "key_path", "key_path"},
	} {
		got := settingKeyForLabel(reflect.TypeOf(tc.conn), attachmentPrefix+tc.field)
		assert.Equal(t, tc.want, got, "%T %s", tc.conn, tc.field)
	}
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

// onePasswordItemWithFiles serves an item with the given fields and files and serves each file's content from
// contents, logging every op read to the returned file.
func onePasswordItemWithFiles(t *testing.T, fields, files string, contents map[string]string) string {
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
	reads := onePasswordItemWithFiles(t,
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
func TestAnAttachmentNoFieldNamesIsNeverDownloaded(t *testing.T) {
	reads := onePasswordItemWithFiles(t,
		`[{"label":"host","value":"db"}]`,
		`[{"name":"service_account_file.json","size":20},{"name":"private_key.pem","size":20}]`, nil)

	fields, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/bq")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"host": "db"}, fields, "a file named after a setting isn't read without a field naming it")
	assert.NoFileExists(t, reads)
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAKeyFileFieldThatNamesNoAttachmentIsStillRefused(t *testing.T) {
	onePasswordItemWithFiles(t,
		`[{"label":"service_account_file","value":"/keys/bq.json"}]`,
		`[{"name":"keyfile.json","size":20}]`, nil)
	cfg := loadWithVault(t, linkedBigQuery, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "bq")
	require.ErrorContains(t, err, "'service_account_file' can't be read from op://Eng/bq because it makes Bruin use a file, folder or login on this machine")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestARemotePathFieldNeverNamesAnAttachment(t *testing.T) {
	for _, field := range []string{"path_to_file", "ssl_ca_path"} {
		t.Run(field, func(t *testing.T) {
			reads := onePasswordItemWithFiles(t,
				`[{"label":"`+field+`","value":"data.csv"}]`,
				`[{"name":"data.csv","size":20}]`, nil)

			fields, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/s3")
			require.NoError(t, err)
			assert.Equal(t, map[string]string{field: "data.csv"}, fields)
			assert.NoFileExists(t, reads, "data.csv is never downloaded")
		})
	}
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestANamedKeyFileIsRefusedWhereTheTypeHasNoSettingForItsContents(t *testing.T) {
	onePasswordItemWithFiles(t,
		`[{"label":"key_path","value":"key.p8"}]`,
		`[{"name":"key.p8","size":20}]`,
		map[string]string{"op://vault1/item1/key.p8": "-----BEGIN PRIVATE KEY-----"})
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

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestANamedKeyFileAndAFieldCannotSetTheSameSetting(t *testing.T) {
	onePasswordItemWithFiles(t,
		`[{"label":"service_account_file","value":"keyfile.json"},{"label":"service_account_json","value":"{}"}]`,
		`[{"name":"keyfile.json","size":20}]`,
		map[string]string{"op://vault1/item1/keyfile.json": `{"type":"other"}`})
	cfg := loadWithVault(t, linkedBigQuery, &cachingFetcher{next: defaultVaultProviders})

	_, err := cfg.ExternalVaultConnection(t.Context(), "bq")
	require.ErrorContains(t, err, "the file named by 'service_account_file' and the field 'service_account_json' both set 'service_account_json'")
	assert.NotContains(t, err.Error(), "other")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestAFieldCannotUseTheLabelKeptForKeyFiles(t *testing.T) {
	onePasswordItemWithFiles(t,
		`[{"label":"private_key_path","value":"rsa_key.p8"},{"label":"attachment:private_key_path","value":"other"}]`,
		`[{"name":"rsa_key.p8","size":20}]`,
		map[string]string{"op://vault1/item1/rsa_key.p8": "-----BEGIN PRIVATE KEY-----"})

	_, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
	require.ErrorContains(t, err, `the item has a field labelled "attachment:private_key_path"; labels starting with "attachment:" are kept for key files, rename it`)
	assert.NotContains(t, err.Error(), "other")
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestTwoFieldsCannotNameTheSameAttachment(t *testing.T) {
	onePasswordItemWithFiles(t,
		`[{"label":"key_path","value":"key.p8"},{"label":"private_key_path","value":"key.p8"}]`,
		`[{"name":"key.p8","size":20}]`, nil)

	_, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
	require.ErrorContains(t, err, `the fields "key_path" and "private_key_path" both name the attachment "key.p8"`)
}

//nolint:paralleltest // it replaces PATH and the op time limit.
func TestOnePasswordRefusesAttachmentsItCannotUse(t *testing.T) {
	for _, tc := range []struct{ name, file, size, content, err string }{
		{name: "too large", file: "rsa_key.p8", size: "2000000", err: `the attachment "rsa_key.p8" is larger than 1 MiB`},
		{name: "unreadable name", file: "rsa_key(1).p8", size: "10", err: `the attachment "rsa_key(1).p8" can't be read`},
		{name: "larger than reported", file: "rsa_key.p8", size: "10", content: strings.Repeat("k", maxAttachmentSize+1), err: `the attachment "rsa_key.p8" is larger than 1 MiB`},
		{name: "not text", file: "rsa_key.p8", size: "10", content: `\377\376`, err: `the attachment "rsa_key.p8" is not text`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onePasswordItemWithFiles(t,
				`[{"label":"private_key_path","value":"`+tc.file+`"}]`,
				`[{"name":"`+tc.file+`","size":`+tc.size+`}]`,
				map[string]string{"op://vault1/item1/" + tc.file: tc.content})
			_, err := onePasswordCLI{}.FetchItem(t.Context(), "Eng/sf")
			require.ErrorContains(t, err, tc.err)
		})
	}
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
