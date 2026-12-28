package secrets

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	ksm "github.com/keeper-security/secrets-manager-go/core"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// mockKeeperRecordsClient returns fixed records, or a fixed error.
type mockKeeperRecordsClient struct {
	records []keeperRecord
	err     error
	delay   time.Duration
	reads   atomic.Int32
}

func (m *mockKeeperRecordsClient) ListRecords(context.Context) ([]keeperRecord, error) {
	m.reads.Add(1)
	time.Sleep(m.delay)
	return m.records, m.err
}

func newTestKeeperClient(mock *mockKeeperRecordsClient) *KeeperSecretsManagerClient {
	return newKeeperSecretsManagerClient(&mockLogger{}, mock)
}

func TestKeeperSecretsManagerClient_ReadsConnections(t *testing.T) {
	t.Parallel()
	mock := &mockKeeperRecordsClient{records: []keeperRecord{
		{uid: "1", title: "generic conn", note: testGenericSecretJSON},
		{uid: "2", title: "pg", note: `{"type": "postgres", "details": {"username": "u", "password": "p", "host": "h", "port": 1337, "database": "d", "schema": "s"}}`},
	}}
	c := newTestKeeperClient(mock)

	require.Equal(t, "somevalue", c.GetConnection("generic conn").(*config.GenericConnection).Value)
	require.Equal(t, "generic conn", c.GetConnectionDetails("generic conn").(*config.GenericConnection).Name)
	require.NotNil(t, c.GetConnection("pg"))
	require.Equal(t, "postgres", c.GetConnectionType("pg"))
	require.Equal(t, int32(1), mock.reads.Load(), "every connection must come from one read")
}

func TestKeeperSecretsManagerClient_NotFound(t *testing.T) {
	t.Parallel()
	c := newTestKeeperClient(&mockKeeperRecordsClient{records: []keeperRecord{{uid: "1", title: "PG", note: testGenericSecretJSON}}})

	_, err := c.ResolveConnection("pg")
	require.ErrorIs(t, err, config.ErrConnectionNotFound)
	require.ErrorContains(t, err, "none of the 1 records")
	require.Nil(t, c.GetConnection("pg"))
	require.NoError(t, c.LookupError("pg"))
}

func TestKeeperSecretsManagerClient_RejectsUnusableRecords(t *testing.T) {
	t.Parallel()
	c := newTestKeeperClient(&mockKeeperRecordsClient{records: []keeperRecord{
		{uid: "1", title: "login"},
		{uid: "2", title: "plain", note: "hunter2"},
		{uid: "3", title: "twice", note: testGenericSecretJSON},
		{uid: "4", title: "twice", note: testGenericSecretJSON},
	}})

	for name, want := range map[string]string{
		"login": "has no secured note",
		"plain": "failed to parse secret 'plain' as JSON",
		"twice": "2 Secure Note records shared with the Keeper application are titled 'twice'",
	} {
		_, err := c.ResolveConnection(name)
		require.ErrorContains(t, err, want)
		require.NotErrorIs(t, err, config.ErrConnectionNotFound)
		require.NotContains(t, err.Error(), "hunter2")
	}
}

func TestKeeperSecretsManagerClient_DuplicatesThatArentAmbiguous(t *testing.T) {
	t.Parallel()
	c := newTestKeeperClient(&mockKeeperRecordsClient{records: []keeperRecord{
		// Shared both directly and through a folder.
		{uid: "1", title: "shared-twice", note: testGenericSecretJSON},
		{uid: "1", title: "shared-twice", note: testGenericSecretJSON},
		// Only one of the two can hold a connection.
		{uid: "2", title: "with-login", note: testGenericSecretJSON},
		{uid: "3", title: "with-login"},
	}})

	require.NotNil(t, c.GetConnection("shared-twice"))
	require.NotNil(t, c.GetConnection("with-login"))
}

func TestKeeperSecretsManagerClient_GetConnectionsConfig(t *testing.T) {
	t.Parallel()
	mock := &mockKeeperRecordsClient{records: []keeperRecord{
		{uid: "1", title: "conn-b", note: testGenericSecretJSON},
		{uid: "2", title: "conn-a", note: testGenericSecretJSON},
		{uid: "3", title: "login"},
		{uid: "4", title: "wifi", note: "plain text"},
		{uid: "5", title: "twice", note: testGenericSecretJSON},
		{uid: "6", title: "twice", note: testGenericSecretJSON},
		{uid: "7", note: testGenericSecretJSON},
	}}

	connections, err := newTestKeeperClient(mock).GetConnectionsConfig()
	require.NoError(t, err)
	require.Len(t, connections.Generic, 2)
	require.Equal(t, "conn-a", connections.Generic[0].Name)
	require.Equal(t, "conn-b", connections.Generic[1].Name)
	require.Equal(t, int32(1), mock.reads.Load())

	_, err = newTestKeeperClient(&mockKeeperRecordsClient{err: errors.New("boom")}).GetConnectionsConfig()
	require.ErrorContains(t, err, "failed to read records from Keeper Secrets Manager: boom")
}

func TestKeeperSecretsManagerClient_ConcurrentLookupsShareOneRead(t *testing.T) {
	t.Parallel()
	mock := &mockKeeperRecordsClient{delay: 20 * time.Millisecond, records: []keeperRecord{
		{uid: "1", title: "a", note: testGenericSecretJSON},
		{uid: "2", title: "b", note: testGenericSecretJSON},
	}}
	c := newTestKeeperClient(mock)

	var wg sync.WaitGroup
	var found atomic.Int32
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.GetConnection([]string{"a", "b"}[i%2]) != nil {
				found.Add(1)
			}
		}()
	}
	wg.Wait()

	require.Equal(t, int32(20), found.Load())
	require.Equal(t, int32(1), mock.reads.Load())
}

func TestKeeperSecretsManagerClient_RetriesAfterAFailedRead(t *testing.T) {
	t.Parallel()
	mock := &mockKeeperRecordsClient{err: errors.New("network down")}
	c := newTestKeeperClient(mock)

	require.Nil(t, c.GetConnection("conn"))
	var unavailable *config.SecretsBackendUnavailableError
	require.ErrorAs(t, c.LookupError("conn"), &unavailable)

	mock.err = nil
	mock.records = []keeperRecord{{uid: "1", title: "conn", note: testGenericSecretJSON}}
	require.NotNil(t, c.GetConnection("conn"))
}

func TestKeeperReadError(t *testing.T) {
	t.Parallel()

	err := keeperReadError(errors.Wrap(&ksm.KeeperHTTPError{StatusCode: 403, ResultCode: "access_denied", Message: "nope"}, "POST Error"))
	require.ErrorContains(t, err, "access denied; check that the configuration's device still exists")
	require.ErrorContains(t, err, "nope")

	err = keeperReadError(&ksm.KeeperHTTPError{StatusCode: 403, ResultCode: "throttled", Message: "slow down"})
	require.ErrorContains(t, err, "slow down")
	require.NotContains(t, err.Error(), "access denied")

	err = keeperReadError(&ksm.KeeperHTTPError{StatusCode: 502, Body: []byte("<html>Bad gateway</html>")})
	require.EqualError(t, err, "failed to read records from Keeper Secrets Manager: HTTP status 502")
}

// testKeeperConfig returns a device configuration as Keeper issues it, and its application key.
func testKeeperConfig(t *testing.T) (map[string]string, []byte) {
	t.Helper()
	privateKey, err := ksm.GeneratePrivateKeyDer()
	require.NoError(t, err)
	appKey := bytes.Repeat([]byte{0xfb}, keeperAppKeySize)

	return map[string]string{
		"hostname":          "keepersecurity.eu",
		"clientId":          base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xfa}, 64)),
		"privateKey":        base64.StdEncoding.EncodeToString(privateKey),
		"appKey":            base64.StdEncoding.EncodeToString(appKey),
		"serverPublicKeyId": "10",
	}, appKey
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	out, err := json.Marshal(value)
	require.NoError(t, err)
	return string(out)
}

func TestParseKeeperConfig(t *testing.T) {
	t.Parallel()
	cfg, _ := testKeeperConfig(t)
	raw := mustJSON(t, cfg)

	for name, input := range map[string]string{
		"json":                raw,
		"base64":              base64.StdEncoding.EncodeToString([]byte(raw)) + "\n",
		"unpadded url base64": base64.RawURLEncoding.EncodeToString([]byte(raw)),
	} {
		got, err := parseKeeperConfig(input)
		require.NoError(t, err, name)
		require.Equal(t, cfg, got, name)
	}

	with := func(key string, value any) string {
		changed := map[string]any{}
		for k, v := range cfg {
			changed[k] = v
		}
		changed[key] = value
		return mustJSON(t, changed)
	}
	unbound := mustJSON(t, map[string]string{"clientKey": "c2VjcmV0", "clientId": cfg["clientId"], "privateKey": cfg["privateKey"]})
	for _, tt := range []struct{ name, input, want string }{
		{"one-time token", "US:s3cr3t-token", "ksm init default"},
		{"broken json", `{"appKey": "s3cr3t`, "expected JSON"},
		{"base64 of something else", base64.StdEncoding.EncodeToString([]byte("s3cr3t")), "expected JSON"},
		{"unbound", unbound, "hasn't been used yet"},
		{"missing key", with("privateKey", ""), "'privateKey' is missing"},
		{"wrong type", with("clientId", 5), "'clientId' is missing"},
		{"bad base64", with("privateKey", "s3cr3t!"), "'privateKey' is not valid base64"},
		{"short app key", with("appKey", "c2VjcmV0"), "'appKey' must be 32 bytes long, got 6"},
		{"not a key", with("privateKey", "c2VjcmV0"), "'privateKey' is not a valid private key"},
	} {
		_, err := parseKeeperConfig(tt.input)
		require.ErrorContains(t, err, tt.want, tt.name)
		require.NotContains(t, err.Error(), "s3cr3t", tt.name)
		require.NotContains(t, err.Error(), "c2VjcmV0", tt.name)
	}
}

func TestNewKeeperSecretsManagerClientFromEnv(t *testing.T) {
	cfg, _ := testKeeperConfig(t)
	raw := mustJSON(t, cfg)
	file := filepath.Join(t.TempDir(), "ksm-config.json")
	require.NoError(t, os.WriteFile(file, []byte(raw), 0o600))

	for _, tt := range []struct{ name, value, file, wantErr string }{
		{name: "value", value: raw},
		{name: "file", file: file},
		{name: "neither", wantErr: "set BRUIN_KEEPER_CONFIG or BRUIN_KEEPER_CONFIG_FILE"},
		{name: "both", value: raw, file: file, wantErr: "set only one of"},
		{name: "invalid", value: "{}", wantErr: "invalid Keeper configuration in BRUIN_KEEPER_CONFIG: 'clientId' is missing"},
		{name: "missing file", file: file + ".nope", wantErr: "failed to read BRUIN_KEEPER_CONFIG_FILE"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BRUIN_KEEPER_CONFIG", tt.value)
			t.Setenv("BRUIN_KEEPER_CONFIG_FILE", tt.file)

			client, err := NewKeeperSecretsManagerClientFromEnv(t.Context(), &mockLogger{})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, client)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, client)
		})
	}
}

// fakeKeeperServer answers get_secret the way Keeper does: the application key encrypts the folder
// key and directly shared records' keys, and the request's transmission key encrypts the response.
type fakeKeeperServer struct {
	t      *testing.T
	client *keeperSDKClient
	appKey []byte
	// answers are sent before the records, one per request.
	answers  []fakeKeeperAnswer
	requests []*http.Request
}

type fakeKeeperAnswer struct {
	status int
	body   string
}

func (s *fakeKeeperServer) encrypt(data, key []byte) []byte {
	encrypted, err := ksm.EncryptAesGcm(data, key)
	require.NoError(s.t, err)
	return encrypted
}

func (s *fakeKeeperServer) record(uid, title, note string, parentKey []byte) map[string]any {
	recordKey := bytes.Repeat([]byte{7}, 32)
	data := mustJSON(s.t, map[string]any{
		"title":  title,
		"type":   "encryptedNotes",
		"fields": []any{map[string]any{"type": "note", "value": []string{note}}, map[string]any{"type": "date", "value": []any{}}},
	})
	return map[string]any{
		"recordUid": uid,
		"recordKey": base64.StdEncoding.EncodeToString(s.encrypt(recordKey, parentKey)),
		"data":      base64.StdEncoding.EncodeToString(s.encrypt([]byte(data), recordKey)),
	}
}

func (s *fakeKeeperServer) RoundTrip(req *http.Request) (*http.Response, error) {
	s.requests = append(s.requests, req)
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	respond := func(status int, body []byte) *http.Response {
		return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: io.NopCloser(bytes.NewReader(body)), Request: req}
	}
	if len(s.answers) > 0 {
		answer := s.answers[0]
		s.answers = s.answers[1:]
		return respond(answer.status, []byte(answer.body)), nil
	}

	folderKey := bytes.Repeat([]byte{9}, 32)
	payload := mustJSON(s.t, map[string]any{
		"records": []any{s.record("direct", "direct-conn", testGenericSecretJSON, s.appKey)},
		"folders": []any{map[string]any{
			"folderUid": "folder",
			"folderKey": base64.StdEncoding.EncodeToString(s.encrypt(folderKey, s.appKey)),
			"records":   []any{s.record("in-folder", "folder-conn", testGenericSecretJSON, folderKey)},
		}},
	})

	return respond(http.StatusOK, s.encrypt([]byte(payload), s.client.sdkContext.TransmissionKey.Key)), nil
}

// newFakeKeeper returns a client that runs the real SDK, including its encryption, against a fake server.
func newFakeKeeper(t *testing.T, answers ...fakeKeeperAnswer) (*KeeperSecretsManagerClient, *fakeKeeperServer) {
	t.Helper()
	cfg, appKey := testKeeperConfig(t)
	server := &fakeKeeperServer{t: t, appKey: appKey, answers: answers}
	sdkClient, err := newKeeperSDKClient(cfg, server)
	require.NoError(t, err)
	server.client = sdkClient

	return newKeeperSecretsManagerClient(&mockLogger{}, sdkClient), server
}

func TestKeeperSDKClient_ReadsRecords(t *testing.T) {
	t.Parallel()
	c, server := newFakeKeeper(t)

	require.Equal(t, "somevalue", c.GetConnectionDetails("direct-conn").(*config.GenericConnection).Value)
	require.Equal(t, "somevalue", c.GetConnectionDetails("folder-conn").(*config.GenericConnection).Value)
	require.Len(t, server.requests, 1)
	require.Equal(t, "https://keepersecurity.eu/api/rest/sm/v1/get_secret", server.requests[0].URL.String())
	require.True(t, strings.HasPrefix(server.requests[0].Header.Get("Authorization"), "Signature "))
}

func TestKeeperSDKClient_FollowsServerKeyRotation(t *testing.T) {
	t.Parallel()
	c, server := newFakeKeeper(t, fakeKeeperAnswer{status: 401, body: `{"error": "key", "key_id": 12, "message": "invalid key id"}`})

	require.NotNil(t, c.GetConnection("direct-conn"))
	require.Len(t, server.requests, 2)
	require.Equal(t, "10", server.requests[0].Header.Get("Publickeyid"))
	require.Equal(t, "12", server.requests[1].Header.Get("Publickeyid"))
}

func TestKeeperSDKClient_AccessDenied(t *testing.T) {
	t.Parallel()
	c, _ := newFakeKeeper(t, fakeKeeperAnswer{status: 403, body: `{"error": "access_denied", "message": "Unable to validate application access"}`})

	_, err := c.ResolveConnection("direct-conn")
	var unavailable *config.SecretsBackendUnavailableError
	require.ErrorAs(t, err, &unavailable)
	require.ErrorContains(t, err, "access denied; check that the configuration's device still exists")
	require.ErrorContains(t, err, "Unable to validate application access")
}

func TestKeeperSDKClient_CancellationReachesRequests(t *testing.T) {
	t.Parallel()
	c, _ := newFakeKeeper(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.contextProvider = func() context.Context { return ctx }

	_, err := c.ResolveConnection("direct-conn")
	require.ErrorContains(t, err, context.Canceled.Error())
}

// The SDK logs to stdout by default, which would mix with command output such as `query -o json`.
func TestKeeperLogWriter(t *testing.T) {
	t.Parallel()
	log := &messageLogger{}
	n, err := keeperLogWriter{logger: log}.Write([]byte("ERROR:  something\n"))
	require.NoError(t, err)
	require.Equal(t, 18, n)
	require.Equal(t, []string{"Keeper Secrets Manager: ERROR:  something"}, log.debugs)
}
