package secrets

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/logger"
	ksm "github.com/keeper-security/secrets-manager-go/core"
	klog "github.com/keeper-security/secrets-manager-go/core/logger"
	"github.com/pkg/errors"
	"golang.org/x/sync/singleflight"
)

const (
	defaultKeeperRequestTimeout = 30 * time.Second
	keeperAppKeySize            = 32
	// keeperNoteFieldType is the "Secured Note" field of a Secure Note record.
	keeperNoteFieldType = "note"
)

// keeperRecord is the part of a Keeper record the backend uses.
type keeperRecord struct {
	uid   string
	title string
	note  string
}

// keeperRecordsClient reads every record shared with a Keeper application.
type keeperRecordsClient interface {
	ListRecords(ctx context.Context) ([]keeperRecord, error)
}

// keeperSDKClient implements keeperRecordsClient with the Keeper SDK. It isn't safe for concurrent use.
type keeperSDKClient struct {
	manager *ksm.SecretsManager
	// sdkContext is shared with manager by address. The SDK takes no context.Context and sets no
	// timeout, but it sends requests through the transport it finds here.
	sdkContext *ksm.Context
	transport  http.RoundTripper
}

// keeperContextTransport ties the SDK's requests to ctx.
type keeperContextTransport struct {
	ctx  context.Context //nolint:containedctx // lives for a single ListRecords call.
	base http.RoundTripper
}

func (t keeperContextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(req.WithContext(t.ctx))
}

func newKeeperSDKClient(cfg map[string]string, transport http.RoundTripper) (*keeperSDKClient, error) {
	c := &keeperSDKClient{transport: transport}
	c.manager = ksm.NewSecretsManager(&ksm.ClientOptions{Config: ksm.NewMemoryKeyValueStorage(cfg)}, &c.sdkContext)
	if c.manager == nil {
		return nil, errors.New("failed to create Keeper Secrets Manager client; run with --debug for the reason")
	}

	return c, nil
}

func (c *keeperSDKClient) ListRecords(ctx context.Context) ([]keeperRecord, error) {
	c.sdkContext = &ksm.Context{Transport: keeperContextTransport{ctx: ctx, base: c.transport}}
	sdkRecords, err := c.manager.GetSecrets(nil)
	if err != nil {
		return nil, err
	}

	records := make([]keeperRecord, 0, len(sdkRecords))
	for _, record := range sdkRecords {
		records = append(records, keeperRecord{
			uid:   record.Uid,
			title: record.Title(),
			note:  record.GetFieldValueByType(keeperNoteFieldType),
		})
	}

	return records, nil
}

// keeperLogWriter sends the SDK's log, which goes to stdout by default, to the debug log.
type keeperLogWriter struct{ logger logger.Logger }

func (w keeperLogWriter) Write(p []byte) (int, error) {
	w.logger.Debugf("Keeper Secrets Manager: %s", bytes.TrimSpace(p))
	return len(p), nil
}

// KeeperSecretsManagerClient manages secrets from Keeper Secrets Manager.
//
// Keeper encrypts record titles, so a record can't be requested by title. The client reads every
// record shared with the application once and looks connections up in that copy.
type KeeperSecretsManagerClient struct {
	*cachedSecretBackend

	client          keeperRecordsClient
	contextProvider func() context.Context

	recordsMu sync.RWMutex
	// records is nil until the first successful read.
	records        []keeperRecord
	recordsRequest singleflight.Group
}

// NewKeeperSecretsManagerClientFromEnv creates a new Keeper Secrets Manager client from the device
// configuration in BRUIN_KEEPER_CONFIG or in the file BRUIN_KEEPER_CONFIG_FILE points at.
func NewKeeperSecretsManagerClientFromEnv(ctx context.Context, logger logger.Logger) (*KeeperSecretsManagerClient, error) {
	cfg, err := keeperConfigFromEnv()
	if err != nil {
		return nil, err
	}

	klog.SetFlags(0)
	klog.SetOutput(keeperLogWriter{logger: logger})
	sdkClient, err := newKeeperSDKClient(cfg, http.DefaultTransport)
	if err != nil {
		return nil, err
	}

	client := newKeeperSecretsManagerClient(logger, sdkClient)
	client.contextProvider = func() context.Context { return ctx }

	return client, nil
}

func newKeeperSecretsManagerClient(logger logger.Logger, client keeperRecordsClient) *KeeperSecretsManagerClient {
	c := &KeeperSecretsManagerClient{client: client}
	c.cachedSecretBackend = newCachedSecretBackend(c, logger)

	return c
}

func keeperConfigFromEnv() (map[string]string, error) {
	value := os.Getenv("BRUIN_KEEPER_CONFIG")
	file := os.Getenv("BRUIN_KEEPER_CONFIG_FILE")

	switch {
	case value != "" && file != "":
		return nil, errors.New("set only one of BRUIN_KEEPER_CONFIG and BRUIN_KEEPER_CONFIG_FILE")
	case value != "":
		cfg, err := parseKeeperConfig(value)
		return cfg, errors.Wrap(err, "invalid Keeper configuration in BRUIN_KEEPER_CONFIG")
	case file != "":
		content, err := os.ReadFile(file) //nolint:gosec // G703: the operator chooses this path.
		if err != nil {
			return nil, errors.Wrap(err, "failed to read BRUIN_KEEPER_CONFIG_FILE")
		}
		cfg, err := parseKeeperConfig(string(content))
		return cfg, errors.Wrap(err, "invalid Keeper configuration in BRUIN_KEEPER_CONFIG_FILE")
	default:
		return nil, errors.New("set BRUIN_KEEPER_CONFIG or BRUIN_KEEPER_CONFIG_FILE to the configuration of a Keeper Secrets Manager device")
	}
}

// parseKeeperConfig reads a device configuration, either JSON or base64-encoded JSON. It checks the
// keys here because the SDK only logs a malformed one, together with its value. Errors never
// contain values.
func parseKeeperConfig(raw string) (map[string]string, error) {
	content := []byte(strings.TrimSpace(raw))
	if !bytes.HasPrefix(content, []byte("{")) {
		decoded, err := decodeKeeperBase64(string(content))
		if err != nil {
			return nil, errors.New("expected JSON or base64-encoded JSON; a one-time access token has to be exchanged for a configuration first, with `ksm init default <token>`")
		}
		content = decoded
	}

	var values map[string]any
	if err := json.Unmarshal(content, &values); err != nil {
		return nil, errors.New("expected JSON or base64-encoded JSON")
	}

	cfg := make(map[string]string, len(values))
	for key, value := range values {
		if s, ok := value.(string); ok && ksm.GetConfigKey(key) != "" {
			cfg[key] = strings.TrimSpace(s)
		}
	}

	if cfg[string(ksm.KEY_APP_KEY)] == "" && cfg[string(ksm.KEY_CLIENT_KEY)] != "" {
		return nil, errors.New("its one-time access token hasn't been used yet; create a ready-to-use configuration with `ksm init default <token>`")
	}
	for _, key := range []ksm.ConfigKey{ksm.KEY_CLIENT_ID, ksm.KEY_PRIVATE_KEY, ksm.KEY_APP_KEY} {
		value := cfg[string(key)]
		if value == "" {
			return nil, errors.Errorf("'%s' is missing", key)
		}
		decoded, err := decodeKeeperBase64(value)
		if err != nil {
			return nil, errors.Errorf("'%s' is not valid base64", key)
		}
		if key == ksm.KEY_APP_KEY && len(decoded) != keeperAppKeySize {
			return nil, errors.Errorf("'%s' must be %d bytes long, got %d", key, keeperAppKeySize, len(decoded))
		}
	}
	if _, err := ksm.DerBase64PrivateKeyToPrivateKey(cfg[string(ksm.KEY_PRIVATE_KEY)]); err != nil {
		return nil, errors.Wrapf(err, "'%s' is not a valid private key", ksm.KEY_PRIVATE_KEY)
	}

	return cfg, nil
}

// decodeKeeperBase64 decodes standard and URL-safe base64, padded or not, as the SDK does.
func decodeKeeperBase64(text string) ([]byte, error) {
	text = strings.NewReplacer("-", "+", "_", "/").Replace(text)
	return base64.RawStdEncoding.DecodeString(strings.TrimRight(text, "="))
}

// baseContext is the context requests derive from, so cancelling the command cancels in-flight reads.
func (c *KeeperSecretsManagerClient) baseContext() context.Context {
	if c.contextProvider != nil {
		if ctx := c.contextProvider(); ctx != nil {
			return ctx
		}
	}

	return context.Background()
}

// loadRecords returns the records shared with the application, reading them from Keeper on first
// use. Concurrent callers share one read, and a failed read is tried again by the next caller.
func (c *KeeperSecretsManagerClient) loadRecords() ([]keeperRecord, error) {
	result, err, _ := c.recordsRequest.Do("records", func() (any, error) {
		c.recordsMu.RLock()
		cached := c.records
		c.recordsMu.RUnlock()
		if cached != nil {
			return cached, nil
		}

		ctx, cancel := context.WithTimeout(c.baseContext(), defaultKeeperRequestTimeout)
		defer cancel()

		all, err := c.client.ListRecords(ctx)
		if err != nil {
			return nil, &config.SecretsBackendUnavailableError{Err: keeperReadError(err)}
		}

		// A record shared both directly and through a folder is returned twice.
		records := make([]keeperRecord, 0, len(all))
		seen := make(map[string]struct{}, len(all))
		for _, record := range all {
			if _, ok := seen[record.uid]; ok {
				continue
			}
			seen[record.uid] = struct{}{}
			records = append(records, record)
		}

		c.recordsMu.Lock()
		c.records = records
		c.recordsMu.Unlock()

		return records, nil
	})
	if err != nil {
		return nil, err
	}

	records, ok := result.([]keeperRecord)
	if !ok {
		return nil, errors.New("failed to process records from Keeper Secrets Manager")
	}

	return records, nil
}

func keeperReadError(err error) error {
	const failed = "failed to read records from Keeper Secrets Manager"

	var httpErr *ksm.KeeperHTTPError
	if !errors.As(err, &httpErr) {
		return errors.Wrap(err, failed)
	}
	if httpErr.ResultCode == "" {
		// Not an answer from Keeper itself, usually an HTML page from a proxy.
		return errors.Errorf("%s: HTTP status %d", failed, httpErr.StatusCode)
	}

	denied := httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden
	if denied && httpErr.ResultCode != "throttled" {
		return errors.Wrap(httpErr, failed+": access denied; check that the configuration's device still exists in the Keeper application "+
			"and isn't locked to another IP address")
	}

	return errors.Wrap(httpErr, failed)
}

func (c *KeeperSecretsManagerClient) readConnections(name string) (*config.Connections, error) {
	records, err := c.loadRecords()
	if err != nil {
		return nil, err
	}

	var titled int
	var notes []string
	for _, record := range records {
		if record.title != name {
			continue
		}
		titled++
		if strings.TrimSpace(record.note) != "" {
			notes = append(notes, record.note)
		}
	}

	switch {
	case titled == 0:
		return nil, newSecretNotFoundError("record '%s' not found in Keeper Secrets Manager: none of the %d records shared with the application has this title", name, len(records))
	case len(notes) == 0:
		return nil, &invalidConnectionSecretError{errors.Errorf("record '%s' in Keeper Secrets Manager has no secured note; store the connection in a Secure Note record", name)}
	case len(notes) > 1:
		// Titles aren't unique in Keeper, and picking one could connect to the wrong database.
		return nil, &invalidConnectionSecretError{errors.Errorf("%d Secure Note records shared with the Keeper application are titled '%s'; rename or unshare all but one", len(notes), name)}
	}

	return readConnectionSecret(name, &notes[0])
}

// listConnectionNames returns the title of every record with a secured note.
func (c *KeeperSecretsManagerClient) listConnectionNames() ([]string, error) {
	records, err := c.loadRecords()
	if err != nil {
		return nil, err
	}

	var names []string
	seen := make(map[string]struct{}, len(records))
	for _, record := range records {
		if record.title == "" || strings.TrimSpace(record.note) == "" {
			continue
		}
		if _, ok := seen[record.title]; ok {
			continue
		}
		seen[record.title] = struct{}{}
		names = append(names, record.title)
	}

	return names, nil
}
