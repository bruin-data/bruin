package mask

import (
	"bytes"
	cryptorand "crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// sv collects sensitive values, ignoring the unreadable-paths return.
func sv(conn any) []string {
	v, _ := SensitiveValues(conn)
	return v
}

func TestSensitiveValues(t *testing.T) {
	t.Parallel()
	type conn struct {
		Name     string `mapstructure:"name"`
		Password string `mapstructure:"password" sensitive:"true"`
		Host     string `mapstructure:"host"`
		APIKey   string `mapstructure:"api_key" sensitive:"true"`
		Empty    string `mapstructure:"empty" sensitive:"true"`
		unexp    string //nolint:unused
	}
	got := sv(&conn{Name: "c", Password: "p@ss", Host: "h", APIKey: "abc", Empty: "", unexp: "x"})
	want := map[string]bool{"p@ss": true, "abc": true}
	if len(got) != len(want) {
		t.Fatalf("got %v, want keys %v", got, want)
	}
	for _, g := range got {
		if !want[g] {
			t.Errorf("unexpected sensitive value %q", g)
		}
	}
}

func TestMask(t *testing.T) {
	t.Parallel()
	pw := "p@ss/w0rd:x"
	apiKey := "sk_live_ABC123"
	saJSON := `{"type":"service_account","private_key":"-----BEGIN-----"}`
	r := New([]string{pw, apiKey, saJSON})

	tests := []struct {
		name string
		in   string
		want string // substring that must be present
		gone string // substring that must NOT be present
	}{
		{
			name: "authority shape, percent-encoded password",
			in:   "Running: uv ... --source-uri postgres://user:" + url.QueryEscape(pw) + "@host:5432/db",
			want: "postgres://user:" + Mask + "@host",
			gone: url.QueryEscape(pw),
		},
		{
			name: "query-param shape api_key",
			in:   "adjust://?api_key=" + apiKey + "&league=39",
			want: "api_key=" + Mask + "&league=39",
			gone: apiKey,
		},
		{
			name: "base64 credentials param",
			in:   "googleads://?credentials_base64=" + base64.StdEncoding.EncodeToString([]byte(saJSON)) + "&dev_token=x",
			want: "credentials_base64=" + Mask,
			gone: base64.StdEncoding.EncodeToString([]byte(saJSON)),
		},
		{
			name: "base64 secret in a path segment",
			in:   "scheme://host/" + url.PathEscape(base64.StdEncoding.EncodeToString([]byte(saJSON))) + "/x",
			want: "host/" + Mask + "/x",
			gone: url.PathEscape(base64.StdEncoding.EncodeToString([]byte(saJSON))),
		},
		{
			name: "base64 secret in userinfo",
			in:   "scheme://" + strings.TrimPrefix(url.UserPassword("", base64.StdEncoding.EncodeToString([]byte(saJSON))).String(), ":") + "@host",
			want: Mask + "@host",
			gone: strings.TrimPrefix(url.UserPassword("", base64.StdEncoding.EncodeToString([]byte(saJSON))).String(), ":"),
		},
		{
			name: "loose text verbatim secret",
			in:   "authenticating with token " + apiKey + " now",
			want: "token " + Mask + " now",
			gone: apiKey,
		},
		{
			name: "non-secret query value untouched",
			in:   "kinesis://?region_name=us-east-1",
			want: "region_name=us-east-1",
			gone: "\x00never",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			out := r.Mask(tt.in)
			if !strings.Contains(out, tt.want) {
				t.Errorf("want %q in output\n got: %s", tt.want, out)
			}
			if tt.gone != "" && strings.Contains(out, tt.gone) {
				t.Errorf("secret %q leaked\n got: %s", tt.gone, out)
			}
		})
	}
}

// URI builders TrimSpace secrets, so a whitespace-padded secret reaches logs
// only in its trimmed form, raw or URL-encoded.
func TestMaskWhitespacePaddedSecret(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		secret string
		in     func(trimmed string) string
	}{
		{
			name:   "trailing newline, raw",
			secret: "tok/en+1\n",
			in:     func(v string) string { return "authenticating with " + v + " now" },
		},
		{
			name:   "trailing newline, query-escaped in a URI",
			secret: "tok/en+1\n",
			in:     func(v string) string { return "gong://?access_token=" + url.QueryEscape(v) + "&base_url=x" },
		},
		{
			name:   "surrounding spaces, raw",
			secret: "  p@ss w0rd  ",
			in:     func(v string) string { return "password " + v + " end" },
		},
		{
			name:   "surrounding spaces, query-escaped in a URI",
			secret: "  p@ss w0rd  ",
			in:     func(v string) string { return "vitally://?api_key=" + url.QueryEscape(v) + "&region=eu" },
		},
		{
			name:   "surrounding spaces, userinfo in a URI",
			secret: "  p@ss w0rd  ",
			in: func(v string) string {
				return "postgres://user:" + strings.TrimPrefix(url.UserPassword("", v).String(), ":") + "@host/db"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			trimmed := strings.TrimSpace(tt.secret)
			in := tt.in(trimmed)
			out := New([]string{tt.secret}).Mask(in)
			if !strings.Contains(out, Mask) {
				t.Fatalf("trimmed secret not masked\n in: %s\nout: %s", in, out)
			}
			for _, leaked := range []string{trimmed, url.QueryEscape(trimmed)} {
				if strings.Contains(out, leaked) {
					t.Errorf("trimmed secret leaked as %q\nout: %s", leaked, out)
				}
			}
		})
	}
}

func TestMaskEmptyMasker(t *testing.T) {
	t.Parallel()
	r := New(nil)
	in := "postgres://user:pass@host"
	if got := r.Mask(in); got != in {
		t.Errorf("empty masker changed output: %q", got)
	}
}

func TestWriter(t *testing.T) {
	t.Parallel()
	r := New([]string{"topsecret"})
	var buf bytes.Buffer
	w := r.Writer(&buf)
	n, err := w.Write([]byte("connecting with topsecret done\n"))
	if err != nil {
		t.Fatal(err)
	}
	if n != len("connecting with topsecret done\n") {
		t.Errorf("Write returned %d, want original length", n)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "topsecret") {
		t.Errorf("secret leaked through writer: %s", buf.String())
	}
	if !strings.Contains(buf.String(), Mask) {
		t.Errorf("mask not present: %s", buf.String())
	}
}

func TestWriterMultiLineSecret(t *testing.T) {
	t.Parallel()
	secret := "-----BEGIN PRIVATE KEY-----\nLINE1abc\nLINE2def\n-----END PRIVATE KEY-----"
	r := New([]string{secret})
	var buf bytes.Buffer
	w := r.Writer(&buf)
	// The whole multi-line secret arrives in one write, terminated by a newline.
	if _, err := w.Write([]byte("key=" + secret + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, frag := range []string{"LINE1abc", "LINE2def"} {
		if strings.Contains(buf.String(), frag) {
			t.Errorf("multi-line secret leaked fragment %q: %s", frag, buf.String())
		}
	}
	if !strings.Contains(buf.String(), Mask) {
		t.Errorf("mask not present: %s", buf.String())
	}
}

func TestWriterMultiLineSecretSplitAcrossWrites(t *testing.T) {
	t.Parallel()
	secret := "-----BEGIN PRIVATE KEY-----\nLINE1abc\nLINE2def\n-----END PRIVATE KEY-----"
	r := New([]string{secret})
	var buf bytes.Buffer
	w := r.Writer(&buf)
	// Split the secret in the middle, across two writes, as a pipe read would.
	full := "key=" + secret + "\n"
	mid := len("key=" + "-----BEGIN PRIVATE KEY-----\nLINE1abc")
	for _, chunk := range []string{full[:mid], full[mid:]} {
		if _, err := w.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, frag := range []string{"LINE1abc", "LINE2def", "BEGIN PRIVATE KEY"} {
		if strings.Contains(buf.String(), frag) {
			t.Errorf("split multi-line secret leaked %q: %s", frag, buf.String())
		}
	}
	if !strings.Contains(buf.String(), Mask) {
		t.Errorf("mask not present: %s", buf.String())
	}
}

func TestWriterLongSecretSplitAcrossWrites(t *testing.T) {
	t.Parallel()
	// A long single-line secret (e.g. a base64 token) split into many small
	// chunks, as io.Copy from the pipe would deliver it.
	secret := "sk_live_" + strings.Repeat("aB3xZ9qP", 40) // ~328 bytes, no newlines
	r := New([]string{secret})
	var buf bytes.Buffer
	w := r.Writer(&buf)
	line := "Authorization: Bearer " + secret + "\n"
	for i := 0; i < len(line); i += 7 { // 7-byte chunks straddle the secret repeatedly
		end := i + 7
		if end > len(line) {
			end = len(line)
		}
		if _, err := w.Write([]byte(line[i:end])); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), secret) || strings.Contains(buf.String(), secret[:40]) {
		t.Errorf("long secret leaked across chunked writes: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "Bearer "+Mask) {
		t.Errorf("mask not present: %s", buf.String())
	}
}

// A write holding only the start of a secret must emit nothing until the rest
// arrives: the whole buffer is a form prefix, so it is held back.
func TestWriterSecretStartOnlyNotEmitted(t *testing.T) {
	t.Parallel()
	secret := "abcdefghijklmnopqrstuvwxyz0123456789ABCD" // 40 bytes
	r := New([]string{secret})
	var buf bytes.Buffer
	w := r.Writer(&buf)

	// First write: only the first 10 bytes of the secret.
	if _, err := w.Write([]byte(secret[:10])); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("start of secret emitted before completion: %q", buf.String())
	}
	// The rest arrives in a later write.
	if _, err := w.Write([]byte(secret[10:])); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), secret[:10]) {
		t.Fatalf("secret bytes leaked: %q", buf.String())
	}
	if !strings.Contains(buf.String(), Mask) {
		t.Fatalf("mask not applied: %q", buf.String())
	}
}

func TestSensitiveValues_File(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fpath := dir + "/sa.json"
	if err := os.WriteFile(fpath, []byte("FILE_CONTENTS_SECRET_ABC"), 0o600); err != nil {
		t.Fatal(err)
	}
	type conn struct {
		Name   string `mapstructure:"name"`
		SAFile string `mapstructure:"service_account_file" sensitive_file:"true"`
	}
	c := &conn{Name: "c", SAFile: fpath}
	got := map[string]bool{}
	for _, v := range sv(c) {
		got[v] = true
	}
	if !got["FILE_CONTENTS_SECRET_ABC"] {
		t.Errorf("sensitive_file: file contents not collected; got %v", got)
	}
}

// TestInlineSensitiveValues collects inline secrets but must NOT read files, so
// unused connections' credential files are never loaded.
func TestInlineSensitiveValues(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fpath := dir + "/sa.json"
	if err := os.WriteFile(fpath, []byte("FILE_SHOULD_NOT_BE_READ"), 0o600); err != nil {
		t.Fatal(err)
	}
	type conn struct {
		Password string `mapstructure:"password" sensitive:"true"`
		SAFile   string `mapstructure:"service_account_file" sensitive_file:"true"`
	}
	got := map[string]bool{}
	for _, v := range InlineSensitiveValues(&conn{Password: "INLINE_SECRET", SAFile: fpath}) {
		got[v] = true
	}
	if !got["INLINE_SECRET"] {
		t.Errorf("inline secret not collected; got %v", got)
	}
	if got["FILE_SHOULD_NOT_BE_READ"] {
		t.Errorf("InlineSensitiveValues must not read files; got %v", got)
	}
}

// TestSensitiveValues_ReadsFileAsStored proves the path is read exactly as
// stored on the connection (matching the code that embeds it), not rewritten.
func TestSensitiveValues_ReadsFileAsStored(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fpath := dir + "/creds.json" // absolute
	if err := os.WriteFile(fpath, []byte("AS_STORED_FILE_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	type conn struct {
		SAFile string `mapstructure:"service_account_file" sensitive_file:"true"`
	}
	values, unreadable := SensitiveValues(&conn{SAFile: fpath})
	found := false
	for _, v := range values {
		if v == "AS_STORED_FILE_SECRET" {
			found = true
		}
	}
	if !found {
		t.Errorf("file contents not collected; values=%v unreadable=%v", values, unreadable)
	}
	if len(unreadable) != 0 {
		t.Errorf("expected no unreadable paths, got %v", unreadable)
	}
}

// TestSensitiveValues_UnreadableReported: a set-but-unreadable sensitive_file path
// is reported (not silently dropped) so the caller can warn.
func TestSensitiveValues_UnreadableReported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.json") // absolute, does not exist
	type conn struct {
		SAFile string `mapstructure:"service_account_file" sensitive_file:"true"`
	}
	values, unreadable := SensitiveValues(&conn{SAFile: missing})
	if len(values) != 0 {
		t.Errorf("expected no values for missing file, got %v", values)
	}
	if len(unreadable) != 1 || unreadable[0] != missing {
		t.Errorf("expected unreadable [%s], got %v", missing, unreadable)
	}
}

// userinfoForm renders a secret the way it appears in a user:pass@host authority.
func userinfoForm(secret string) string {
	return strings.TrimPrefix(url.UserPassword("", secret).String(), ":")
}

// TestMaskEachFormType documents and verifies every shape a secret can take in
// output: the {raw, base64} x {plain, query-, path-, userinfo-escaped} matrix.
func TestMaskEachFormType(t *testing.T) {
	t.Parallel()
	// Characters that encode differently in each position (space, @, /, +, =).
	secret := "p@ss w/rd+x=y"
	b64 := base64.StdEncoding.EncodeToString([]byte(secret))
	r := New([]string{secret})

	cases := []struct {
		name  string
		shape string // secret rendered in this form, embedded in a URI-ish string
	}{
		{"raw verbatim", "token=" + secret},
		{"query-escaped", "conn://?password=" + url.QueryEscape(secret) + "&x=1"},
		{"path-escaped", "conn://host/" + url.PathEscape(secret) + "/tail"},
		{"userinfo user:pass@", "conn://user:" + userinfoForm(secret) + "@host"},
		{"base64", "conn://?credentials_base64=" + b64},
		{"base64 query-escaped", "conn://?credentials_base64=" + url.QueryEscape(b64) + "&x=1"},
		{"base64 path-escaped", "conn://host/" + url.PathEscape(b64) + "/tail"},
		{"base64 userinfo", "conn://user:" + userinfoForm(b64) + "@host"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out := r.Mask(tc.shape)
			if !strings.Contains(out, Mask) {
				t.Errorf("%s: no mask in %q", tc.name, out)
			}
			if strings.Contains(out, secret) {
				t.Errorf("%s: raw secret leaked in %q", tc.name, out)
			}
			if strings.Contains(out, b64) {
				t.Errorf("%s: base64 secret leaked in %q", tc.name, out)
			}
		})
	}
}

// TestMaskCoversEveryGeneratedForm: every form forms() emits must be redacted by
// Mask, across several secret kinds. Fails if forms() emits a shape Mask can't match.
func TestMaskCoversEveryGeneratedForm(t *testing.T) {
	t.Parallel()
	secrets := []string{
		"p@ss w/rd+x=y",  // special characters
		"sk_live_ABC123", // plain token
		`{"type":"service_account","private_key":"KEYMATERIAL"}`,                // inline json
		"-----BEGIN PRIVATE KEY-----\nMIIabc\ndef==\n-----END PRIVATE KEY-----", // multiline pem
	}
	for _, secret := range secrets {
		r := New([]string{secret})
		for i, f := range forms(secret) {
			in := "left|" + f + "|right"
			out := r.Mask(in)
			if strings.Contains(out, f) {
				t.Errorf("form %d %q not masked (secret %q) -> %q", i, f, secret, out)
			}
			if !strings.Contains(out, Mask) {
				t.Errorf("form %d of secret %q produced no mask -> %q", i, secret, out)
			}
		}
	}
}

// TestSensitiveValuesInputMethods covers every input method: raw/base64/JSON inline,
// a sensitive_file path, and a pass-through path that must NOT be collected.
func TestSensitiveValuesInputMethods(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	saFile := dir + "/sa.json"
	saFileContents := `{"type":"service_account","private_key":"FILE_KEY_MATERIAL"}`
	if err := os.WriteFile(saFile, []byte(saFileContents), 0o600); err != nil {
		t.Fatal(err)
	}

	type nested struct {
		Password string `mapstructure:"password" sensitive:"true"`
	}
	type conn struct {
		Name      string  `mapstructure:"name"`                                       // non-secret
		Host      string  `mapstructure:"host"`                                       // non-secret
		Password  string  `mapstructure:"password" sensitive:"true"`                  // raw inline
		KeyBase64 string  `mapstructure:"key_base64" sensitive:"true"`                // base64 inline
		SAJSON    string  `mapstructure:"service_account_json" sensitive:"true"`      // inline json
		SAFile    string  `mapstructure:"service_account_file" sensitive_file:"true"` // path -> contents
		KeyPath   string  `mapstructure:"key_path"`                                   // pass-through path
		Token     string  `mapstructure:"token" sensitive:"true"`                     // empty -> skipped
		Nested    nested  `mapstructure:"nested"`                                     // nested struct
		Ptr       *nested `mapstructure:"ptr"`                                        // pointer to struct
	}
	base64Val := base64.StdEncoding.EncodeToString([]byte("DECODED_KEY"))
	c := &conn{
		Name: "prod", Host: "db.example.com",
		Password:  "RAW_PASSWORD",
		KeyBase64: base64Val,
		SAJSON:    `{"type":"service_account","private_key":"INLINE_KEY_MATERIAL"}`,
		SAFile:    saFile,
		KeyPath:   "/etc/keys/app.p8",
		Token:     "",
		Nested:    nested{Password: "NESTED_PASSWORD"},
		Ptr:       &nested{Password: "PTR_PASSWORD"},
	}
	got := map[string]bool{}
	for _, v := range sv(c) {
		got[v] = true
	}

	for _, want := range []string{
		"RAW_PASSWORD", // raw inline
		base64Val,      // base64 inline (stored value)
		`{"type":"service_account","private_key":"INLINE_KEY_MATERIAL"}`, // inline json
		saFileContents,    // file contents
		"NESTED_PASSWORD", // nested struct
		"PTR_PASSWORD",    // pointer
	} {
		if !got[want] {
			t.Errorf("expected sensitive value not collected: %q; got %v", want, got)
		}
	}
	for _, notWant := range []string{
		"prod",             // name
		"db.example.com",   // host
		"/etc/keys/app.p8", // pass-through key_path (bruin never reads it)
		"",                 // empty
	} {
		if got[notWant] {
			t.Errorf("non-secret value wrongly collected: %q", notWant)
		}
	}
}

// TestSensitiveValuesContainers verifies collection recurses through the
// slice/map/pointer shapes that the real config uses.
func TestSensitiveValuesContainers(t *testing.T) {
	t.Parallel()
	type conn struct {
		Password string `mapstructure:"password" sensitive:"true"`
	}
	got := map[string]bool{}
	for _, v := range sv([]*conn{{Password: "S1"}, {Password: "S2"}, nil}) {
		got[v] = true
	}
	for _, v := range sv(map[string]conn{"a": {Password: "S3"}}) {
		got[v] = true
	}
	for _, want := range []string{"S1", "S2", "S3"} {
		if !got[want] {
			t.Errorf("value %q not collected from container; got %v", want, got)
		}
	}
}

func TestSensitiveValuesSensitiveMap(t *testing.T) {
	t.Parallel()
	type conn struct {
		Options map[string]string `mapstructure:"options" sensitive:"true"`
		Plain   map[string]string `mapstructure:"plain"`
	}
	got := map[string]bool{}
	for _, v := range sv(conn{
		Options: map[string]string{
			"spark.auth.oauth_token":                 "SECRET-TOKEN-1",
			"fs.azure.account.key.acme.dfs.core.net": "SECRET-ACCOUNT-KEY",
			"spark.ingest.s3.secret-access-key":      "SECRET-ACCESS-KEY",
			"spark.ingest.s3.use_path_style":         "true",
			"spark.livy.session_kind":                "sql",
			"spark.opt.emr-serverless.token_enabled": "true",
			"empty_token":                            "",
		},
		Plain: map[string]string{"region": "eu-west-1"},
	}) {
		got[v] = true
	}
	for _, want := range []string{"SECRET-TOKEN-1", "SECRET-ACCOUNT-KEY", "SECRET-ACCESS-KEY"} {
		if !got[want] {
			t.Errorf("credential %q from a sensitive map was not collected; got %v", want, got)
		}
	}
	// A non-credential option, or a short value under a credential-shaped key,
	// must not become a global find-and-replace pattern.
	if got["true"] || got["sql"] {
		t.Errorf("non-credential map value must not be collected; got %v", got)
	}
	if got["eu-west-1"] {
		t.Errorf("value from an untagged map must not be collected; got %v", got)
	}
	if got[""] {
		t.Errorf("empty map value must not be collected; got %v", got)
	}
}

// TestMaskConnectionEndToEnd builds a masker from a connection mixing every input
// method and masks a simulated ingestr command + error lines: secrets gone, structure kept.
func TestMaskConnectionEndToEnd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyFile := dir + "/key.pem"
	pemContents := "-----BEGIN PRIVATE KEY-----\nFILE_KEY_MATERIAL\n-----END PRIVATE KEY-----"
	if err := os.WriteFile(keyFile, []byte(pemContents), 0o600); err != nil {
		t.Fatal(err)
	}
	saJSON := "{\n  \"type\": \"service_account\",\n  \"private_key\": \"INLINE_KEY_MATERIAL\"\n}"

	type conn struct {
		Host       string `mapstructure:"host"`
		Password   string `mapstructure:"password" sensitive:"true"`              // raw
		APIKey     string `mapstructure:"api_key" sensitive:"true"`               // raw
		SAJSON     string `mapstructure:"service_account_json" sensitive:"true"`  // inline json
		PrivKeyPth string `mapstructure:"private_key_path" sensitive_file:"true"` // path -> contents
	}
	c := &conn{
		Host:       "db.example.com",
		Password:   "p@ss w/rd",
		APIKey:     "sk_live_XYZ",
		SAJSON:     saJSON,
		PrivKeyPth: keyFile,
	}
	r := New(sv(c))

	log := "uv tool run ingestr ingest" +
		" --source-uri postgres://user:" + userinfoForm(c.Password) + "@db.example.com:5432/app" +
		" --dest-uri bigquery://proj?credentials_base64=" + base64.StdEncoding.EncodeToString([]byte(saJSON)) +
		" --api-key " + c.APIKey +
		" --key-b64 " + base64.StdEncoding.EncodeToString([]byte(pemContents)) +
		"\nERROR: failed to parse service account " + saJSON +
		"\nERROR: bad key " + pemContents
	out := r.Mask(log)

	for name, leak := range map[string]string{
		"raw password":         c.Password,
		"userinfo password":    userinfoForm(c.Password),
		"api key":              c.APIKey,
		"inline json":          saJSON,
		"inline key material":  "INLINE_KEY_MATERIAL",
		"base64 json":          base64.StdEncoding.EncodeToString([]byte(saJSON)),
		"raw file contents":    pemContents,
		"file key material":    "FILE_KEY_MATERIAL",
		"base64 file contents": base64.StdEncoding.EncodeToString([]byte(pemContents)),
	} {
		if strings.Contains(out, leak) {
			t.Errorf("%s leaked:\n%s", name, out)
		}
	}
	for _, visible := range []string{
		"ingestr ingest",
		"postgres://user:" + Mask + "@db.example.com:5432/app",
		"bigquery://proj?credentials_base64=" + Mask,
		"--api-key " + Mask,
	} {
		if !strings.Contains(out, visible) {
			t.Errorf("expected %q visible in:\n%s", visible, out)
		}
	}
}

// saJSON stands in for a service-account file, which SensitiveValues reads
// whole: a multi-kilobyte secret whose base64 form is larger still.
const saJSON = `{"type":"service_account","project_id":"analytics-12345",` +
	`"private_key":"-----BEGIN PRIVATE KEY-----\n` +
	"MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj" +
	"MzEfYyjiWA4R4M2bS1GB4t7NXp98C3SC6dVMvDuictGeurT8jNbvJZHtCSuYEvu" +
	"NMoSfm76oqFvAp8Gy0iz5sxjZmSnXyCdPEovGhLa0VzMaQ8sCLOyS56YyCFGeJZ" +
	"qgtzJ6GR3eqoYSW9b9UMvkBpZODSctWSNGj3P7jRFDO5VoTwCQAWbFnOjDfH5Ul" +
	"gp2PKSQnSJP3AJLQNFNe7br1XbrhVeOt51mIpGSDCUv3E0DDFcWDTH9cXDTTlRZ" +
	"VEiR2BwpZOOkEZ0BVnhZYL71oZV34bKfWjQIt6VisSMahdsAASACp4ZTGtwiVuN" +
	`\n-----END PRIVATE KEY-----\n","client_email":"runner@analytics-12345.iam.gserviceaccount.com"}`

// Output that cannot start a secret must reach the sink on the write that
// produced it, however large the secrets are.
func TestWriterEmitsOrdinaryOutputImmediately(t *testing.T) {
	t.Parallel()
	r := New([]string{saJSON})
	var buf bytes.Buffer
	w := r.Writer(&buf)

	const line = "Info: Sensor didn't return the expected result, waiting for 30 seconds\n"
	if _, err := w.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}
	if buf.String() != line {
		t.Fatalf("line withheld or altered: emitted %d of %d bytes: %q",
			buf.Len(), len(line), buf.String())
	}
}

// Wherever the write boundaries fall, no secret survives and the surrounding
// text stays intact.
func TestWriterNoLeakUnderArbitraryChunking(t *testing.T) {
	t.Parallel()
	secrets := []string{saJSON, "hunter2password", "sk-abc123XYZdef456"}
	r := New(secrets)
	rng := rand.New(rand.NewSource(7)) //nolint:gosec // G404: deterministic chunking for the test, not cryptographic.

	for iter := range 200 {
		full := "start " + secrets[iter%len(secrets)] + " middle " +
			secrets[(iter+1)%len(secrets)] + " end\n"
		var buf bytes.Buffer
		w := r.Writer(&buf)
		for i := 0; i < len(full); {
			n := 1 + rng.Intn(64)
			if i+n > len(full) {
				n = len(full) - i
			}
			if _, err := w.Write([]byte(full[i : i+n])); err != nil {
				t.Fatal(err)
			}
			i += n
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		got := buf.String()
		for _, secret := range secrets {
			if strings.Contains(got, secret) {
				t.Fatalf("iter %d: secret leaked: %q", iter, got)
			}
		}
		if !strings.HasPrefix(got, "start ") || !strings.HasSuffix(got, " end\n") {
			t.Fatalf("iter %d: surrounding text mangled: %q", iter, got)
		}
	}
}

// TestPendingPrefix checks the retained length directly.
func TestPendingPrefix(t *testing.T) {
	t.Parallel()
	r := New([]string{"abcdefghij"})
	tests := []struct {
		name string
		in   string
		want int
	}{
		{"no overlap", "ordinary log line\n", 0},
		{"whole buffer is a prefix", "abcde", 5},
		{"prefix at the tail", "log line abc", 3},
		{"single leading byte", "log line a", 1},
		{"complete secret is masked, not retained", "log " + Mask, 0},
		{"prefix-looking bytes in the middle only", "abc middle\n", 0},
		{"empty", "", 0},
	}
	for _, tt := range tests {
		if got := r.forms.pendingPrefix([]byte(tt.in)); got != tt.want {
			t.Errorf("%s: pendingPrefix(%q) = %d, want %d", tt.name, tt.in, got, tt.want)
		}
	}
}

// No complete secret may appear in the output, for any secrets, surrounding
// text, or write boundaries.
func TestNoSecretSurvivesAnyChunking(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(1))
	alphabet := "ab{%\n\x00\xff Xz="
	randStr := func(n int) string {
		var b strings.Builder
		for range n {
			b.WriteByte(alphabet[rng.Intn(len(alphabet))])
		}
		return b.String()
	}

	for iter := range 4000 {
		nSecrets := 1 + rng.Intn(3)
		secrets := make([]string, 0, nSecrets)
		for range nSecrets {
			secrets = append(secrets, randStr(1+rng.Intn(12)))
		}
		r := New(secrets)

		var full strings.Builder
		for range 1 + rng.Intn(6) {
			full.WriteString(randStr(rng.Intn(20)))
			full.WriteString(secrets[rng.Intn(len(secrets))])
		}
		full.WriteString(randStr(rng.Intn(20)))
		text := full.String()

		var out bytes.Buffer
		w := r.Writer(&out)
		for i := 0; i < len(text); {
			n := 1 + rng.Intn(7)
			if i+n > len(text) {
				n = len(text) - i
			}
			if _, err := w.Write([]byte(text[i : i+n])); err != nil {
				t.Fatal(err)
			}
			i += n
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		for _, secret := range secrets {
			if strings.Contains(out.String(), secret) {
				t.Fatalf("iter %d: secret %q survived\ninput    %q\nstreamed %q",
					iter, secret, text, out.String())
			}
		}
	}
}

// The retained buffer must stay bounded however much passes through.
func TestBufferStaysBounded(t *testing.T) {
	t.Parallel()
	r := New([]string{strings.Repeat("S", 500)})
	w := r.Writer(&bytes.Buffer{})
	for range 2000 {
		if _, err := w.Write([]byte("SSSSSSSSSS ordinary log line SSSS\n")); err != nil {
			t.Fatal(err)
		}
		if len(w.buf) > r.forms.maxLen {
			t.Fatalf("buffer grew to %d, above maxLen %d", len(w.buf), r.forms.maxLen)
		}
	}
}

// An empty masker must not panic through the writer path.
func TestEmptyMaskerWriter(t *testing.T) {
	t.Parallel()
	r := New(nil)
	var out bytes.Buffer
	w := r.Writer(&out)
	if _, err := w.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if out.String() != "hello\n" {
		t.Fatalf("got %q", out.String())
	}
}

// TestMaskConvertedPKCS8Key covers Snowflake: a PKCS#1 key is converted to
// PKCS#8 before it goes into the ingestr URI that --debug prints.
func TestMaskConvertedPKCS8Key(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(cryptorand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs1 := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8 := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))

	got := New([]string{pkcs1}).Mask("--source-uri snowflake://u@acct/db?private_key=" + url.QueryEscape(pkcs8) + "&warehouse=WH")
	want := "--source-uri snowflake://u@acct/db?private_key=" + Mask + "&warehouse=WH"
	if got != want {
		t.Errorf("converted PKCS#8 key not masked:\n got: %s\nwant: %s", got, want)
	}
}

func TestMaskQuotedForms(t *testing.T) {
	t.Parallel()
	const pw = `Pa&ss\w0rd"x<y>Z`
	const nonASCII = `pä\ss-wörd`
	const emoji = "password😀"
	const sqlQuoted = "to'ken"
	r := New([]string{pw, nonASCII, emoji, sqlQuoted})

	tests := []struct{ name, in, want string }{
		{"Go json.Marshal", `"password":"Pa\u0026ss\\w0rd\"x\u003cy\u003eZ"`, `"password":"****"`},
		{"Python json.dumps", `{"password": "Pa&ss\\w0rd\"x<y>Z"}`, `{"password": "****"}`},
		{"Python repr", `{'password': 'Pa&ss\\w0rd"x<y>Z'}`, `{'password': '****'}`},
		{"Go %q", fmt.Sprintf("parse %q: invalid", pw), `parse "****": invalid`},
		{"Python json.dumps, non-ASCII", `{"password": "p\u00e4\\ss-w\u00f6rd"}`, `{"password": "****"}`},
		{"Python json.dumps, emoji", `{"password": "password\ud83d\ude00"}`, `{"password": "****"}`},
		{"Go json.Marshal, non-ASCII", `"password":"pä\\ss-wörd"`, `"password":"****"`},
		{"SQL string literal", `CREATE SECRET s (TYPE quack, TOKEN 'to''ken')`, `CREATE SECRET s (TYPE quack, TOKEN '****')`},
	}
	for _, tt := range tests {
		if got := r.Mask(tt.in); got != tt.want {
			t.Errorf("%s:\n got: %s\nwant: %s", tt.name, got, tt.want)
		}
	}
}

func TestMaskerAddMasksValuesFromThenOn(t *testing.T) {
	t.Parallel()

	r := New(nil)
	if !r.Empty() {
		t.Fatal("a masker without values should be empty")
	}
	var out bytes.Buffer
	w := r.Writer(&out)

	if _, err := w.Write([]byte("before vault-secret-1\n")); err != nil {
		t.Fatal(err)
	}
	r.Add("vault-secret-1")
	if r.Empty() {
		t.Fatal("Add should make the masker non-empty")
	}
	if _, err := w.Write([]byte("after vault-secret-1\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	if want := "before vault-secret-1\nafter " + Mask + "\n"; out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
	if got := r.Mask("x vault-secret-1"); got != "x "+Mask {
		t.Fatalf("Mask = %q", got)
	}
}

func TestMaskerAddIsSafeWhileWriting(t *testing.T) {
	t.Parallel()

	r := New([]string{"first-secret"})
	w := r.Writer(io.Discard)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 200 {
				_, _ = w.Write([]byte("line with first-secret and more\n"))
			}
		})
		wg.Go(func() { r.Add(fmt.Sprintf("added-secret-%d", i)) })
	}
	wg.Wait()
	if got := r.Mask("added-secret-7"); got != Mask {
		t.Fatalf("Mask = %q", got)
	}
}
