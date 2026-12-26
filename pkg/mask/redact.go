package mask

import (
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
)

// registered holds the secrets of every connection the process has configured,
// so messages printed outside a masked run (errors from `connections test`,
// `query`, the internal commands) hide them too.
var registered = struct {
	mu     sync.Mutex
	seen   map[string]struct{}
	masker *Masker
}{seen: map[string]struct{}{}, masker: New(nil)}

// Register adds secret values that String hides from now on.
func Register(values ...string) {
	registered.mu.Lock()
	defer registered.mu.Unlock()
	var fresh []string
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := registered.seen[v]; ok {
			continue
		}
		registered.seen[v] = struct{}{}
		fresh = append(fresh, v)
	}
	registered.masker.Add(fresh...)
}

// disabled turns String into a no-op, for runs started with
// `--mask-credentials=false`.
var disabled atomic.Bool

// SetEnabled turns masking by String on or off for the rest of the process.
func SetEnabled(enabled bool) {
	disabled.Store(!enabled)
}

// String hides every registered secret in s, plus any credential embedded in a
// connection URI or DSN, which drivers echo verbatim in their errors.
func String(s string) string {
	if disabled.Load() {
		return s
	}
	return RedactURICredentials(registered.masker.Mask(s))
}

var (
	// scheme://user:password@ — the password is everything up to the last @
	// before the host, never crossing whitespace, quotes or a path.
	userinfoPassword = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.\-]*://[^\s/:@"'\\]*):([^\s/"'\\]+)@`)
	// key=value pairs in a query string (?a=1&b=2) or a semicolon-separated
	// connection string (Server=x;Password=y), plus free-standing key=value.
	// A value stops at "?" so `uri=https://h/p?token=x` still reaches token.
	keyValue = regexp.MustCompile(`(^|[?&;\s(\[{,"'])([A-Za-z][A-Za-z0-9_.\-]*)=([^?&;\s"'\\#)\]},]*)`)
)

// RedactURICredentials masks the password in URI userinfo and the value of
// every credential-named key=value pair (password, clientSecret, token, ...).
// It needs no knowledge of the secret, so it also covers values that never
// passed through Register, such as ones read from a secrets backend.
func RedactURICredentials(s string) string {
	if !strings.Contains(s, "=") && !strings.Contains(s, "@") {
		return s
	}
	s = userinfoPassword.ReplaceAllString(s, "$1:"+Mask+"@")
	return keyValue.ReplaceAllStringFunc(s, func(m string) string {
		parts := keyValue.FindStringSubmatch(m)
		prefix, key, value := parts[1], parts[2], parts[3]
		if value == "" || value == Mask || !isCredentialKey(key) {
			return m
		}
		return prefix + key + "=" + Mask
	})
}

func isCredentialKey(key string) bool {
	name := stripKeySeparators(key)
	for _, marker := range credentialKeyMarkers {
		if strings.Contains(name, marker) {
			return true
		}
	}
	return false
}
