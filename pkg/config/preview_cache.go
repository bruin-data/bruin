package config

import (
	"encoding/json"
	"io"
	"maps"
	"path/filepath"
	"reflect"
	"sync"

	"github.com/bruin-data/bruin/pkg/user"
	"github.com/spf13/afero"
)

// previewSettings are read without connecting, by lineage and render. Bruin remembers the ones a linked item
// holds, so those commands work without contacting the vault. None of them may be a secret.
var previewSettings = map[string]bool{
	"database":           true,
	"catalog":            true,
	"project_id":         true,
	"query_results_path": true,
	"cluster":            true,
	"storage_uri":        true,
}

const (
	previewCacheFile    = "external_vault_previews.json"
	maxPreviewCacheSize = 1 << 20
)

// previewCache holds linked items' preview settings, keyed by previewKey, in a file in Bruin's home folder.
type previewCache struct {
	fs   afero.Fs
	path func() (string, error)
	mu   sync.Mutex
}

var defaultPreviewCache = &previewCache{
	fs: afero.NewOsFs(),
	path: func() (string, error) {
		home, err := user.HomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Join(home, previewCacheFile), nil
	},
}

func (p *previewCache) recall(uri string) map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read()[uri]
}

// remember replaces what is kept for the link with the item's preview settings. It is best effort: if the file
// can't be written, lineage and render just go without those settings, as before.
func (p *previewCache) remember(uri string, settings map[string]string) {
	values := map[string]string{}
	for key, value := range settings {
		if previewSettings[key] {
			values[key] = value
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	all := p.read()
	if maps.Equal(all[uri], values) {
		return
	}
	if all == nil {
		all = map[string]map[string]string{}
	}
	if len(values) == 0 {
		delete(all, uri)
	} else {
		all[uri] = values
	}
	_ = p.write(all)
}

func (p *previewCache) read() map[string]map[string]string {
	path, err := p.path()
	if err != nil {
		return nil
	}
	file, err := p.fs.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	buf, err := io.ReadAll(io.LimitReader(file, maxPreviewCacheSize+1))
	if err != nil || len(buf) > maxPreviewCacheSize {
		return nil
	}
	var all map[string]map[string]string
	if json.Unmarshal(buf, &all) != nil {
		return nil
	}
	return all
}

// write replaces the file in one step, so another bruin process never reads half of it.
func (p *previewCache) write(all map[string]map[string]string) error {
	path, err := p.path()
	if err != nil {
		return err
	}
	buf, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	if err := p.fs.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := afero.TempFile(p.fs, filepath.Dir(path), previewCacheFile+".*")
	if err != nil {
		return err
	}
	_, writeErr := tmp.Write(buf)
	closeErr := tmp.Close()
	if writeErr == nil && closeErr == nil {
		writeErr = p.fs.Chmod(tmp.Name(), 0o600)
	}
	if writeErr == nil && closeErr == nil {
		writeErr = p.fs.Rename(tmp.Name(), path)
	}
	if writeErr != nil || closeErr != nil {
		_ = p.fs.Remove(tmp.Name())
		if writeErr != nil {
			return writeErr
		}
		return closeErr
	}
	return nil
}

// previewKey names an item's entry: the same link can name another item under another account, and each connection
// type reads its own settings from an item.
func previewKey(ref externalVaultRef, connType reflect.Type) string {
	key := connType.Name() + " " + ref.uri
	if scoped, ok := defaultVaultProviders[ref.scheme].(accountScoped); ok && scoped.account() != "" {
		key += " account=" + scoped.account()
	}
	return key
}

func (c *Config) previews() *previewCache {
	if c.previewCache != nil {
		return c.previewCache
	}
	return defaultPreviewCache
}

// PreviewOf returns conn, a connection of the selected environment, for commands that read its settings without
// connecting, such as lineage and render. For a linked connection, preview settings its file entry leaves empty come
// from what Bruin remembered the last time it read the item. It returns a copy, so remembered values never reach a
// saved file.
func (c *Config) PreviewOf(conn any) any {
	value := reflect.ValueOf(conn)
	if c == nil || !value.IsValid() || value.Kind() != reflect.Pointer || value.IsNil() {
		return conn
	}
	ref, err := parseExternalVaultRef(externalVaultOf(value))
	if err != nil {
		return conn
	}
	remembered := c.previews().recall(previewKey(ref, value.Elem().Type()))
	if len(remembered) == 0 {
		return conn
	}

	copied := reflect.New(value.Elem().Type())
	copied.Elem().Set(value.Elem())
	for key, setting := range remembered {
		field, ok := yamlFieldValue(copied.Elem(), key)
		if previewSettings[key] && ok && field.Kind() == reflect.String && field.IsZero() {
			field.SetString(setting)
		}
	}
	return copied.Interface()
}
