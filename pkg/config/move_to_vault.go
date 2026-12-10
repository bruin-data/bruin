package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	path2 "github.com/bruin-data/bruin/pkg/path"
	"github.com/spf13/afero"
	"gopkg.in/yaml.v3"
)

// VaultMoveSetting is one setting of a planned move; Reason says why it stays in the config file.
type VaultMoveSetting struct {
	Name   string `json:"name"`
	Secret bool   `json:"secret"`
	Reason string `json:"reason,omitempty"`
	// File is the key file a moving key-file setting points to, as written; it is attached to the item.
	File string `json:"file,omitempty"`
}

// VaultMovePlan says what moving a connection into a vault item would do, without doing it.
type VaultMovePlan struct {
	Environment string             `json:"environment"`
	Name        string             `json:"name"`
	Type        string             `json:"type"`
	Link        string             `json:"bruin_external_vault"`
	Moves       []VaultMoveSetting `json:"moves"`
	Stays       []VaultMoveSetting `json:"stays"`
	Warnings    []string           `json:"warnings"`

	// values are the moving settings as written in the file; they are never printed.
	values     map[string]string
	uploads    map[string]keyFileUpload
	structType reflect.Type
}

// SameAs reports whether the plan would do exactly what other, an earlier plan of the same connection, showed: the
// same item, the same settings with the same values, and the same key files with the same contents.
func (p *VaultMovePlan) SameAs(other *VaultMovePlan) bool {
	return p.Environment == other.Environment && p.Name == other.Name && p.Type == other.Type && p.Link == other.Link &&
		slices.Equal(p.Moves, other.Moves) && slices.Equal(p.Stays, other.Stays) &&
		maps.Equal(p.values, other.values) && maps.Equal(p.uploads, other.uploads)
}

// keyFileUpload is a key file the move attaches to the item, under name, read from path.
type keyFileUpload struct {
	name, path, contents string
}

// bruinSettings tell Bruin how to treat a connection and are read before any connection is opened.
var bruinSettings = map[string]bool{
	"max_concurrent_assets": true,
	"use_cloud":             true,
}

const sharedInFile = "it is shared with another part of the file through a YAML anchor"

// PlanVaultMove plans moving a connection's settings, as written in the config file, into a new item named
// <environment>_<connection> in vault, such as op://acme_dev. It contacts no vault and changes nothing.
func (c *Config) PlanVaultMove(environment, name, vault string) (*VaultMovePlan, error) {
	if c.fromEnvContent {
		return nil, errConfigFromEnvironment
	}
	env, ok := c.Environments[environment]
	if !ok || env.Connections == nil {
		return nil, fmt.Errorf("environment '%s' not found in the configuration file", environment)
	}

	var connType string
	var conn reflect.Value
	count := 0
	for t, candidate := range env.Connections.all() {
		if nameOf(candidate) == name {
			connType, conn = t, candidate
			count++
		}
	}
	link := externalVaultLink{env: environment, connType: connType, name: name}
	switch {
	case count == 0:
		return nil, fmt.Errorf("connection '%s' not found in environment '%s'", name, environment)
	case count > 1:
		return nil, fmt.Errorf("%s: another connection in the environment has the same name; give it a unique name before moving it", link.where())
	case externalVaultOf(conn) != "":
		return nil, fmt.Errorf("%s: it already uses %s", link.where(), externalVaultOf(conn))
	}

	uri := vault + "/" + environment + "_" + name
	ref, err := checkNewExternalVaultLink(connType, uri)
	if err != nil {
		return nil, fmt.Errorf("%s: %s would not be a valid link: %w", link.where(), uri, err)
	}
	vaultName, _, _ := strings.Cut(ref.path, "/")
	plan := &VaultMovePlan{
		Environment: environment,
		Name:        name,
		Type:        connType,
		Link:        uri,
		Moves:       []VaultMoveSetting{},
		Stays:       []VaultMoveSetting{},
		Warnings:    c.sharedVaultWarnings(environment, ref.scheme, vaultName),
	}

	entry, err := c.connectionEntry(environment, connType, name)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", link.where(), err)
	}
	plan.structType = dereferenceType(conn.Type())
	plan.sortSettings(entry, connType, plan.structType, keyFiles{fs: c.fs, loaded: conn.Elem()})
	if len(plan.Moves) == 0 {
		return nil, fmt.Errorf("%s: none of its settings can be moved", link.where())
	}
	return plan, nil
}

// UnlinkedConnections are the names of the environment's connections that don't use bruin_external_vault yet.
func (c *Config) UnlinkedConnections(environment string) ([]string, error) {
	env, ok := c.Environments[environment]
	if !ok || env.Connections == nil {
		return nil, fmt.Errorf("environment '%s' not found in the configuration file", environment)
	}
	names := []string{}
	for _, conn := range env.Connections.all() {
		if name := nameOf(conn); name != "" && externalVaultOf(conn) == "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names, nil
}

// checkNewExternalVaultLink checks a link Bruin is about to write with the same rules its provider uses to read it.
func checkNewExternalVaultLink(connType, uri string) (externalVaultRef, error) {
	if err := checkExternalVaultLink(connType, uri); err != nil {
		return externalVaultRef{}, err
	}
	ref, _ := parseExternalVaultRef(uri)
	provider, err := defaultVaultProviders.provider(ref.scheme)
	if err != nil {
		return externalVaultRef{}, err
	}
	if checker, ok := provider.(pathChecker); ok {
		if err := checker.checkPath(ref.path); err != nil {
			return externalVaultRef{}, err
		}
	}
	return ref, nil
}

// connectionEntry finds the connection's own entry in the config file as written.
func (c *Config) connectionEntry(environment, connType, name string) (*yaml.Node, error) {
	if c.rawYAML == nil {
		return nil, errors.New("the configuration file has not been read")
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(c.rawYAML, &doc); err != nil || len(doc.Content) == 0 {
		return nil, errors.New("could not read the configuration file")
	}

	// Saving writes shared text out in full, so an entry reached through an anchor would keep its settings elsewhere.
	shared := errors.New(sharedInFile + "; give it its own entry before moving it")
	node := doc.Content[0]
	for _, key := range []string{"environments", environment, "connections", connType} {
		if node == nil || node.Kind != yaml.MappingNode || node.Anchor != "" {
			return nil, shared
		}
		node = mappingValue(node, key)
	}
	if node == nil || node.Kind != yaml.SequenceNode || node.Anchor != "" {
		return nil, shared
	}
	for _, entry := range node.Content {
		if entry.Kind == yaml.MappingNode && entry.Anchor == "" && itemName(entry) == name {
			return entry, nil
		}
	}
	return nil, shared
}

// sortSettings puts each setting written in the entry into Moves or Stays, in file order.
func (p *VaultMovePlan) sortSettings(entry *yaml.Node, connType string, structType reflect.Type, files keyFiles) {
	written := map[string]bool{}
	flat := flattenYAML(entry)
	for i := 0; i+1 < len(flat.Content); i += 2 {
		written[flat.Content[i].Value] = true
	}
	own := map[string]bool{}
	for i := 0; i+1 < len(entry.Content); i += 2 {
		key, value := entry.Content[i], entry.Content[i+1]
		if key.ShortTag() == "!!merge" {
			continue
		}
		own[key.Value] = true
		if key.Value == "name" || value.ShortTag() == "!!null" || (value.Kind == yaml.ScalarNode && value.Value == "") {
			continue
		}

		field, known := yamlStructField(structType, key.Value)
		if known && isZeroSetting(value, field.Type) {
			continue
		}
		setting := VaultMoveSetting{Name: key.Value, Secret: known && field.Tag.Get("sensitive") == "true"}
		switch {
		case !known:
			setting.Reason = "it isn't a setting of " + connType + " connections"
		case value.Kind == yaml.AliasNode || value.Anchor != "":
			setting.Reason = sharedInFile
		case bruinSettings[key.Value]:
			setting.Reason = "Bruin reads it before opening any connection"
		case keyContentsSetting(structType, key.Value) != "" && value.Kind == yaml.ScalarNode && plainScalarTags[value.ShortTag()] &&
			!configEnvVarRegex.MatchString(value.Value):
			setting.Reason = p.planUpload(files, key.Value, value.Value, written[keyContentsSetting(structType, key.Value)])
			if setting.Reason == "" {
				setting.File = value.Value
				p.Moves = append(p.Moves, setting)
				continue
			}
		case isLocalPath(connType, key.Value):
			setting.Reason = "it is a path on this machine"
		case value.Kind != yaml.ScalarNode || !isYAMLScalarKind(dereferenceType(field.Type).Kind()):
			setting.Reason = "only single values can be read from an item"
		case !plainScalarTags[value.ShortTag()]:
			setting.Reason = "it uses the YAML tag " + value.ShortTag()
		case configEnvVarRegex.MatchString(value.Value):
			setting.Reason = "it reads an environment variable, and values in an item are used as they are"
		}
		if setting.Reason == "" {
			if p.values == nil {
				p.values = map[string]string{}
			}
			p.values[key.Value] = value.Value
			p.Moves = append(p.Moves, setting)
		} else {
			p.Stays = append(p.Stays, setting)
		}
	}

	for i := 0; i+1 < len(flat.Content); i += 2 {
		if key := flat.Content[i].Value; !own[key] {
			field, known := yamlStructField(structType, key)
			p.Stays = append(p.Stays, VaultMoveSetting{Name: key, Secret: known && field.Tag.Get("sensitive") == "true", Reason: sharedInFile})
		}
	}
}

// readKeyFile reads a regular text file of at most maxAttachmentSize, reading no more than that, so a pipe, device or
// growing file can't hang the plan or fill memory. It returns why it can't otherwise.
func readKeyFile(fs afero.Fs, path string) ([]byte, string) {
	info, err := fs.Stat(path)
	if err != nil {
		return nil, "can't be read"
	}
	if !info.Mode().IsRegular() {
		return nil, "isn't a regular file"
	}
	file, err := fs.Open(path)
	if err != nil {
		return nil, "can't be read"
	}
	defer file.Close()
	buf, err := io.ReadAll(io.LimitReader(file, maxAttachmentSize+1))
	switch {
	case err != nil:
		return nil, "can't be read"
	case len(buf) > maxAttachmentSize:
		return nil, "is larger than 1 MiB"
	case !utf8.Valid(buf):
		return nil, "is not text"
	}
	return buf, ""
}

// attachmentName keeps the file's name when a reference can hold it, and otherwise names the attachment after the
// setting, numbered when another key file of the move already has that name.
func (p *VaultMovePlan) attachmentName(key, path string) string {
	taken := map[string]bool{}
	for _, upload := range p.uploads {
		taken[strings.ToLower(upload.name)] = true
	}
	if name := filepath.Base(path); validReferencePart(name) && !taken[strings.ToLower(name)] {
		return name
	}
	ext := filepath.Ext(path)
	if !validReferencePart(ext) {
		ext = ""
	}
	name := key + ext
	for i := 2; taken[strings.ToLower(name)]; i++ {
		name = fmt.Sprintf("%s_%d%s", key, i, ext)
	}
	return name
}

// keyFiles reads the key files a connection points to, at the paths Bruin uses: loaded holds the connection as
// loaded, where some paths were already made absolute.
type keyFiles struct {
	fs     afero.Fs
	loaded reflect.Value
}

// planUpload plans attaching the key file at path to the item, so the key moves instead of its path. It returns why
// the setting stays in the file instead, or "".
func (p *VaultMovePlan) planUpload(files keyFiles, key, path string, contentsWritten bool) string {
	contents := keyContentsSetting(p.structType, key)
	if contentsWritten {
		return "the connection also sets " + contents
	}
	loaded, _ := yamlFieldValue(files.loaded, key)
	local := loaded.String()
	// Bruin reads a path it left relative from wherever it runs, which differs between connection types, so
	// only a path it knows exactly is attached.
	if !filepath.IsAbs(local) {
		return path + " is a relative path that Bruin reads from where it runs, so the key file can't be attached; write it as an absolute path to move it"
	}
	buf, reason := readKeyFile(files.fs, local)
	if reason != "" {
		return path + " " + reason + ", so the key file can't be attached"
	}

	name := p.attachmentName(key, local)
	if p.values == nil {
		p.values = map[string]string{}
	}
	if p.uploads == nil {
		p.uploads = map[string]keyFileUpload{}
	}
	p.values[key] = name
	p.uploads[key] = keyFileUpload{name: name, path: local, contents: string(buf)}
	return ""
}

var plainScalarTags = map[string]bool{"!!str": true, "!!int": true, "!!bool": true, "!!float": true}

// isZeroSetting reports whether a value decodes to its setting's zero value, which Bruin treats as not set.
func isZeroSetting(value *yaml.Node, fieldType reflect.Type) bool {
	if value.Kind != yaml.ScalarNode {
		return false
	}
	target := reflect.New(dereferenceType(fieldType))
	return value.Decode(target.Interface()) == nil && target.Elem().IsZero()
}

// sharedVaultWarnings names the other environments that already link to the vault, whose readers can then read
// both environments' connections.
func (c *Config) sharedVaultWarnings(environment, scheme, vault string) []string {
	var others []string
	for name, env := range c.Environments {
		if name == environment || env.Connections == nil {
			continue
		}
		for _, conn := range env.Connections.all() {
			ref, err := parseExternalVaultRef(externalVaultOf(conn))
			if err == nil && ref.scheme == scheme && strings.SplitN(ref.path, "/", 2)[0] == vault {
				others = append(others, name)
				break
			}
		}
	}
	sort.Strings(others)

	warnings := make([]string, 0, len(others))
	for _, other := range others {
		warnings = append(warnings, fmt.Sprintf("environment '%s' also links to %s://%s, so anyone who can open this vault can read the connections of both environments", other, scheme, vault))
	}
	return warnings
}

type vaultItemField struct {
	label, value string
	secret       bool
}

type newVaultItem struct {
	title, note string
	fields      []vaultItemField
	// files are attached under name, read from path.
	files []keyFileUpload
}

// itemCreator is the optional part of a vaultProvider that creates items.
type itemCreator interface {
	itemTitles(ctx context.Context, vault string) ([]string, error)
	createItem(ctx context.Context, vault string, item newVaultItem) error
}

func (c *Config) providers() vaultProviders {
	if providers, ok := c.vaultFetcher.(vaultProviders); ok {
		return providers
	}
	return defaultVaultProviders
}

// MoveToVault creates the planned item, reads it back, and only then replaces the moved settings in the config file
// with the link. A failure after the item exists leaves the file as it was and says where the item is.
func (c *Config) MoveToVault(ctx context.Context, plan *VaultMovePlan) error {
	ref, err := checkNewExternalVaultLink(plan.Type, plan.Link)
	if err != nil {
		return err
	}
	if len(plan.Moves) == 0 || len(plan.values) != len(plan.Moves) {
		return errors.New("the plan has no values to move; make it with PlanVaultMove")
	}
	if err := c.checkFileUnchanged(); err != nil {
		return err
	}
	vault, item, _ := strings.Cut(ref.path, "/")
	provider, err := c.providers().provider(ref.scheme)
	if err != nil {
		return err
	}
	creator, ok := provider.(itemCreator)
	if !ok {
		return fmt.Errorf("items can't be created in %s:// vaults yet", ref.scheme)
	}

	// The link names the item by its title, so the title must not be taken.
	titles, err := creator.itemTitles(ctx, vault)
	if err != nil {
		return fmt.Errorf("could not list the items in %s://%s: %w", ref.scheme, vault, err)
	}
	for _, title := range titles {
		if strings.EqualFold(title, item) {
			return fmt.Errorf("%s://%s already has an item called '%s'; link the connection to it, or move it to another vault", ref.scheme, vault, title)
		}
	}

	newItem := newVaultItem{
		title: item,
		note:  fmt.Sprintf("Settings of the Bruin %s connection '%s' in environment '%s'.", plan.Type, plan.Name, plan.Environment),
	}
	for _, setting := range plan.Moves {
		newItem.fields = append(newItem.fields, vaultItemField{label: setting.Name, value: plan.values[setting.Name], secret: setting.Secret})
		if upload, ok := plan.uploads[setting.Name]; ok {
			newItem.files = append(newItem.files, upload)
		}
	}
	if err := creator.createItem(ctx, vault, newItem); err != nil {
		return fmt.Errorf("could not create %s: %w; %s was not changed, but check whether the item exists before trying again", plan.Link, err, c.path)
	}

	if err := c.linkMovedConnection(ctx, plan, provider, ref); err != nil {
		return fmt.Errorf("%w; %s was not changed, and %s holds a copy of the moved settings", err, c.path, plan.Link)
	}
	c.previews().remember(previewKey(ref, plan.structType), plan.values)
	return nil
}

func (c *Config) linkMovedConnection(ctx context.Context, plan *VaultMovePlan, provider vaultProvider, ref externalVaultRef) error {
	stored, err := provider.FetchItem(ctx, ref.path)
	if err != nil {
		return fmt.Errorf("could not read the new item back: %w", err)
	}
	updated, err := c.yamlWithMovedConnection(plan)
	if err != nil {
		return err
	}
	if err := c.checkMovedConnection(ctx, plan, ref, updated, stored); err != nil {
		return err
	}
	if err := c.checkFileUnchanged(); err != nil {
		return err
	}
	return path2.WriteSecretFile(c.fs, c.path, updated)
}

func (c *Config) checkFileUnchanged() error {
	onDisk, err := readConfigYAML(c.fs, c.path)
	if err != nil {
		return err
	}
	if !bytes.Equal(onDisk, c.rawYAML) {
		return errors.New("the config file changed since it was read; run the command again")
	}
	return nil
}

// itemFields serves one item's fields, already read.
type itemFields map[string]string

func (f itemFields) FetchItem(context.Context, externalVaultRef) (map[string]string, error) {
	return f, nil
}

// checkMovedConnection loads the updated file, fills the connection from the item as a command would, and checks
// that every moved setting comes out exactly as it was loaded before the move.
func (c *Config) checkMovedConnection(ctx context.Context, plan *VaultMovePlan, ref externalVaultRef, updated []byte, stored map[string]string) error {
	var reloaded Config
	if err := decodeConfigYAML(updated, &reloaded); err != nil {
		return fmt.Errorf("the updated config file would not load: %w", err)
	}
	conn := reflect.ValueOf(reloaded.Environments[plan.Environment].Connections.GetConnection(plan.Name))
	link := externalVaultLink{env: plan.Environment, connType: plan.Type, name: plan.Name, ref: ref}
	if _, err := fillFromExternalVault(ctx, conn, link, itemFields(stored)); err != nil {
		return fmt.Errorf("the connection would not read the new item: %w", err)
	}

	before := reflect.ValueOf(c.Environments[plan.Environment].Connections.GetConnection(plan.Name)).Elem()
	var mismatched []string
	for _, setting := range plan.Moves {
		now, _ := yamlFieldValue(conn.Elem(), setting.Name)
		// A key file now comes from the attachment: its setting is empty and the key's contents are the file's.
		if upload, ok := plan.uploads[setting.Name]; ok {
			key, _ := yamlFieldValue(conn.Elem(), keyContentsSetting(plan.structType, setting.Name))
			if !now.IsZero() || key.String() != upload.contents {
				mismatched = append(mismatched, setting.Name)
			}
			continue
		}
		was, _ := yamlFieldValue(before, setting.Name)
		if !reflect.DeepEqual(was.Interface(), now.Interface()) {
			mismatched = append(mismatched, setting.Name)
		}
	}
	if len(mismatched) > 0 {
		return fmt.Errorf("the new item doesn't give the same value for %s", strings.Join(mismatched, ", "))
	}
	return nil
}

// yamlWithMovedConnection renders the config file as saving writes it, with the moved settings of the connection
// replaced by the link and everything else kept as written.
func (c *Config) yamlWithMovedConnection(plan *VaultMovePlan) ([]byte, error) {
	if c.fromEnvContent {
		return nil, errConfigFromEnvironment
	}
	current, err := yaml.Marshal(c)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(current, &doc); err != nil || len(doc.Content) == 0 {
		return nil, errors.New("could not render the config file")
	}
	entry := doc.Content[0]
	for _, key := range []string{"environments", plan.Environment, "connections", plan.Type} {
		if entry != nil {
			entry = mappingValue(entry, key)
		}
	}
	var found *yaml.Node
	if entry != nil {
		for _, candidate := range entry.Content {
			if itemName(candidate) == plan.Name {
				found = candidate
			}
		}
	}
	if found == nil {
		return nil, fmt.Errorf("connection '%s' not found in environment '%s'", plan.Name, plan.Environment)
	}
	for _, setting := range plan.Moves {
		deleteMappingKey(found, setting.Name)
	}
	appendMappingKey(found, externalVaultKey, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: plan.Link})

	current, err = yaml.Marshal(&doc)
	if err != nil {
		return nil, err
	}
	updated, err := keepUnchangedYAML(c.rawYAML, c.loadedYAML, current, c.edits)
	if err != nil {
		return nil, err
	}

	var reloaded Config
	if err := decodeConfigYAML(updated, &reloaded); err != nil {
		return nil, fmt.Errorf("the updated config file would not load: %w", err)
	}
	env, ok := reloaded.Environments[plan.Environment]
	if !ok || env.Connections == nil {
		return nil, errors.New("the updated config file would lose the environment")
	}
	conn := reflect.ValueOf(env.Connections.GetConnection(plan.Name))
	if !conn.IsValid() || externalVaultOf(conn) != plan.Link {
		return nil, errors.New("the updated config file would not link the connection to the new item")
	}
	return updated, nil
}
