package config

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

const externalVaultKey = "bruin_external_vault"

type externalVaultRef struct {
	uri    string
	scheme string
	path   string
}

type secretItemFetcher interface {
	FetchItem(ctx context.Context, ref externalVaultRef) (map[string]string, error)
}

// vaultProvider reads one item from a secret manager; path is the reference after "<scheme>://".
type vaultProvider interface {
	FetchItem(ctx context.Context, path string) (map[string]string, error)
}

var defaultVaultProviders = vaultProviders{
	"op": onePasswordCLI{},
}

var defaultExternalVaultFetcher secretItemFetcher = &cachingFetcher{next: defaultVaultProviders}

func parseExternalVaultRef(uri string) (externalVaultRef, error) {
	scheme, path, ok := strings.Cut(uri, "://")
	if !ok || scheme == "" || path == "" {
		return externalVaultRef{}, fmt.Errorf("%q is not a vault reference, expected <scheme>://<path> such as op://<vault>/<item>", uri)
	}
	return externalVaultRef{uri: uri, scheme: scheme, path: path}, nil
}

type vaultProviders map[string]vaultProvider

func (p vaultProviders) provider(scheme string) (vaultProvider, error) {
	provider, ok := p[scheme]
	if !ok {
		supported := make([]string, 0, len(p))
		for scheme := range p {
			supported = append(supported, scheme+"://")
		}
		sort.Strings(supported)
		return nil, fmt.Errorf("unsupported vault scheme %q, supported: %s", scheme, strings.Join(supported, ", "))
	}
	return provider, nil
}

func (p vaultProviders) FetchItem(ctx context.Context, ref externalVaultRef) (map[string]string, error) {
	provider, err := p.provider(ref.scheme)
	if err != nil {
		return nil, err
	}
	return provider.FetchItem(ctx, ref.path)
}

type vaultInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// accountScoped is the optional part of a vaultProvider whose links depend on which account is used, so the same
// link can name different items.
type accountScoped interface {
	account() string
}

// pathChecker is the optional part of a vaultProvider that rejects a link's path it could not read.
type pathChecker interface {
	checkPath(path string) error
}

// vaultLister is the optional part of a vaultProvider that lists the vaults the user can open.
type vaultLister interface {
	ListVaults(ctx context.Context) ([]vaultInfo, error)
}

// vaultCreator is the optional part of a vaultProvider that creates vaults.
type vaultCreator interface {
	CreateVault(ctx context.Context, name string) (vaultInfo, error)
}

type Vault struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	URI  string `json:"uri"`
}

// ListVaults returns the vaults of one provider, such as "op", that the user can open; it may prompt for sign-in.
func ListVaults(ctx context.Context, scheme string) ([]Vault, error) {
	return defaultVaultProviders.listVaults(ctx, scheme)
}

func (p vaultProviders) listVaults(ctx context.Context, scheme string) ([]Vault, error) {
	provider, err := p.provider(scheme)
	if err != nil {
		return nil, err
	}
	lister, ok := provider.(vaultLister)
	if !ok {
		return nil, fmt.Errorf("vaults can't be listed for %s:// yet", scheme)
	}
	found, err := lister.ListVaults(ctx)
	if err != nil {
		return nil, err
	}

	sameName := map[string]int{}
	for _, vault := range found {
		sameName[vault.Name]++
	}
	vaults := make([]Vault, 0, len(found))
	for _, vault := range found {
		// A link names the vault, but a name that is shared, has "/" or starts with "-" can't, so the ID is used.
		ref := vault.Name
		if ref == "" || sameName[ref] > 1 || strings.Contains(ref, "/") || strings.HasPrefix(ref, "-") {
			ref = vault.ID
		}
		vaults = append(vaults, Vault{ID: vault.ID, Name: vault.Name, URI: scheme + "://" + ref})
	}
	sort.Slice(vaults, func(i, j int) bool {
		if vaults[i].Name != vaults[j].Name {
			return vaults[i].Name < vaults[j].Name
		}
		return vaults[i].ID < vaults[j].ID
	})
	return vaults, nil
}

// CreateVault creates a vault called name with one provider, such as "op", and returns it with its link prefix. Only
// the user who creates it can open it until it is shared in the provider.
func CreateVault(ctx context.Context, scheme, name string) (Vault, error) {
	return defaultVaultProviders.createVault(ctx, scheme, name)
}

func (p vaultProviders) createVault(ctx context.Context, scheme, name string) (Vault, error) {
	name = strings.TrimSpace(name)
	switch {
	case name == "":
		return Vault{}, errors.New("give the vault a name")
	case strings.Contains(name, "/"), strings.HasPrefix(name, "-"):
		// Links name the vault, and such a name can't be part of one.
		return Vault{}, fmt.Errorf("'%s' can't be used in a link: a vault name can't contain '/' or start with '-'", name)
	}
	provider, err := p.provider(scheme)
	if err != nil {
		return Vault{}, err
	}
	creator, ok := provider.(vaultCreator)
	if !ok {
		return Vault{}, fmt.Errorf("vaults can't be created for %s:// yet", scheme)
	}

	// Links name the vault, so a second vault with the same name would make them ambiguous.
	existing, err := p.listVaults(ctx, scheme)
	if err != nil {
		return Vault{}, err
	}
	for _, vault := range existing {
		if strings.EqualFold(vault.Name, name) {
			return Vault{}, fmt.Errorf("a vault called '%s' already exists; link connections to it with %s", vault.Name, vault.URI)
		}
	}

	created, err := creator.CreateVault(ctx, name)
	if err != nil {
		return Vault{}, err
	}
	if created.Name == "" {
		created.Name = name
	}
	return Vault{ID: created.ID, Name: created.Name, URI: scheme + "://" + created.Name}, nil
}

// cachingFetcher fetches each item once per process; failures are not cached so a later load can retry.
type cachingFetcher struct {
	next  secretItemFetcher
	mu    sync.Mutex
	items map[string]map[string]string
}

func (c *cachingFetcher) FetchItem(ctx context.Context, ref externalVaultRef) (map[string]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if fields, ok := c.items[ref.uri]; ok {
		return fields, nil
	}

	fields, err := c.next.FetchItem(ctx, ref)
	if err != nil {
		return nil, err
	}
	if c.items == nil {
		c.items = make(map[string]map[string]string)
	}
	c.items[ref.uri] = fields

	return fields, nil
}

type externalVaultLink struct {
	env      string
	connType string
	name     string
	ref      externalVaultRef
}

func (l externalVaultLink) where() string {
	return fmt.Sprintf("connection '%s' (%s) in environment '%s'", l.name, l.connType, l.env)
}

// all yields every connection with its type, as a pointer to the connection.
func (c *Connections) all() iter.Seq2[string, reflect.Value] {
	return func(yield func(string, reflect.Value) bool) {
		value := reflect.ValueOf(c).Elem()
		for i := range value.NumField() {
			field := value.Type().Field(i)
			list := value.Field(i)
			if !field.IsExported() || list.Kind() != reflect.Slice {
				continue
			}
			connType, _ := yamlTagName(field)
			for j := range list.Len() {
				if !yield(connType, list.Index(j).Addr()) {
					return
				}
			}
		}
	}
}

func externalVaultOf(conn reflect.Value) string {
	if linked, ok := conn.Interface().(interface{ GetExternalVault() string }); ok {
		return linked.GetExternalVault()
	}
	return ""
}

func nameOf(conn reflect.Value) string {
	if named, ok := conn.Interface().(Named); ok {
		return named.GetName()
	}
	return ""
}

// checkExternalVaultLinks rejects links Bruin can't use when the config loads; nothing is fetched here.
func checkExternalVaultLinks(config *Config) error {
	envNames := make([]string, 0, len(config.Environments))
	for name := range config.Environments {
		envNames = append(envNames, name)
	}
	sort.Strings(envNames)

	for _, envName := range envNames {
		connections := config.Environments[envName].Connections
		if connections == nil {
			continue
		}
		names := map[string]int{}
		for _, conn := range connections.all() {
			names[nameOf(conn)]++
		}
		for connType, conn := range connections.all() {
			uri := externalVaultOf(conn)
			if uri == "" {
				continue
			}
			link := externalVaultLink{env: envName, connType: connType, name: nameOf(conn)}
			if err := checkExternalVaultLink(connType, uri); err != nil {
				return fmt.Errorf("%s: %w", link.where(), err)
			}
			// With two entries of one name, the vault item's values could be paired with the other entry's host.
			if names[link.name] > 1 {
				return fmt.Errorf("%s: another connection in the environment has the same name; a connection that uses %s must have a unique name", link.where(), externalVaultKey)
			}
		}
	}
	return nil
}

func checkExternalVaultLink(connType, uri string) error {
	// bruin login writes the token into this connection and the cloud commands read it from the file.
	if connType == "bruin" {
		return fmt.Errorf("the Bruin Cloud connection can't use %s yet, keep its token in the config file", externalVaultKey)
	}
	_, err := parseExternalVaultRef(uri)
	return err
}

func validateExternalVaultCredential(connType string, creds map[string]any) error {
	value, ok := creds[externalVaultKey]
	if !ok {
		return nil
	}
	uri, ok := value.(string)
	if !ok {
		return fmt.Errorf("%s must be a string like op://<vault>/<item>", externalVaultKey)
	}
	if uri == "" {
		return nil
	}
	return checkExternalVaultLink(connType, uri)
}

// HasExternalVaultConnections reports whether any connection of the selected environment reads from a vault.
func (c *Config) HasExternalVaultConnections() bool {
	if c.SelectedEnvironment == nil || c.SelectedEnvironment.Connections == nil {
		return false
	}
	for _, conn := range c.SelectedEnvironment.Connections.all() {
		if externalVaultOf(conn) != "" {
			return true
		}
	}
	return false
}

// UsesExternalVault reports whether the named connection of the selected environment reads from a vault.
func (c *Config) UsesExternalVault(name string) bool {
	if c.SelectedEnvironment == nil || c.SelectedEnvironment.Connections == nil {
		return false
	}
	conn := reflect.ValueOf(c.SelectedEnvironment.Connections.GetConnection(name))
	return conn.IsValid() && externalVaultOf(conn) != ""
}

// WithoutExternalVaultConnections returns a copy of the config whose selected environment leaves out the
// connections that read from a vault, so they can be built later, only if a command asks for them.
func (c *Config) WithoutExternalVaultConnections() *Config {
	connections := *c.SelectedEnvironment.Connections
	connections.byKey = nil
	connections.typeNameMap = nil
	value := reflect.ValueOf(&connections).Elem()
	for i := range value.NumField() {
		list := value.Field(i)
		if !value.Type().Field(i).IsExported() || list.Kind() != reflect.Slice {
			continue
		}
		kept := reflect.MakeSlice(list.Type(), 0, list.Len())
		for j := range list.Len() {
			if externalVaultOf(list.Index(j).Addr()) == "" {
				kept = reflect.Append(kept, list.Index(j))
			}
		}
		if kept.Len() != list.Len() {
			list.Set(kept)
		}
	}

	env := *c.SelectedEnvironment
	env.Connections = &connections
	filtered := *c
	filtered.SelectedEnvironment = &env
	return &filtered
}

// ExternalVaultConnection reads the named connection's vault item and returns a config that holds only that
// connection, complete. The receiver is not changed, so fetched secrets never reach a config that gets saved.
func (c *Config) ExternalVaultConnection(ctx context.Context, name string) (*Config, error) {
	if !c.UsesExternalVault(name) {
		return nil, fmt.Errorf("connection '%s' does not use %s in environment '%s'", name, externalVaultKey, c.SelectedEnvironmentName)
	}
	conn := reflect.ValueOf(c.SelectedEnvironment.Connections.GetConnection(name))
	link := externalVaultLink{env: c.SelectedEnvironmentName, connType: c.SelectedEnvironment.Connections.ConnectionsSummaryList()[name], name: name}
	ref, err := parseExternalVaultRef(externalVaultOf(conn))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", link.where(), err)
	}
	link.ref = ref

	connections := &Connections{}
	list, ok := connectionsFieldByYAMLKey(reflect.ValueOf(connections).Elem(), link.connType)
	if !ok || list.Kind() != reflect.Slice {
		return nil, fmt.Errorf("%s: unknown connection type", link.where())
	}
	list.Set(reflect.Append(reflect.MakeSlice(list.Type(), 0, 1), conn.Elem()))
	// Only the file's settings are expanded, before the item's values are added, which are used exactly as stored.
	connections.ExpandEnvVarPlaceholders()
	settings, err := fillFromExternalVault(ctx, list.Index(0).Addr(), link, c.fetcher())
	if err != nil {
		return nil, err
	}
	c.previews().remember(previewKey(ref, list.Index(0).Type()), settings)

	env := *c.SelectedEnvironment
	env.Connections = connections
	return &Config{
		DefaultEnvironmentName:  c.SelectedEnvironmentName,
		SelectedEnvironmentName: c.SelectedEnvironmentName,
		SelectedEnvironment:     &env,
		Environments:            map[string]Environment{c.SelectedEnvironmentName: env},
	}, nil
}

// ConnectionsFor returns the connections to read the named one from: the selected environment's, or for a
// connection that reads from a vault, a set holding only that connection with its vault item applied.
func (c *Config) ConnectionsFor(ctx context.Context, name string) (*Connections, error) {
	if !c.UsesExternalVault(name) {
		return c.SelectedEnvironment.Connections, nil
	}
	resolved, err := c.ExternalVaultConnection(ctx, name)
	if err != nil {
		return nil, err
	}
	return resolved.SelectedEnvironment.Connections, nil
}

func (c *Config) fetcher() secretItemFetcher {
	if c.vaultFetcher != nil {
		return c.vaultFetcher
	}
	return defaultExternalVaultFetcher
}

// ExpandEnvVarPlaceholders replaces ${VAR} in the connections' text settings, using an empty value for unset variables.
func (c *Connections) ExpandEnvVarPlaceholders() {
	value := reflect.ValueOf(c).Elem()
	for i := range value.NumField() {
		list := value.Field(i)
		if !value.Type().Field(i).IsExported() || list.Kind() != reflect.Slice {
			continue
		}
		for j := range list.Len() {
			if conn := list.Index(j); conn.Kind() == reflect.Struct {
				expandEnvVarPlaceholders(conn)
			}
		}
	}
}

func expandEnvVarPlaceholders(conn reflect.Value) {
	for i := range conn.NumField() {
		field := conn.Field(i)
		if field.Kind() != reflect.String || !field.CanSet() {
			continue
		}
		strValue := strings.TrimSpace(field.String())
		matches := configEnvVarRegex.FindStringSubmatch(strValue)
		for len(matches) > 0 {
			strValue = strings.Replace(strValue, matches[0], os.Getenv(matches[1]), 1)
			field.SetString(strValue)
			matches = configEnvVarRegex.FindStringSubmatch(strValue)
		}
	}
}

// fillFromExternalVault sets the vault item's values on target, a pointer to the connection, and returns them.
func fillFromExternalVault(ctx context.Context, target reflect.Value, ref externalVaultLink, fetcher secretItemFetcher) (map[string]string, error) {
	structType := target.Elem().Type()

	fields, err := fetcher.FetchItem(ctx, ref.ref)
	if err != nil {
		return nil, fmt.Errorf("%s: failed to read %s: %w", ref.where(), ref.ref.uri, err)
	}

	settings, err := vaultItemSettings(structType, fields)
	if err != nil {
		return nil, fmt.Errorf("%s: %s: %w", ref.where(), ref.ref.uri, err)
	}

	keys := make([]string, 0, len(settings))
	for key := range settings {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	mapping := &yaml.Node{Kind: yaml.MappingNode}
	for _, key := range keys {
		if field, ok := yamlFieldValue(target.Elem(), key); ok && !field.IsZero() {
			return nil, fmt.Errorf("%s: '%s' is set both in the config file and in %s, remove it from one of them", ref.where(), key, ref.ref.uri)
		}
		if isLocalPath(ref.connType, key) {
			return nil, fmt.Errorf("%s: '%s' can't be read from %s because it is a path on this machine; keep it in the config file", ref.where(), key, ref.ref.uri)
		}

		fieldType, _ := yamlFieldType(structType, key)
		value, err := scalarNodeForType(settings[key], dereferenceType(fieldType))
		if err != nil {
			return nil, fmt.Errorf("%s: field '%s' in %s is not a valid %s", ref.where(), key, ref.ref.uri, dereferenceType(fieldType).Kind())
		}
		mapping.Content = append(mapping.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, value)
	}

	if err := mapping.Decode(target.Interface()); err != nil {
		return nil, fmt.Errorf("%s: could not apply the fields from %s", ref.where(), ref.ref.uri)
	}
	return settings, nil
}

// localPathSettings are paths on this machine: files Bruin opens or uploads and folders it writes to. An item can
// set anything about the connection, but not make Bruin read or write files on the machine that reads it, and a path
// wouldn't exist on another machine anyway; key files travel as attachments instead.
var localPathSettings = map[string]bool{
	"service_account_file": true,
	"private_key_path":     true,
	"key_path":             true,
	"cert_path":            true,
	"ssl_ca_path":          true,
	"ssl_cert_path":        true,
	"ssl_key_path":         true,
	"ca_bundle":            true,
	"trace_file":           true,
	"wallet":               true,
	"temp_directory":       true,
	"table_location":       true,
	"table_path":           true,
}

// localPathConnections are the connection types whose "path" is a local file; for others it is remote.
var localPathConnections = map[string]bool{"duckdb": true, "sqlite": true, "csv": true}

func isLocalPath(connType, key string) bool {
	return localPathSettings[key] || (key == "path" && localPathConnections[connType])
}

// labelAliases maps labels of 1Password's built-in item types to Bruin setting names.
var labelAliases = map[string]string{
	"server":   "host",
	"hostname": "host",
}

// vaultItemSettings matches an item's field labels to the connection's settings, ignoring case, spaces and
// dashes, so items made by hand or from 1Password's own templates work too. Labels that match nothing are ignored.
func vaultItemSettings(structType reflect.Type, fields map[string]string) (map[string]string, error) {
	labels := make([]string, 0, len(fields))
	for label := range fields {
		labels = append(labels, label)
	}
	sort.Strings(labels)

	settings := map[string]string{}
	matchedLabel := map[string]string{}
	for _, label := range labels {
		key := settingKeyForLabel(structType, label)
		if key == "" {
			continue
		}
		if previous, ok := matchedLabel[key]; ok {
			return nil, fmt.Errorf("%s and %s both set '%s', keep only one of them", describeLabel(previous), describeLabel(label), key)
		}
		matchedLabel[key] = label
		settings[key] = fields[label]
	}
	return settings, nil
}

func normalizeLabel(label string) string {
	return strings.NewReplacer(" ", "_", "-", "_").Replace(strings.ToLower(strings.TrimSpace(label)))
}

func settingKeyForLabel(structType reflect.Type, label string) string {
	key := normalizeLabel(label)
	if file, isAttachment := strings.CutPrefix(label, attachmentPrefix); isAttachment {
		key = attachmentSetting(structType, file)
	} else if alias, ok := labelAliases[key]; ok {
		if _, isSetting := yamlFieldType(structType, key); !isSetting {
			key = alias
		}
	}

	fieldType, ok := yamlFieldType(structType, key)
	if !ok || key == "name" || key == externalVaultKey || !isYAMLScalarKind(dereferenceType(fieldType).Kind()) {
		return ""
	}
	return key
}

// attachmentPrefix marks, among an item's fields, the contents of the attachment that the field after it names.
const attachmentPrefix = "attachment:"

func describeLabel(label string) string {
	if field, ok := strings.CutPrefix(label, attachmentPrefix); ok {
		return fmt.Sprintf("the file named by '%s'", field)
	}
	return fmt.Sprintf("the field '%s'", label)
}

// attachmentSetting is the setting of structType that a key file named by field sets: the setting for the key's
// contents, such as service_account_json for service_account_file. Where the type has none, it is field's own setting,
// which then is refused like any path.
func attachmentSetting(structType reflect.Type, field string) string {
	key := normalizeLabel(field)
	if contents := keyContentsSetting(structType, key); contents != "" {
		return contents
	}
	return key
}

// keyContentsSetting is the setting of structType that holds the contents of the key file whose path key names, such
// as service_account_json for service_account_file, or "" when key isn't such a path for that type.
func keyContentsSetting(structType reflect.Type, key string) string {
	base, isFile := strings.CutSuffix(key, "_file")
	if !isFile {
		base, isFile = strings.CutSuffix(key, "_path")
	}
	if !isFile {
		return ""
	}
	if _, ok := yamlFieldType(structType, key); !ok {
		return ""
	}
	for _, contents := range []string{base + "_json", base} {
		if _, ok := yamlFieldType(structType, contents); ok {
			return contents
		}
	}
	return ""
}

// isKeyFileSetting reports whether key names a key file in some connection type that also has a setting for the key's
// contents, so a field with that label may name one of the item's attachments.
func isKeyFileSetting(key string) bool {
	return keyFileSettings()[key]
}

var keyFileSettings = sync.OnceValue(func() map[string]bool {
	keys := map[string]bool{}
	connections := reflect.TypeOf(Connections{})
	for i := range connections.NumField() {
		if list := connections.Field(i).Type; list.Kind() == reflect.Slice {
			addKeyFileSettings(keys, list.Elem(), list.Elem())
		}
	}
	return keys
})

func addKeyFileSettings(keys map[string]bool, conn, part reflect.Type) {
	for i := range part.NumField() {
		field := part.Field(i)
		key, inline := yamlTagName(field)
		if inline && field.Type.Kind() == reflect.Struct {
			addKeyFileSettings(keys, conn, field.Type)
		} else if keyContentsSetting(conn, key) != "" {
			keys[key] = true
		}
	}
}

func connectionsFieldByYAMLKey(connections reflect.Value, key string) (reflect.Value, bool) {
	for i := range connections.NumField() {
		field := connections.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		if name, _ := yamlTagName(field); name == key {
			return connections.Field(i), true
		}
	}
	return reflect.Value{}, false
}

func scalarNodeForType(value string, targetType reflect.Type) (*yaml.Node, error) {
	if targetType.Kind() == reflect.String {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}, nil
	}

	node := &yaml.Node{Kind: yaml.ScalarNode, Value: value}
	if err := node.Decode(reflect.New(targetType).Interface()); err != nil {
		return nil, err
	}

	return node, nil
}

func isYAMLScalarKind(kind reflect.Kind) bool {
	switch kind { //nolint:exhaustive
	case reflect.String, reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}

func yamlFieldValue(conn reflect.Value, key string) (reflect.Value, bool) {
	for i := range conn.NumField() {
		field := conn.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		name, inline := yamlTagName(field)
		if name == key {
			return conn.Field(i), true
		}
		if inline && field.Type.Kind() == reflect.Struct {
			if nested, ok := yamlFieldValue(conn.Field(i), key); ok {
				return nested, true
			}
		}
	}
	return reflect.Value{}, false
}
