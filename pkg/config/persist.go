package config

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

var errConfigFromEnvironment = errors.New("the config was read from BRUIN_CONFIG_FILE_CONTENT, so it can't be saved; change that variable instead")

type connectionKey struct {
	env, connType, name string
}

// configEdits are the edits since loading that saving can't tell apart from the values: which environment a renamed or
// cloned one came from, and which connections were added or replaced and must be written from the config in full.
type configEdits struct {
	envOrigins map[string]string
	rewritten  map[connectionKey]bool
}

func (c *Config) markRewritten(env, connType, name string) {
	if c.edits.rewritten == nil {
		c.edits.rewritten = map[connectionKey]bool{}
	}
	c.edits.rewritten[connectionKey{env, connType, name}] = true
}

// copyEnvironmentEdits records that env was copied from source, following earlier renames and clones back to the file.
func (c *Config) copyEnvironmentEdits(source, env string) {
	if c.edits.envOrigins == nil {
		c.edits.envOrigins = map[string]string{}
	}
	origin, ok := c.edits.envOrigins[source]
	if !ok {
		origin = source
	}
	c.edits.envOrigins[env] = origin
	for key := range c.edits.rewritten {
		if key.env == source {
			c.markRewritten(env, key.connType, key.name)
		}
	}
}

func (c *Config) renameEnvironmentEdits(oldName, newName string) {
	c.copyEnvironmentEdits(oldName, newName)
	delete(c.edits.envOrigins, oldName)
	for key := range c.edits.rewritten {
		if key.env == oldName {
			delete(c.edits.rewritten, key)
		}
	}
}

// keepUnchangedYAML returns current written over raw, the config file's own text, replacing only what differs from
// loaded, the config as it was read. Untouched entries keep their ${VAR} references, relative paths and comments
// instead of being written back as the values they were turned into.
func keepUnchangedYAML(raw, loaded, current []byte, edits configEdits) ([]byte, error) {
	var rawDoc, loadedDoc, currentDoc yaml.Node
	if err := yaml.Unmarshal(raw, &rawDoc); err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(loaded, &loadedDoc); err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(current, &currentDoc); err != nil {
		return nil, err
	}
	if len(rawDoc.Content) == 0 || len(loadedDoc.Content) == 0 || len(currentDoc.Content) == 0 {
		return current, nil
	}

	// Shared text is copied to each place that uses it, so editing one entry can't change or break another.
	root := flattenYAML(rawDoc.Content[0])
	copyEnvironmentOrigins(root, loadedDoc.Content[0], edits.envOrigins)
	merger := yamlMerger{rewritten: edits.rewritten}
	rawDoc.Content[0] = merger.merge(nil, root, loadedDoc.Content[0], currentDoc.Content[0])

	var buf bytes.Buffer
	encoder := yaml.NewEncoder(&buf)
	encoder.SetIndent(yamlIndent(raw))
	if err := encoder.Encode(&rawDoc); err != nil {
		return nil, err
	}
	if err := encoder.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// copyEnvironmentOrigins gives each renamed or cloned environment the file text and loaded values of the one it came
// from, placed right after it.
func copyEnvironmentOrigins(raw, loaded *yaml.Node, origins map[string]string) {
	rawEnvs, loadedEnvs := mappingValue(raw, "environments"), mappingValue(loaded, "environments")
	if rawEnvs == nil || loadedEnvs == nil || rawEnvs.Kind != yaml.MappingNode || loadedEnvs.Kind != yaml.MappingNode {
		return
	}
	// Every source is copied before any destination is replaced, since a destination can also be another one's source.
	type source struct {
		origin      string
		raw, loaded *yaml.Node
	}
	sources := map[string]source{}
	envs := slices.Sorted(maps.Keys(origins))
	for _, env := range envs {
		origin := origins[env]
		rawOrigin, loadedOrigin := mappingValue(rawEnvs, origin), mappingValue(loadedEnvs, origin)
		if env != origin && rawOrigin != nil && loadedOrigin != nil {
			sources[env] = source{origin, copyYAML(rawOrigin), copyYAML(loadedOrigin)}
		}
	}
	for _, env := range envs {
		src, ok := sources[env]
		if !ok {
			continue
		}
		// An environment of that name in the file was deleted before the copy took its place.
		removeKey(rawEnvs, env)
		removeKey(loadedEnvs, env)
		key := yamlKey(env)
		insertAfterKey(rawEnvs, src.origin, key, src.raw)
		loadedEnvs.Content = append(loadedEnvs.Content, key, src.loaded)
	}
}

func removeKey(mapping *yaml.Node, key string) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			mapping.Content = append(mapping.Content[:i], mapping.Content[i+2:]...)
			return
		}
	}
}

// yamlKey is a mapping key; a key named "<<" is quoted so it isn't read back as a merge.
func yamlKey(value string) *yaml.Node {
	key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
	if value == "<<" {
		key.Style = yaml.DoubleQuotedStyle
	}
	return key
}

func insertAfterKey(mapping *yaml.Node, after string, key, value *yaml.Node) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == after {
			rest := append([]*yaml.Node{key, value}, mapping.Content[i+2:]...)
			mapping.Content = append(mapping.Content[:i+2], rest...)
			return
		}
	}
	mapping.Content = append(mapping.Content, key, value)
}

// flattenYAML copies node with every alias and "<<" merge key replaced by a copy of the text it points to.
func flattenYAML(node *yaml.Node) *yaml.Node {
	if node.Kind == yaml.AliasNode {
		return flattenYAML(node.Alias)
	}

	out := *node
	out.Anchor = ""
	out.Content = nil
	if node.Kind != yaml.MappingNode {
		for _, child := range node.Content {
			out.Content = append(out.Content, flattenYAML(child))
		}
		return &out
	}

	seen := map[string]bool{}
	var merged []*yaml.Node
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		// A quoted "<<" is an ordinary key.
		if key.ShortTag() == "!!merge" {
			for value.Kind == yaml.AliasNode {
				value = value.Alias
			}
			if value.Kind == yaml.SequenceNode {
				merged = append(merged, value.Content...)
			} else {
				merged = append(merged, value)
			}
			continue
		}
		seen[key.Value] = true
		out.Content = append(out.Content, flattenYAML(key), flattenYAML(value))
	}
	// A mapping's own keys win over merged ones, and earlier merge sources over later ones.
	for _, source := range merged {
		flat := flattenYAML(source)
		for i := 0; i+1 < len(flat.Content); i += 2 {
			if key := flat.Content[i]; !seen[key.Value] {
				seen[key.Value] = true
				out.Content = append(out.Content, key, flat.Content[i+1])
			}
		}
	}
	return &out
}

type yamlMerger struct {
	rewritten map[connectionKey]bool
}

// merge returns the node to write for current at path, reusing raw wherever current is what was loaded.
func (m yamlMerger) merge(path []string, raw, loaded, current *yaml.Node) *yaml.Node {
	if raw == nil || loaded == nil {
		return current
	}
	if sameYAML(loaded, current) && !m.holdsRewritten(path) {
		return raw
	}

	switch {
	case raw.Kind == yaml.MappingNode && loaded.Kind == yaml.MappingNode && current.Kind == yaml.MappingNode:
		return m.mergeMappings(path, raw, loaded, current)
	case raw.Kind == yaml.SequenceNode && namedItems(loaded) && namedItems(current):
		return m.mergeNamedItems(path, raw, loaded, current)
	default:
		return current
	}
}

// holdsRewritten reports whether the node at path contains a connection added or replaced since loading, which must
// be written from its new settings even if they equal the old ones.
func (m yamlMerger) holdsRewritten(path []string) bool {
	if len(path) > 4 || (len(path) > 0 && path[0] != "environments") || (len(path) > 2 && path[2] != "connections") {
		return false
	}
	for key := range m.rewritten {
		if (len(path) < 2 || key.env == path[1]) && (len(path) < 4 || key.connType == path[3]) {
			return true
		}
	}
	return false
}

func (m yamlMerger) mergeMappings(path []string, raw, loaded, current *yaml.Node) *yaml.Node {
	out := *raw
	out.Content = nil
	own := map[string]bool{}

	for i := 0; i+1 < len(raw.Content); i += 2 {
		key, value := raw.Content[i], raw.Content[i+1]
		own[key.Value] = true
		next := mappingValue(current, key.Value)
		if next == nil {
			// A key the loader doesn't know stays; one it knows was removed.
			if mappingValue(loaded, key.Value) == nil {
				out.Content = append(out.Content, key, value)
			}
			continue
		}
		out.Content = append(out.Content, key, m.merge(append(path, key.Value), value, mappingValue(loaded, key.Value), next))
	}

	for i := 0; i+1 < len(current.Content); i += 2 {
		key, next := current.Content[i], current.Content[i+1]
		if own[key.Value] {
			continue
		}
		// The file didn't set it and it didn't change, like a default the loader filled in.
		if previous := mappingValue(loaded, key.Value); previous != nil && sameYAML(previous, next) {
			continue
		}
		out.Content = append(out.Content, yamlKey(key.Value), next)
	}

	return blockStyleIfFilled(raw, &out)
}

// mergeNamedItems merges a list of connections. Each item in the file is paired with the current item it became:
// first one with the same values, then the next one with the same name in order. A connection added or replaced since
// loading is never paired, so it is written in full.
func (m yamlMerger) mergeNamedItems(path []string, raw, loaded, current *yaml.Node) *yaml.Node {
	loadedByName, currentByName := itemsByName(loaded), itemsByName(current)
	for name, items := range currentByName {
		if len(path) == 4 && m.rewritten[connectionKey{env: path[1], connType: path[3], name: name}] {
			currentByName[name] = items[:len(items)-1]
		}
	}

	rawByName := map[string][]*yaml.Node{}
	for _, item := range raw.Content {
		rawByName[itemName(item)] = append(rawByName[itemName(item)], item)
	}
	partner := map[*yaml.Node]*yaml.Node{}
	paired := map[*yaml.Node]bool{}
	for name, rawItems := range rawByName {
		previous, candidates := loadedByName[name], currentByName[name]
		for _, sameValues := range []bool{true, false} {
			for i, item := range rawItems {
				if partner[item] != nil || i >= len(previous) {
					continue
				}
				for _, next := range candidates {
					if !paired[next] && (!sameValues || sameYAML(previous[i], next)) {
						partner[item], paired[next] = next, true
						break
					}
				}
			}
		}
	}

	out := *raw
	out.Content = nil
	taken := map[string]int{}
	for _, item := range raw.Content {
		name := itemName(item)
		i := taken[name]
		taken[name]++
		next := partner[item]
		if next == nil {
			// An item the loader doesn't know stays; one it knows was removed or replaced.
			if name == "" || i >= len(loadedByName[name]) {
				out.Content = append(out.Content, item)
			}
			continue
		}
		out.Content = append(out.Content, m.merge(path, item, loadedByName[name][i], next))
	}
	for _, next := range current.Content {
		if !paired[next] {
			out.Content = append(out.Content, next)
		}
	}
	return blockStyleIfFilled(raw, &out)
}

func namedItems(seq *yaml.Node) bool {
	if seq == nil || seq.Kind != yaml.SequenceNode {
		return false
	}
	for _, item := range seq.Content {
		if itemName(item) == "" {
			return false
		}
	}
	return true
}

func itemsByName(seq *yaml.Node) map[string][]*yaml.Node {
	items := map[string][]*yaml.Node{}
	for _, item := range seq.Content {
		name := itemName(item)
		items[name] = append(items[name], item)
	}
	return items
}

// itemName is the item's name as the loader sees it, with ${VAR} references expanded.
func itemName(item *yaml.Node) string {
	if item == nil || item.Kind != yaml.MappingNode {
		return ""
	}
	name := mappingValue(item, "name")
	if name == nil || name.Kind != yaml.ScalarNode {
		return ""
	}
	if expanded, ok := expandEnvVarReferences(name.Value); ok {
		return expanded
	}
	return name.Value
}

// blockStyleIfFilled stops a container written as an empty {} or [] from keeping the one-line style once it has entries.
func blockStyleIfFilled(raw, out *yaml.Node) *yaml.Node {
	if len(raw.Content) == 0 && len(out.Content) > 0 {
		out.Style &^= yaml.FlowStyle
	}
	return out
}

func sameYAML(a, b *yaml.Node) bool {
	if a == nil || b == nil {
		return a == b
	}
	first, err := yaml.Marshal(a)
	if err != nil {
		return false
	}
	second, err := yaml.Marshal(b)
	return err == nil && bytes.Equal(first, second)
}

func copyYAML(node *yaml.Node) *yaml.Node {
	copied := *node
	if len(node.Content) > 0 {
		copied.Content = make([]*yaml.Node, len(node.Content))
		for i, child := range node.Content {
			copied.Content[i] = copyYAML(child)
		}
	}
	return &copied
}

// yamlIndent is the indentation the file uses, so saving doesn't re-indent it.
func yamlIndent(raw []byte) int {
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimLeft(line, " ")
		if indent := len(line) - len(trimmed); indent > 0 && trimmed != "" && !strings.HasPrefix(trimmed, "#") {
			if indent >= 2 && indent <= 8 {
				return indent
			}
			break
		}
	}
	return 4
}
