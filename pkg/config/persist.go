package config

import (
	"bytes"
	"errors"
	"strings"

	"gopkg.in/yaml.v3"
)

// keepUnchangedYAML returns current written over raw, the config file's own text, replacing only what differs from
// loaded, the config as it was read. Untouched entries keep their ${VAR} references, relative paths and comments
// instead of being written back as the values they were turned into.
func keepUnchangedYAML(raw, loaded, current []byte) ([]byte, error) {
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
	rawDoc.Content[0], _ = mergeYAML(root, loadedDoc.Content[0], currentDoc.Content[0])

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
		if key.Value == "<<" {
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

// mergeYAML returns the node to write for current, reusing raw wherever current is what was loaded, and how many
// values had to come from current.
func mergeYAML(raw, loaded, current *yaml.Node) (*yaml.Node, int) {
	if raw == nil || loaded == nil {
		return current, countScalars(current)
	}
	if sameYAML(loaded, current) {
		return raw, 0
	}

	switch {
	case raw.Kind == yaml.MappingNode && loaded.Kind == yaml.MappingNode && current.Kind == yaml.MappingNode:
		return mergeMappings(raw, loaded, current)
	case raw.Kind == yaml.SequenceNode && namedItems(loaded) && namedItems(current):
		return mergeNamedItems(raw, loaded, current)
	default:
		return current, countScalars(current)
	}
}

func mergeMappings(raw, loaded, current *yaml.Node) (*yaml.Node, int) {
	out := *raw
	out.Content = nil
	fresh := 0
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
		merged, f := mergeYAML(value, mappingValue(loaded, key.Value), next)
		fresh += f
		out.Content = append(out.Content, key, merged)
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
		merged, f := mergeFromSibling(raw, loaded, next)
		fresh += f
		out.Content = append(out.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key.Value}, merged)
	}

	return blockStyleIfFilled(raw, &out), fresh
}

// mergeFromSibling builds a new entry, such as a renamed or cloned environment, from the sibling it shares most with.
func mergeFromSibling(raw, loaded, current *yaml.Node) (*yaml.Node, int) {
	best, bestFresh := current, countScalars(current)
	if current.Kind != yaml.MappingNode {
		return best, bestFresh
	}
	for i := 0; i+1 < len(loaded.Content); i += 2 {
		sibling := mappingValue(raw, loaded.Content[i].Value)
		if sibling == nil {
			continue
		}
		merged, f := mergeYAML(copyYAML(sibling), loaded.Content[i+1], current)
		if f < bestFresh {
			best, bestFresh = merged, f
		}
	}
	return best, bestFresh
}

// mergeNamedItems merges lists of connections, matching items by name, and same-named items in order.
func mergeNamedItems(raw, loaded, current *yaml.Node) (*yaml.Node, int) {
	out := *raw
	out.Content = nil
	fresh := 0
	loadedByName, currentByName := itemsByName(loaded), itemsByName(current)
	taken := map[string]int{}

	for _, item := range raw.Content {
		name := itemName(item)
		occurrence := taken[name]
		taken[name]++
		previous := nth(loadedByName[name], occurrence)
		next := nth(currentByName[name], occurrence)
		if next == nil {
			// An item the loader doesn't know stays; one it knows was removed.
			if previous == nil {
				out.Content = append(out.Content, item)
			}
			continue
		}
		merged, f := mergeYAML(item, previous, next)
		fresh += f
		out.Content = append(out.Content, merged)
	}

	for name, items := range orderedItems(current) {
		for _, next := range items[min(taken[name], len(items)):] {
			out.Content = append(out.Content, next)
			fresh += countScalars(next)
		}
	}
	return blockStyleIfFilled(raw, &out), fresh
}

func nth(items []*yaml.Node, i int) *yaml.Node {
	if i < len(items) {
		return items[i]
	}
	return nil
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

// orderedItems yields a list's items grouped by name, in the order each name first appears.
func orderedItems(seq *yaml.Node) func(yield func(string, []*yaml.Node) bool) {
	return func(yield func(string, []*yaml.Node) bool) {
		byName := itemsByName(seq)
		done := map[string]bool{}
		for _, item := range seq.Content {
			name := itemName(item)
			if done[name] {
				continue
			}
			done[name] = true
			if !yield(name, byName[name]) {
				return
			}
		}
	}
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

func countScalars(node *yaml.Node) int {
	if node == nil {
		return 0
	}
	if node.Kind == yaml.ScalarNode {
		return 1
	}
	count := 0
	for _, child := range node.Content {
		count += countScalars(child)
	}
	return count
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

var errConfigFromEnvironment = errors.New("the config was read from BRUIN_CONFIG_FILE_CONTENT, so it can't be saved; change that variable instead")
