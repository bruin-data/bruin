package config

import (
	"encoding/json"

	"gopkg.in/yaml.v3"
)

const yamlStrTag = "!!str"

// ConnectionsAsWritten returns each environment's connections as saving writes them: text settings keep the config
// file's own text, such as ${VAR} references and relative paths, and key files are not read in. Settings the file
// doesn't hold as text, such as numbers, show their loaded values.
func (c *Config) ConnectionsAsWritten() (map[string]map[string]any, error) {
	current, err := yaml.Marshal(c)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(current, &doc); err != nil {
		return nil, err
	}
	var file *yaml.Node
	var raw yaml.Node
	if c.rawYAML != nil && yaml.Unmarshal(c.rawYAML, &raw) == nil && len(raw.Content) > 0 {
		file = flattenYAML(raw.Content[0])
	}

	written := map[string]map[string]any{}
	for name := range c.Environments {
		conns := map[string]any{}
		if node := nodeAt(doc.Content[0], "environments", name, "connections"); node != nil {
			if fileConns := nodeAt(file, "environments", name, "connections"); fileConns != nil {
				keepFileText(node, fileConns)
			}
			if err := node.Decode(&conns); err != nil {
				return nil, err
			}
		}
		written[name] = conns
	}
	return written, nil
}

// MarshalJSONAsWritten is the config's JSON with each environment's connections as ConnectionsAsWritten returns them.
func (c *Config) MarshalJSONAsWritten() ([]byte, error) {
	written, err := c.ConnectionsAsWritten()
	if err != nil {
		return nil, err
	}
	// Connections are left out here because their JSON reads key files in.
	rest := *c
	rest.Environments = make(map[string]Environment, len(c.Environments))
	for name, env := range c.Environments {
		env.Connections = nil
		rest.Environments[name] = env
	}
	if c.SelectedEnvironment != nil {
		selected := *c.SelectedEnvironment
		selected.Connections = nil
		rest.SelectedEnvironment = &selected
	}
	loaded, err := json.Marshal(&rest)
	if err != nil {
		return nil, err
	}

	var out map[string]any
	if err := json.Unmarshal(loaded, &out); err != nil {
		return nil, err
	}
	if envs, ok := out["environments"].(map[string]any); ok {
		for name, env := range envs {
			if env, ok := env.(map[string]any); ok {
				env["connections"] = written[name]
			}
		}
	}
	if selected, ok := out["selected_environment"].(map[string]any); ok {
		selected["connections"] = written[c.SelectedEnvironmentName]
	}
	return json.Marshal(out)
}

// keepFileText gives current's text settings the file's text. Names stay as loaded, since commands find a connection
// by its name.
func keepFileText(current, file *yaml.Node) {
	switch {
	case current.Kind == yaml.ScalarNode && file.Kind == yaml.ScalarNode:
		if current.ShortTag() == yamlStrTag && file.ShortTag() == yamlStrTag {
			current.Value = file.Value
		}
	case current.Kind == yaml.MappingNode && file.Kind == yaml.MappingNode:
		for i := 0; i+1 < len(current.Content); i += 2 {
			key := current.Content[i].Value
			if fileValue := mappingValue(file, key); fileValue != nil && key != "name" {
				keepFileText(current.Content[i+1], fileValue)
			}
		}
		// A reference to an empty variable loads as an empty setting, which is left out, so it is added back.
		for i := 0; i+1 < len(file.Content); i += 2 {
			key, text := file.Content[i].Value, file.Content[i+1]
			if mappingValue(current, key) == nil && text.Kind == yaml.ScalarNode && text.ShortTag() == yamlStrTag &&
				configEnvVarRegex.MatchString(text.Value) {
				current.Content = append(current.Content, yamlKey(key), &yaml.Node{Kind: yaml.ScalarNode, Tag: yamlStrTag, Value: text.Value})
			}
		}
	case current.Kind == yaml.SequenceNode && file.Kind == yaml.SequenceNode && len(current.Content) == len(file.Content):
		for i, item := range current.Content {
			if itemName(item) == itemName(file.Content[i]) {
				keepFileText(item, file.Content[i])
			}
		}
	}
}

// nodeAt follows keys through nested mappings, returning a mapping or nil.
func nodeAt(node *yaml.Node, keys ...string) *yaml.Node {
	for _, key := range keys {
		if node == nil || node.Kind != yaml.MappingNode {
			return nil
		}
		node = mappingValue(node, key)
	}
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	return node
}
