package config

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// VaultMoveSetting is one setting of a planned move; Reason says why it stays in the config file.
type VaultMoveSetting struct {
	Name   string `json:"name"`
	Secret bool   `json:"secret"`
	Reason string `json:"reason,omitempty"`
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
}

// bruinSettings tell Bruin how to treat a connection and are read before any connection is opened.
var bruinSettings = map[string]bool{
	"max_concurrent_assets": true,
	"use_cloud":             true,
}

const sharedInFile = "it is shared with another part of the file through a YAML anchor"

// PlanVaultMove plans moving a connection's settings, as written in the config file, into a new item named
// <environment>_<connection> in vault, such as op://lessmore_dev. It contacts no vault and changes nothing.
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
	plan.sortSettings(entry, connType, dereferenceType(conn.Type()))
	if len(plan.Moves) == 0 {
		return nil, fmt.Errorf("%s: none of its settings can be moved", link.where())
	}
	return plan, nil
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

	node := doc.Content[0]
	for _, key := range []string{"environments", environment, "connections", connType} {
		if node == nil || node.Kind != yaml.MappingNode {
			return nil, errors.New(sharedInFile + "; give it its own entry before moving it")
		}
		node = mappingValue(node, key)
	}
	if node == nil || node.Kind != yaml.SequenceNode {
		return nil, errors.New(sharedInFile + "; give it its own entry before moving it")
	}
	for _, entry := range node.Content {
		if entry.Kind == yaml.MappingNode && entry.Anchor == "" && itemName(entry) == name {
			return entry, nil
		}
	}
	return nil, errors.New(sharedInFile + "; give it its own entry before moving it")
}

// sortSettings puts each setting written in the entry into Moves or Stays, in file order.
func (p *VaultMovePlan) sortSettings(entry *yaml.Node, connType string, structType reflect.Type) {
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
		setting := VaultMoveSetting{Name: key.Value, Secret: known && field.Tag.Get("sensitive") == "true"}
		switch {
		case !known:
			setting.Reason = "it isn't a setting of " + connType + " connections"
		case value.Kind == yaml.AliasNode || value.Anchor != "":
			setting.Reason = sharedInFile
		case bruinSettings[key.Value]:
			setting.Reason = "Bruin reads it before opening any connection"
		case usesThisMachine(connType, key.Value):
			setting.Reason = "it makes Bruin use a file, folder or login on this machine"
		case securitySettings[key.Value]:
			setting.Reason = "it controls how the connection is secured"
		case value.Kind != yaml.ScalarNode || !isYAMLScalarKind(dereferenceType(field.Type).Kind()):
			setting.Reason = "only single values can be read from an item"
		case configEnvVarRegex.MatchString(value.Value):
			setting.Reason = "it reads an environment variable, and values in an item are used as they are"
		}
		if setting.Reason == "" {
			p.Moves = append(p.Moves, setting)
		} else {
			p.Stays = append(p.Stays, setting)
		}
	}

	flat := flattenYAML(entry)
	for i := 0; i+1 < len(flat.Content); i += 2 {
		if key := flat.Content[i].Value; !own[key] {
			field, known := yamlStructField(structType, key)
			p.Stays = append(p.Stays, VaultMoveSetting{Name: key, Secret: known && field.Tag.Get("sensitive") == "true", Reason: sharedInFile})
		}
	}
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
