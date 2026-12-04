package pipeline

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	bruinpath "github.com/bruin-data/bruin/pkg/path"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xeipuuv/gojsonschema"
	"gopkg.in/yaml.v3"
)

func pipelineSchemaValidator(t *testing.T) *gojsonschema.Schema {
	t.Helper()
	raw, err := GetPipelineSchema()
	require.NoError(t, err)
	schema, err := gojsonschema.NewSchema(gojsonschema.NewStringLoader(raw))
	require.NoError(t, err)
	return schema
}

func validatePipelineYAML(t *testing.T, schema *gojsonschema.Schema, content string) []string {
	t.Helper()
	var doc any
	require.NoError(t, yaml.Unmarshal([]byte(content), &doc))
	asJSON, err := json.Marshal(doc)
	require.NoError(t, err)
	result, err := schema.Validate(gojsonschema.NewBytesLoader(asJSON))
	require.NoError(t, err)
	errs := make([]string, 0, len(result.Errors()))
	for _, e := range result.Errors() {
		errs = append(errs, e.String())
	}
	return errs
}

func TestPipelineSchema(t *testing.T) {
	t.Parallel()
	schema := pipelineSchemaValidator(t)

	valid := map[string]string{
		"catchup bool":          "name: p\ncatchup: true",
		"catchup mode":          "name: p\ncatchup: active",
		"cron schedule":         "name: p\nschedule: '0 6 * * *'",
		"name and legacy id":    "name: p\nid: p",
		"notifications":         "name: p\nnotifications:\n  slack:\n    - channel: '#a'\n      failure: false\n  email:\n    - recipients: [a@b.c]",
		"defaults":              "name: p\ndefault:\n  type: bq.sql\n  timeout: 1h30m",
		"variables and variant": "name: p\nvariables:\n  env:\n    type: string\n    default: dev\nvariants:\n  prod:\n    env: prod",
	}
	for name, content := range valid {
		assert.Empty(t, validatePipelineYAML(t, schema, content), name)
	}

	invalid := map[string]string{
		"no name or id":     "schedule: daily",
		"unknown field":     "name: p\nschedul: daily",
		"unknown catchup":   "name: p\ncatchup: sometimes",
		"slack w/o channel": "name: p\nnotifications:\n  slack:\n    - failure: true",
		"runtime field":     "name: p\ncommit: abc",
	}
	for name, content := range invalid {
		assert.NotEmpty(t, validatePipelineYAML(t, schema, content), name)
	}
}

// Every pipeline.yml that passes the CLI's unknown-field check must pass the schema, or editors
// flag a file bruin validate accepts.
func TestPipelineSchemaAcceptsRepoPipelines(t *testing.T) {
	t.Parallel()
	schema := pipelineSchemaValidator(t)

	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Join(filepath.Dir(file), "..", "..")

	checked := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "node_modules" || strings.HasPrefix(d.Name(), ".")) && path != root {
			return filepath.SkipDir
		}
		if d.IsDir() || (d.Name() != "pipeline.yml" && d.Name() != "pipeline.yaml") {
			return nil
		}
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		var strict Pipeline
		if parseErr := bruinpath.ConvertYamlToObjectStrict(content, &strict); parseErr != nil {
			return nil //nolint:nilerr // files the CLI rejects are out of scope
		}
		rel, _ := filepath.Rel(root, path)
		assert.Empty(t, validatePipelineYAML(t, schema, string(content)), rel)
		checked++
		return nil
	})
	require.NoError(t, err)
	assert.Greater(t, checked, 100)
}
