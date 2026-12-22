package pipeline

import (
	"encoding/json"

	"github.com/invopop/jsonschema"
)

// GetPipelineSchema returns the JSON schema of a pipeline.yml file.
func GetPipelineSchema() (string, error) {
	// Required fields come only from JSONSchemaExtend: yaml decoding requires nothing.
	r := &jsonschema.Reflector{FieldNameTag: "yaml", RequiredFromJSONSchemaTags: true}
	schema, err := json.Marshal(r.Reflect(&Pipeline{}))
	if err != nil {
		return "", err
	}
	return string(schema), nil
}

func (Pipeline) JSONSchemaExtend(s *jsonschema.Schema) {
	// Read from pipeline.yml but replaced at load time or set by the CLI.
	for _, runtimeOnly := range []string{"assets", "commit", "snapshot", "macros"} {
		s.Properties.Delete(runtimeOnly)
	}
	s.AnyOf = []*jsonschema.Schema{{Required: []string{"name"}}, {Required: []string{"id"}}}
}

func (Schedule) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		AnyOf: []*jsonschema.Schema{
			{Type: "string", Enum: []any{"hourly", "daily", "weekly", "monthly"}},
			{Type: "string"},
		},
		Description: "A preset (hourly, daily, weekly, monthly) or a cron expression such as @yearly or 0 6 * * *.",
	}
}

func (CatchupMode) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		AnyOf: []*jsonschema.Schema{
			{Type: "boolean"},
			{Type: "string", Enum: []any{string(CatchupActive), string(CatchupAll)}},
		},
	}
}

func (DefaultTrueBool) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{Type: "boolean"}
}

// JSONSchema leaves pipeline defaults open; they are decoded with the asset definition, which
// has no schema yet.
func (DefaultValues) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{Type: "object", Description: "Default values applied to every asset in the pipeline."}
}

// JSONSchemaExtend hides Global, which the CLI sets from --push-metadata.
func (MetadataPush) JSONSchemaExtend(s *jsonschema.Schema) {
	s.Properties.Delete("Global")
}

func (SlackNotification) JSONSchemaExtend(s *jsonschema.Schema) {
	s.Required = []string{"channel"}
}
