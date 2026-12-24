package config

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOracleConnectionSchemaRequiredFields(t *testing.T) {
	t.Parallel()
	schema, err := GetConnectionsSchema()
	require.NoError(t, err)
	var document struct {
		Definitions map[string]struct {
			Required []string `json:"required"`
			AnyOf    []struct {
				Required []string `json:"required"`
			} `json:"anyOf"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal([]byte(schema), &document))

	def := document.Definitions["OracleConnection"]
	require.ElementsMatch(t, []string{"name", "username", "password", "host"}, def.Required)
	require.Len(t, def.AnyOf, 2)
	require.Equal(t, []string{"service_name"}, def.AnyOf[0].Required)
	require.Equal(t, []string{"sid"}, def.AnyOf[1].Required)
}
