package config

import (
	"encoding/json"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func TestStringPortsAcceptNumbersInSchema(t *testing.T) {
	t.Parallel()
	schema, err := GetConnectionsSchema()
	require.NoError(t, err)
	var document struct {
		Definitions map[string]struct {
			Properties map[string]struct {
				AnyOf []struct {
					Type string `json:"type"`
				} `json:"anyOf"`
			} `json:"properties"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal([]byte(schema), &document))

	for _, name := range []string{"OracleConnection", "DB2Connection"} {
		port := document.Definitions[name].Properties["port"]
		require.Len(t, port.AnyOf, 2, name)
		require.Equal(t, "integer", port.AnyOf[0].Type, name)
		require.Equal(t, "string", port.AnyOf[1].Type, name)
	}
}

func TestNumericPortLoadsIntoStringField(t *testing.T) {
	t.Parallel()
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/.bruin.yml", []byte(`environments:
  default:
    connections:
      oracle:
        - name: ora
          username: u
          password: p
          host: h
          port: 1521
          service_name: s
      db2:
        - name: db
          username: u
          password: p
          host: h
          port: 50000
          database: d
`), 0o600))

	cfg, err := LoadOrCreate(fs, "/.bruin.yml")
	require.NoError(t, err)
	require.Equal(t, "1521", cfg.Environments["default"].Connections.Oracle[0].Port)
	require.Equal(t, "50000", cfg.Environments["default"].Connections.DB2[0].Port)
}
