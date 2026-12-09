package config

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEveryConnectionTypeCanBeAddedAndDeleted(t *testing.T) {
	t.Parallel()

	connectionsType := reflect.TypeOf(Connections{})
	for i := range connectionsType.NumField() {
		field := connectionsType.Field(i)
		if !field.IsExported() || field.Type.Kind() != reflect.Slice {
			continue
		}
		connType, _ := yamlTagName(field)
		t.Run(connType, func(t *testing.T) {
			t.Parallel()

			conns := &Connections{}
			cfg := &Config{Environments: map[string]Environment{"default": {Connections: conns}}}
			stored := func() int { return reflect.ValueOf(conns).Elem().Field(i).Len() }

			require.NoError(t, cfg.AddConnection("default", "conn", connType, map[string]interface{}{}))
			assert.Equal(t, 1, stored())
			require.NoError(t, cfg.DeleteConnection("default", "conn"))
			assert.Equal(t, 0, stored())
		})
	}
}
