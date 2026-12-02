package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseOnePasswordPath(t *testing.T) {
	t.Parallel()

	vault, item, err := parseOnePasswordPath("Shared Vault/bruin my pg")
	require.NoError(t, err)
	assert.Equal(t, "Shared Vault", vault)
	assert.Equal(t, "bruin my pg", item)

	for _, path := range []string{"Private", "/item", "Private/", "Private/item/password", "-x/item", "Private/--account=other"} {
		_, _, err := parseOnePasswordPath(path)
		assert.Error(t, err, path)
	}
}
