package taskade

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_GetIngestrURI(t *testing.T) {
	t.Parallel()

	got, err := (&Config{APIKey: "tsk_a+b/c&d"}).GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "taskade://?api_key=tsk_a%2Bb%2Fc%26d", got)

	_, err = (&Config{APIKey: "  "}).GetIngestrURI()
	require.EqualError(t, err, "taskade: api_key must be provided")
}
