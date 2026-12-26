package cmd

import (
	"bytes"
	"testing"

	"github.com/fatih/color"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskingPrinterHidesDSNCredentials(t *testing.T) {
	t.Parallel()

	p := maskingPrinter{color.New()}
	var buf bytes.Buffer
	_, err := p.Fprintf(&buf, "failed: %s\n", `parse "https://token:dapi-secret@host:443/p?clientSecret=s3cret&schema=default"`)
	require.NoError(t, err)
	assert.NotContains(t, buf.String(), "dapi-secret")
	assert.NotContains(t, buf.String(), "s3cret")
	assert.Contains(t, buf.String(), "clientSecret=****&schema=default")
}
