package spark

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
)

func TestOwnValuesCopiesText(t *testing.T) {
	t.Parallel()
	text, raw := "r_spt", []byte("raw")
	row := []interface{}{text, raw, int64(1), nil}
	ownValues(row)
	assert.Equal(t, []interface{}{"r_spt", []byte("raw"), int64(1), nil}, row)
	assert.NotSame(t, unsafe.StringData(text), unsafe.StringData(row[0].(string)), "a string keeps its own bytes")
	assert.NotSame(t, &raw[0], &row[1].([]byte)[0], "a []byte keeps its own bytes")
}
