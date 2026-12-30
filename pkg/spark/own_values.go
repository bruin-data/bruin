package spark

import (
	"bytes"
	"strings"
)

// ownValues copies a scanned row's text: over Thrift the driver's strings point into buffers it reuses for the next
// rows, so a kept value would change.
func ownValues(row []interface{}) {
	for i, value := range row {
		switch v := value.(type) {
		case string:
			row[i] = strings.Clone(v)
		case []byte:
			row[i] = bytes.Clone(v)
		}
	}
}
