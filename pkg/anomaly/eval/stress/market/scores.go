// Package market reads a detector's scores in benchmark series order.
package market

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

func ReadScores(path string, lengths []int) ([][]float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scores := make([][]float64, len(lengths))
	for i, n := range lengths {
		scores[i] = make([]float64, n)
		if err := binary.Read(f, binary.LittleEndian, scores[i]); err != nil {
			return nil, fmt.Errorf("%s series %d: %w", path, i, err)
		}
	}
	if _, err := f.Read(make([]byte, 1)); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing data in %s", path)
	}
	return scores, nil
}
