package starrocks

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuoteValue(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "''", quoteValue(""))
	assert.Equal(t, "'Ada'", quoteValue("Ada"))
	assert.Equal(t, "'O''Hara'", quoteValue("O'Hara"))
	assert.Equal(t, "'C:\\\\tmp\\\\file'", quoteValue(`C:\tmp\file`))
}

func TestReadCSVSkipsByteOrderMark(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "seed.csv")
	require.NoError(t, os.WriteFile(path, []byte("\xef\xbb\xbf\"id\",name\n1,Ada\n"), 0o600))

	header, rows, err := readCSV(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "name"}, header)
	assert.Equal(t, [][]string{{"1", "Ada"}}, rows)
}
