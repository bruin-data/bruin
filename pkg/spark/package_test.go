package spark

import (
	"archive/zip"
	"bytes"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExclude(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		path     string
		isDir    bool
		expected bool
	}{
		{"README.md is excluded", "README.md", false, true},
		{".bruin.yml is excluded", ".bruin.yml", false, true},
		{"pipeline.yml is excluded", "pipeline.yml", false, true},
		{"pipeline.yaml is excluded", "pipeline.yaml", false, true},
		{"nested README.md is excluded", "subdir/README.md", false, true},
		{".venv directory is excluded", ".venv/lib/python", false, true},
		{"venv directory is excluded", "venv/lib/python", false, true},
		{"root logs directory is excluded", "logs/output.log", false, true},
		{".git directory is excluded", ".git/config", false, true},
		{"regular python file is not excluded", "main.py", false, false},
		{"nested python file is not excluded", "src/utils.py", false, false},
		{"regular directory is not excluded", "src/", false, false},
		{".bruin.cloud.yml is excluded", ".bruin.cloud.yml", false, true},
		{".bruin.yaml is excluded", "config/.bruin.yaml", false, true},
		{".env is excluded", ".env", false, true},
		{"nested .env.local is excluded", "pipeline/.env.local", false, true},
		{"pem file is excluded", "certs/server.pem", false, true},
		{"key file is excluded", "tls.KEY", false, true},
		{"id_rsa is excluded", "id_rsa", false, true},
		{"id_ed25519 is excluded", "keys/id_ed25519", false, true},
		{"credentials json is excluded", "gcp-credentials.json", false, true},
		{"aws credentials file is excluded", "credentials", false, true},
		{".netrc is excluded", ".netrc", false, true},
		{".ssh directory is excluded", ".ssh/config", false, true},
		{"nested .aws directory is excluded", "home/.aws/config", false, true},
		{"python credentials module is not excluded", "lib/credentials.py", false, false},
		{"environment python module is not excluded", "environment.py", false, false},
		{"credentials package directory is not excluded", "lib/credentials", true, false},
		{"keys directory is not excluded", "lib/id_rsa_utils", true, false},
		{".ssh directory itself is excluded", ".ssh", true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := Exclude(tt.path, tt.isDir)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestPackageContext(t *testing.T) {
	t.Parallel()

	// Create a mock filesystem
	mockFS := fstest.MapFS{
		"main.py":                     &fstest.MapFile{Data: []byte("print('hello')")},
		"utils/helper.py":             &fstest.MapFile{Data: []byte("def help(): pass")},
		"README.md":                   &fstest.MapFile{Data: []byte("# Readme")},
		".bruin.yml":                  &fstest.MapFile{Data: []byte("config: true")},
		".venv/lib/pkg.py":            &fstest.MapFile{Data: []byte("# should be excluded")},
		".git/config":                 &fstest.MapFile{Data: []byte("# should be excluded")},
		"logs/output.log":             &fstest.MapFile{Data: []byte("# should be excluded")},
		".bruin.cloud.yml":            &fstest.MapFile{Data: []byte("secret")},
		".env":                        &fstest.MapFile{Data: []byte("secret")},
		"assets/.env.production":      &fstest.MapFile{Data: []byte("secret")},
		"sa-credentials.json":         &fstest.MapFile{Data: []byte("secret")},
		"certs/client.pem":            &fstest.MapFile{Data: []byte("secret")},
		"id_rsa":                      &fstest.MapFile{Data: []byte("secret")},
		".ssh/id_ed25519":             &fstest.MapFile{Data: []byte("secret")},
		"lib/credentials/__init__.py": &fstest.MapFile{Data: []byte("")},
		"lib/credentials/loader.py":   &fstest.MapFile{Data: []byte("def load(): pass")},
		"lib/credentials/token.json":  &fstest.MapFile{Data: []byte("secret")},
	}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	err := PackageContext(zw, mockFS)
	require.NoError(t, err)

	err = zw.Close()
	require.NoError(t, err)

	// Read the created zip to verify contents
	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)

	fileNames := make(map[string]bool)
	for _, f := range zr.File {
		fileNames[f.Name] = true
	}

	// Verify included files
	assert.True(t, fileNames["main.py"], "main.py should be included")
	assert.True(t, fileNames["utils/helper.py"], "utils/helper.py should be included")
	assert.True(t, fileNames["utils/__init__.py"], "utils/__init__.py should be auto-created")
	assert.True(t, fileNames["lib/credentials/__init__.py"], "credentials package should be included")
	assert.True(t, fileNames["lib/credentials/loader.py"], "modules in credentials package should be included")
	// Root directory gets __init__.py with path "./__init__.py"
	assert.True(t, fileNames["./__init__.py"] || fileNames["__init__.py"], "__init__.py in root should be auto-created")

	// Verify excluded files
	assert.False(t, fileNames["README.md"], "README.md should be excluded")
	assert.False(t, fileNames[".bruin.yml"], ".bruin.yml should be excluded")
	assert.False(t, fileNames[".venv/lib/pkg.py"], ".venv files should be excluded")
	assert.False(t, fileNames[".git/config"], ".git files should be excluded")
	assert.False(t, fileNames["logs/output.log"], "logs files should be excluded")
	for _, secret := range []string{
		".bruin.cloud.yml",
		".env",
		"assets/.env.production",
		"sa-credentials.json",
		"certs/client.pem",
		"id_rsa",
		".ssh/id_ed25519",
		"lib/credentials/token.json",
	} {
		assert.False(t, fileNames[secret], "%s should be excluded", secret)
	}
}

func TestPackageContextWithEmptyFS(t *testing.T) {
	t.Parallel()

	mockFS := fstest.MapFS{}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	err := PackageContext(zw, mockFS)
	require.NoError(t, err)

	err = zw.Close()
	require.NoError(t, err)
}

func TestPackageContextWalkError(t *testing.T) {
	t.Parallel()

	// Create a filesystem that returns an error
	errFS := &errorFS{err: fs.ErrPermission}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	err := PackageContext(zw, errFS)
	assert.Error(t, err)
}

type errorFS struct {
	err error
}

func (e *errorFS) Open(name string) (fs.File, error) {
	return nil, e.err
}
