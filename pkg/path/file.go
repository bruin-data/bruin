package path

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"gopkg.in/yaml.v3"
)

type YamlParseError struct {
	msg string
}

func (e *YamlParseError) Error() string {
	return e.msg
}

func ReadYaml(fs afero.Fs, path string, out interface{}) error {
	buf, err := afero.ReadFile(fs, path)
	if err != nil {
		return errors.Wrapf(err, "failed to read file %s", path)
	}

	return ConvertYamlToObject(buf, out)
}

func WriteYaml(fs afero.Fs, path string, content interface{}) error {
	buf, err := yaml.Marshal(content)
	if err != nil {
		return errors.Wrapf(err, "failed to marshal object to yaml")
	}

	err = afero.WriteFile(fs, path, buf, 0o644)
	if err != nil {
		return errors.Wrapf(err, "failed to write YAML file to %s", path)
	}

	return nil
}

// WriteSecretFile writes a file that may hold credentials, such as .bruin.yml. New files are created owner-only (0600);
// an existing file keeps its mode, and a symlink keeps its target. The data goes to a temporary file beside the file,
// which then replaces it in one step, so a failed write never leaves it cut off.
func WriteSecretFile(fs afero.Fs, path string, data []byte) error {
	// A symlinked file, such as a shared config, is replaced where it lives so the link keeps pointing at it.
	if fs.Name() == "OsFs" {
		target, err := linkTarget(path)
		if err != nil {
			return err
		}
		path = target
	}
	mode := os.FileMode(0o600)
	if info, err := fs.Stat(path); err == nil {
		mode = info.Mode().Perm()
	}
	tmp, err := afero.TempFile(fs, filepath.Dir(path), "."+filepath.Base(path)+".*")
	if errors.Is(err, os.ErrPermission) {
		// A folder the user can't add files to may still let the file itself be rewritten.
		return afero.WriteFile(fs, path, data, mode)
	}
	if err != nil {
		return err
	}
	_, err = tmp.Write(data)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = fs.Chmod(tmp.Name(), mode)
	}
	if err == nil {
		err = fs.Rename(tmp.Name(), path)
	}
	if err != nil {
		_ = fs.Remove(tmp.Name())
	}
	return err
}

// linkTarget follows path's symlinks to the file they name, even one that doesn't exist yet.
func linkTarget(path string) (string, error) {
	for range 40 {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			return path, nil //nolint:nilerr // a missing file is the target itself
		}
		target, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(target) {
			// The link's folder is resolved first, so a ".." in the target climbs out of the real folder, as reading does.
			dir, err := filepath.EvalSymlinks(filepath.Dir(path))
			if err != nil {
				return "", err
			}
			target = filepath.Join(dir, target)
		}
		path = target
	}
	return "", errors.Errorf("%s: too many symlinks", path)
}

// WriteSecretYaml is WriteYaml for files that may hold credentials.
func WriteSecretYaml(fs afero.Fs, path string, content interface{}) error {
	buf, err := yaml.Marshal(content)
	if err != nil {
		return errors.Wrapf(err, "failed to marshal object to yaml")
	}

	if err := WriteSecretFile(fs, path, buf); err != nil {
		return errors.Wrapf(err, "failed to write YAML file to %s", path)
	}

	return nil
}

func ConvertYamlToObject(buf []byte, out interface{}) error {
	err := yaml.Unmarshal(buf, out)
	if err != nil {
		return &YamlParseError{msg: err.Error()}
	}

	return nil
}

// ConvertYamlToObjectStrict is like ConvertYamlToObject but rejects unknown YAML fields.
// Use for validation scenarios where unrecognized keys should be flagged.
func ConvertYamlToObjectStrict(buf []byte, out interface{}) error {
	decoder := yaml.NewDecoder(bytes.NewReader(buf))
	decoder.KnownFields(true)
	err := decoder.Decode(out)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil // empty document is valid, same as yaml.Unmarshal behaviour
		}
		return &YamlParseError{msg: err.Error()}
	}

	return nil
}

// ExcludeSubItemsInDirectoryContainingFile cleans up the list to remove sub-paths that are in the same directory as
// the file. The primary usage of this is to remove the sub-paths for the directory that contains `task.yml`.
func ExcludeSubItemsInDirectoryContainingFile(filePaths []string, file string) []string {
	result := make([]string, 0, len(filePaths))
	var targetsToRemove []string

	for _, path := range filePaths {
		if strings.HasSuffix(path, file) {
			targetsToRemove = append(targetsToRemove, filepath.Dir(path))
		}
	}

	for _, path := range filePaths {
		shouldBeIncluded := true
		for _, target := range targetsToRemove {
			if strings.HasPrefix(path, target) && path != filepath.Join(target, file) {
				shouldBeIncluded = false
				break
			}
		}

		if shouldBeIncluded {
			result = append(result, path)
		}
	}

	return result
}

func DirExists(fs afero.Fs, searchDir string) bool {
	res, err := afero.DirExists(fs, searchDir)
	return err == nil && res
}

func FileExists(fs afero.Fs, searchFile string) bool {
	res, err := afero.Exists(fs, searchFile)
	return err == nil && res
}

func AbsPathForTests(t *testing.T, path string) string {
	t.Helper()

	pathFields := strings.Split(path, "/")
	absolutePath, err := filepath.Abs(filepath.Join(pathFields...))
	if err != nil {
		t.Fatalf("failed to get absolute path for %s: %v", path, err)
	}

	return absolutePath
}
