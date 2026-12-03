package path

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

const osWindows = "windows"

func TestWriteSecretFileCreatesOwnerOnlyFile(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("file modes are not meaningful on Windows")
	}

	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, WriteSecretFile(afero.NewOsFs(), path, []byte("secret\n")))

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestWriteSecretFileKeepsExistingMode(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("file modes are not meaningful on Windows")
	}

	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte("old\n"), 0o640))
	require.NoError(t, os.Chmod(path, 0o640))

	require.NoError(t, WriteSecretFile(afero.NewOsFs(), path, []byte("new\n")))

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "new\n", string(content))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())
}

func TestWriteSecretYamlCreatesOwnerOnlyFile(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("file modes are not meaningful on Windows")
	}

	path := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, WriteSecretYaml(afero.NewOsFs(), path, map[string]string{"password": "hunter2"}))

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestWriteYamlKeepsCommittableMode(t *testing.T) {
	t.Parallel()

	// MemMapFs records the requested mode without applying the process umask.
	fs := afero.NewMemMapFs()
	require.NoError(t, WriteYaml(fs, "pipeline.yml", map[string]string{"name": "p"}))

	info, err := fs.Stat("pipeline.yml")
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
}

func TestWriteSecretFileKeepsTheModeAndLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("file modes are not meaningful on Windows")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, ".bruin.yml")
	require.NoError(t, os.WriteFile(path, []byte("old\n"), 0o640))
	require.NoError(t, WriteSecretFile(afero.NewOsFs(), path, []byte("new\n")))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

// failingWrites lets files be created but fails every write, like a full disk.
type failingWrites struct{ afero.Fs }

//nolint:ireturn // it implements afero.Fs.
func (f failingWrites) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	file, err := f.Fs.OpenFile(name, flag, perm)
	return failingFile{file}, err
}

type failingFile struct{ afero.File }

func (failingFile) Write([]byte) (int, error) { return 0, errors.New("no space left on device") }

func TestWriteSecretFileLeavesTheOriginalWhenWritingFails(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte("original\n"), 0o600))

	err := WriteSecretFile(failingWrites{fs}, "/project/.bruin.yml", []byte("new\n"))
	require.ErrorContains(t, err, "no space left on device")

	got, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.Equal(t, "original\n", string(got))
	entries, err := afero.ReadDir(fs, "/project")
	require.NoError(t, err)
	require.Len(t, entries, 1, "the temporary file is removed")
}

func TestWriteSecretFileWritesThroughASymlink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("creating symlinks needs extra rights on Windows")
	}

	shared := filepath.Join(t.TempDir(), "shared.yml")
	require.NoError(t, os.WriteFile(shared, []byte("old\n"), 0o600))
	project := t.TempDir()
	link := filepath.Join(project, ".bruin.yml")
	require.NoError(t, os.Symlink(shared, link))

	require.NoError(t, WriteSecretFile(afero.NewOsFs(), link, []byte("new\n")))

	info, err := os.Lstat(link)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink, "the link is still a link")
	got, err := os.ReadFile(shared)
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got))
	entries, err := os.ReadDir(project)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

// noNewFiles refuses to create files, like a folder the user can't write to.
type noNewFiles struct{ afero.Fs }

//nolint:ireturn // it implements afero.Fs.
func (f noNewFiles) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	if flag&os.O_EXCL != 0 {
		return nil, os.ErrPermission
	}
	return f.Fs.OpenFile(name, flag, perm)
}

func TestWriteSecretFileRewritesInPlaceWhenTheFolderTakesNoNewFile(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte("original\n"), 0o600))
	require.NoError(t, WriteSecretFile(noNewFiles{fs}, "/project/.bruin.yml", []byte("new\n")))

	got, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got))
}

func TestWriteSecretFileCreatesTheTargetOfADanglingSymlink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("creating symlinks needs extra rights on Windows")
	}

	shared := filepath.Join(t.TempDir(), "shared.yml")
	link := filepath.Join(t.TempDir(), ".bruin.yml")
	require.NoError(t, os.Symlink(shared, link))

	require.NoError(t, WriteSecretFile(afero.NewOsFs(), link, []byte("new\n")))

	info, err := os.Lstat(link)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink, "the link is still a link")
	got, err := os.ReadFile(shared)
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got))
}

func TestWriteSecretFileRefusesASymlinkLoop(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("creating symlinks needs extra rights on Windows")
	}

	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	require.NoError(t, os.Symlink(b, a))
	require.NoError(t, os.Symlink(a, b))

	require.ErrorContains(t, WriteSecretFile(afero.NewOsFs(), a, []byte("new\n")), "too many symlinks")
	info, err := os.Lstat(a)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
}

// diskFull is a full disk: no new file can be created, and an existing file opens but can't be written.
type diskFull struct{ afero.Fs }

//nolint:ireturn // it implements afero.Fs.
func (f diskFull) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	if flag&os.O_EXCL != 0 {
		return nil, errors.New("no space left on device")
	}
	file, err := f.Fs.OpenFile(name, flag, perm)
	return failingFile{file}, err
}

func TestWriteSecretFileLeavesTheOriginalWhenNoFileCanBeCreated(t *testing.T) {
	t.Parallel()

	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "/project/.bruin.yml", []byte("original\n"), 0o600))

	require.ErrorContains(t, WriteSecretFile(diskFull{fs}, "/project/.bruin.yml", []byte("new\n")), "no space left on device")
	got, err := afero.ReadFile(fs, "/project/.bruin.yml")
	require.NoError(t, err)
	require.Equal(t, "original\n", string(got))
}

func TestWriteSecretFileFollowsARelativeLinkFromTheRealFolder(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == osWindows {
		t.Skip("creating symlinks needs extra rights on Windows")
	}

	base := t.TempDir()
	project := filepath.Join(base, "srv", "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(base, "work"), 0o755))
	require.NoError(t, os.Symlink(project, filepath.Join(base, "work", "current")))
	require.NoError(t, os.WriteFile(filepath.Join(base, "srv", "shared.yml"), []byte("old\n"), 0o600))
	require.NoError(t, os.Symlink("../shared.yml", filepath.Join(project, ".bruin.yml")))

	path := filepath.Join(base, "work", "current", ".bruin.yml")
	read, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "old\n", string(read))

	require.NoError(t, WriteSecretFile(afero.NewOsFs(), path, []byte("new\n")))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got), "the file that is read is the one that was saved")
	require.NoFileExists(t, filepath.Join(base, "work", "shared.yml"))
}
