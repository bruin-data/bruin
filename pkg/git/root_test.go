package git

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bruin-data/bruin/pkg/path"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRepo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		path    string
		want    *Repo
		wantErr bool
	}{
		{
			name:    "no repo exists",
			path:    "/",
			wantErr: true,
		},
		{
			name: "can find its own repo root",
			path: ".",
			want: &Repo{
				Path: path.AbsPathForTests(t, "../../."),
			},
		},
		{
			name: "can find its own repo root even if a file is given",
			path: "./root_test.go",
			want: &Repo{
				Path: path.AbsPathForTests(t, "../../."),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := FindRepoFromPath(tt.path)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestFindRepoFromPathPrefersClosestRepo(t *testing.T) {
	t.Parallel()

	outer := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(outer, ".git"), 0o755))

	nested := filepath.Join(outer, "vendor", "nested")
	require.NoError(t, os.MkdirAll(filepath.Join(nested, ".git"), 0o755))

	// submodules and worktrees have a .git file instead of a directory
	submodule := filepath.Join(outer, "vendor", "submodule")
	require.NoError(t, os.MkdirAll(submodule, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(submodule, ".git"), []byte("gitdir: ../../.git/modules/submodule\n"), 0o600))

	// The outer repository is looked up first and last: earlier lookups must not affect later ones.
	for _, tt := range []struct{ path, want string }{
		{path: outer, want: outer},
		{path: nested, want: nested},
		{path: filepath.Join(nested, "pipeline", "assets"), want: nested},
		{path: submodule, want: submodule},
		{path: filepath.Join(submodule, "pipeline", "assets"), want: submodule},
		{path: filepath.Join(outer, "pipeline", "assets"), want: outer},
	} {
		repo, err := FindRepoFromPath(tt.path)
		require.NoError(t, err)
		assert.Equal(t, tt.want, repo.Path, "path: %s", tt.path)
	}
}

// setupTempGitRepo creates a temporary git repository with a main branch and an initial commit.
func setupTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()

	cmds := [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.name", "test"},
		{"git", "config", "user.email", "test@test.com"},
	}
	for _, args := range cmds {
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Dir = dir
		require.NoError(t, cmd.Run(), "failed to run: %v", args)
	}

	// Create a file and commit it
	require.NoError(t, os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello"), 0o644))
	addCmd := exec.Command("git", "add", "-A")
	addCmd.Dir = dir
	require.NoError(t, addCmd.Run())

	commitCmd := exec.Command("git", "commit", "-m", "initial commit")
	commitCmd.Dir = dir
	require.NoError(t, commitCmd.Run())

	return dir
}

func TestDefaultBranch(t *testing.T) {
	t.Parallel()

	t.Run("detects default branch from temp repo", func(t *testing.T) {
		t.Parallel()
		repoDir := setupTempGitRepo(t)
		branch, err := DefaultBranch(repoDir)
		require.NoError(t, err)
		assert.Equal(t, "main", branch)
	})

	t.Run("returns error for non-repo path", func(t *testing.T) {
		t.Parallel()
		_, err := DefaultBranch("/tmp")
		require.Error(t, err)
	})
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v: %s", args, out)
}

func TestDefaultBranchFromOrigin(t *testing.T) {
	t.Parallel()

	fullClone := func(t *testing.T, origin, repo string) {
		runGit(t, origin, "clone", origin, repo)
		runGit(t, repo, "checkout", "feature")
	}
	featureClone := func(t *testing.T, origin, repo string) {
		runGit(t, origin, "clone", "--branch", "feature", origin, repo)
	}
	// like actions/checkout with fetch-depth: 0, there is no origin/HEAD and no local branch
	ciCheckout := func(t *testing.T, origin, repo string) {
		runGit(t, origin, "init", "-b", "feature", repo)
		runGit(t, repo, "remote", "add", "origin", origin)
		runGit(t, repo, "-c", "remote.origin.followRemoteHEAD=never", "fetch", "origin")
		runGit(t, repo, "checkout", "--detach", "origin/feature")
	}

	tests := []struct {
		name          string
		defaultBranch string
		clone         func(t *testing.T, origin, repo string)
		want          string
	}{
		{name: "local copy exists", defaultBranch: "main", clone: fullClone, want: "main"},
		{name: "local copy exists, name has a slash", defaultBranch: "release/next", clone: fullClone, want: "release/next"},
		{name: "local copy exists, name has an option after a slash", defaultBranch: "release/--output=probe", clone: fullClone, want: "release/--output=probe"},
		{name: "cloned with --branch feature", defaultBranch: "main", clone: featureClone, want: "origin/main"},
		{name: "CI checkout, main", defaultBranch: "main", clone: ciCheckout, want: "origin/main"},
		{name: "CI checkout, master", defaultBranch: "master", clone: ciCheckout, want: "origin/master"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			origin := setupTempGitRepo(t)
			runGit(t, origin, "branch", "-m", "main", tt.defaultBranch)
			runGit(t, origin, "checkout", "-b", "feature")
			require.NoError(t, os.WriteFile(filepath.Join(origin, "new.txt"), []byte("new"), 0o644))
			runGit(t, origin, "add", "-A")
			runGit(t, origin, "commit", "-m", "add new file")
			runGit(t, origin, "checkout", tt.defaultBranch)

			repo := filepath.Join(t.TempDir(), "repo")
			tt.clone(t, origin, repo)

			branch, err := DefaultBranch(repo)
			require.NoError(t, err)
			assert.Equal(t, tt.want, branch)

			files, err := ChangedFilesFromBase(repo, branch)
			require.NoError(t, err)
			assert.Equal(t, []string{"new.txt"}, files)
		})
	}
}

func TestChangedFilesFromBase(t *testing.T) {
	t.Parallel()

	t.Run("returns changed files on feature branch", func(t *testing.T) {
		t.Parallel()
		repoDir := setupTempGitRepo(t)

		// Create a feature branch and modify a file
		checkoutCmd := exec.Command("git", "checkout", "-b", "feature")
		checkoutCmd.Dir = repoDir
		require.NoError(t, checkoutCmd.Run())

		require.NoError(t, os.WriteFile(filepath.Join(repoDir, "new.txt"), []byte("new"), 0o644))
		addCmd := exec.Command("git", "add", "-A")
		addCmd.Dir = repoDir
		require.NoError(t, addCmd.Run())

		commitCmd := exec.Command("git", "commit", "-m", "add new file")
		commitCmd.Dir = repoDir
		require.NoError(t, commitCmd.Run())

		files, err := ChangedFilesFromBase(repoDir, "main")
		require.NoError(t, err)
		assert.Equal(t, []string{"new.txt"}, files)
	})

	t.Run("returns non-ASCII file names unquoted", func(t *testing.T) {
		t.Parallel()
		repoDir := setupTempGitRepo(t)

		// core.quotePath is on by default, set it here so a global config does not change the test.
		for _, args := range [][]string{
			{"git", "config", "core.quotePath", "true"},
			{"git", "checkout", "-b", "feature"},
		} {
			cmd := exec.Command(args[0], args[1:]...)
			cmd.Dir = repoDir
			require.NoError(t, cmd.Run(), "failed to run: %v", args)
		}

		names := []string{"müşteri.sql"}
		if runtime.GOOS != "windows" { // Windows does not allow quotes in file names
			names = append(names, `say "hi".sql`)
		}

		require.NoError(t, os.MkdirAll(filepath.Join(repoDir, "assets"), 0o755))
		want := make([]string, 0, len(names))
		for _, name := range names {
			require.NoError(t, os.WriteFile(filepath.Join(repoDir, "assets", name), []byte("select 1"), 0o644))
			want = append(want, "assets/"+name)
		}
		for _, args := range [][]string{
			{"git", "add", "-A"},
			{"git", "commit", "-m", "add assets"},
		} {
			cmd := exec.Command(args[0], args[1:]...)
			cmd.Dir = repoDir
			require.NoError(t, cmd.Run(), "failed to run: %v", args)
		}

		files, err := ChangedFilesFromBase(repoDir, "main")
		require.NoError(t, err)
		assert.ElementsMatch(t, want, files)
	})

	t.Run("does not pass the base branch to git as an option", func(t *testing.T) {
		t.Parallel()
		repoDir := setupTempGitRepo(t)
		// git would write its output to "probe/x...HEAD" if it parsed the branch as an option
		outputDir := filepath.Join(repoDir, "probe")
		require.NoError(t, os.Mkdir(outputDir, 0o755))
		runGit(t, repoDir, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/--output=probe/x")

		branch, err := DefaultBranch(repoDir)
		require.NoError(t, err)
		require.Equal(t, "--output=probe/x", branch)

		_, err = ChangedFilesFromBase(repoDir, branch)
		require.ErrorContains(t, err, "invalid base branch")

		entries, err := os.ReadDir(outputDir)
		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("returns error for invalid base branch", func(t *testing.T) {
		t.Parallel()
		repoDir := setupTempGitRepo(t)
		_, err := ChangedFilesFromBase(repoDir, "nonexistent-branch-xyz-123")
		require.Error(t, err)
	})
}

func BenchmarkFindRepoFromPath(b *testing.B) {
	// Reset the timer to exclude setup time
	b.ResetTimer()

	// Run the benchmark
	for i := 0; i < b.N; i++ {
		_, err := FindRepoFromPath(".")
		if err != nil {
			b.Fatal(err)
		}
	}
}
