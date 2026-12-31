package python

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type mockUvInstaller struct {
	mock.Mock
}

func (m *mockUvInstaller) EnsureUvInstalled(ctx context.Context) (string, error) {
	called := m.Called(ctx)
	return called.String(0), called.Error(1)
}

type mockIngestrInstaller struct {
	mock.Mock
}

func (m *mockIngestrInstaller) EnsureIngestrInstalled(ctx context.Context, version string) (string, error) {
	called := m.Called(ctx, version)
	return called.String(0), called.Error(1)
}

type mockCmd struct {
	mock.Mock
}

func (m *mockCmd) Run(ctx context.Context, repo *git.Repo, command *CommandInstance) error {
	args := m.Called(ctx, repo, command)
	return args.Error(0)
}

type fakeConnectionGetter map[string]any

func (f fakeConnectionGetter) GetConnection(name string) any {
	return f[name]
}

type fakeIngestrConnection struct {
	uri string
}

func (f fakeIngestrConnection) GetIngestrURI() (string, error) {
	return f.uri, nil
}

func Test_ingestrEnvVars_DisablesTelemetry(t *testing.T) {
	t.Setenv("BRUIN_HOME", "")

	env, err := ingestrEnvVars(nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"INGESTR_DISABLE_TELEMETRY": "true",
		"PYTHONUNBUFFERED":          "1",
	}, env)
}

func Test_ingestrEnvVars_BruinHome(t *testing.T) {
	home := filepath.Join(t.TempDir(), "bruin home")
	t.Setenv("BRUIN_HOME", home)

	t.Setenv("ADBC_DRIVER_PATH", "")
	env, err := ingestrEnvVars(nil)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(home, "adbc"), env["ADBC_DRIVER_PATH"])

	t.Setenv("ADBC_DRIVER_PATH", "/explicit-drivers")
	env, err = ingestrEnvVars(nil)
	require.NoError(t, err)
	assert.NotContains(t, env, "ADBC_DRIVER_PATH")
}

func Test_ingestrEnvVars_QuackSearchesQuackDriverFirst(t *testing.T) {
	home := filepath.Join(t.TempDir(), "bruin home")
	t.Setenv("BRUIN_HOME", home)
	t.Setenv("ADBC_DRIVER_PATH", "")
	quackDir := filepath.Join(home, "adbc", "quack", "duckdb-"+duck.QuackDriverVersion)
	args := []string{"ingest", "--source-uri", "duckdb:///tmp/a.db", "--dest-uri", "duckdb://:tok@localhost:9494?quack=true"}

	env, err := ingestrEnvVars(args)
	require.NoError(t, err)
	assert.Equal(t, quackDir+string(os.PathListSeparator)+filepath.Join(home, "adbc"), env["ADBC_DRIVER_PATH"])

	t.Setenv("ADBC_DRIVER_PATH", "/explicit-drivers")
	env, err = ingestrEnvVars(args)
	require.NoError(t, err)
	assert.Equal(t, quackDir+string(os.PathListSeparator)+"/explicit-drivers", env["ADBC_DRIVER_PATH"])

	env, err = ingestrEnvVars(args[:3])
	require.NoError(t, err)
	assert.NotContains(t, env, "ADBC_DRIVER_PATH")
}

func Test_uvPythonRunner_RunIngestr_UsesReleasedBinaryAndDisablesTelemetry(t *testing.T) {
	t.Parallel()

	repo := &git.Repo{}
	ctx := WithStreaming(t.Context())
	cmd := new(mockCmd)
	cmd.On("Run", mock.Anything, repo, &CommandInstance{
		Name: "~/.bruin/ingestr/" + IngestrVersionV1 + "/ingestr",
		Args: []string{"ingest"},
		EnvVars: map[string]string{
			"INGESTR_DISABLE_TELEMETRY": "true",
			"PYTHONUNBUFFERED":          "1",
		},
		Managed: true,
	}).Return(nil)

	ingestrInst := new(mockIngestrInstaller)
	ingestrInst.On("EnsureIngestrInstalled", mock.Anything, IngestrVersionV1).
		Return("~/.bruin/ingestr/"+IngestrVersionV1+"/ingestr", nil)

	runner := &UvPythonRunner{
		Cmd:              cmd,
		IngestrInstaller: ingestrInst,
	}

	err := runner.RunIngestr(ctx, []string{"ingest"}, []string{"pyodbc==5.1.0"}, repo)

	require.NoError(t, err)
	cmd.AssertExpectations(t)
	ingestrInst.AssertExpectations(t)
}

func Test_uvPythonRunner_RunIngestr_PropagatesReleaseInstallationFailure(t *testing.T) {
	t.Parallel()

	repo := &git.Repo{}
	cmd := new(mockCmd)
	ingestrInst := new(mockIngestrInstaller)
	ingestrInst.On("EnsureIngestrInstalled", mock.Anything, IngestrVersionV1).
		Return("", assert.AnError)
	runner := &UvPythonRunner{
		Cmd:              cmd,
		IngestrInstaller: ingestrInst,
	}

	err := runner.RunIngestr(t.Context(), []string{"ingest"}, nil, repo)

	require.ErrorIs(t, err, assert.AnError)
	cmd.AssertNotCalled(t, "Run", mock.Anything, mock.Anything, mock.Anything)
	ingestrInst.AssertExpectations(t)
}

func Test_uvPythonRunner_RunIngestr_UsesUvForLegacyRelease(t *testing.T) {
	t.Parallel()

	repo := &git.Repo{}
	ctx := context.WithValue(t.Context(), CtxIngestrVersion, IngestrVersionV0)
	cmd := new(mockCmd)
	cmd.On("Run", mock.Anything, repo, mock.MatchedBy(func(command *CommandInstance) bool {
		return command.Name == "~/.bruin/uv" &&
			containsArg(command.Args, "ingestr@"+IngestrVersionV0) &&
			containsArg(command.Args, "pyodbc==5.1.0")
	})).Return(nil)

	uvInst := new(mockUvInstaller)
	uvInst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)
	ingestrInst := new(mockIngestrInstaller)

	runner := &UvPythonRunner{
		Cmd:              cmd,
		UvInstaller:      uvInst,
		IngestrInstaller: ingestrInst,
	}
	err := runner.RunIngestr(ctx, []string{"ingest"}, []string{"pyodbc==5.1.0"}, repo)

	require.NoError(t, err)
	cmd.AssertExpectations(t)
	uvInst.AssertExpectations(t)
	ingestrInst.AssertNotCalled(t, "EnsureIngestrInstalled", mock.Anything, mock.Anything)
}

func Test_uvPythonRunner_RunWithMaterialization_DisablesTelemetryForIngestrUpload(t *testing.T) {
	t.Parallel()

	repo := &git.Repo{Path: t.TempDir()}
	cmd := new(mockCmd)
	cmd.On("Run", mock.Anything, repo, mock.MatchedBy(func(c *CommandInstance) bool {
		return c.Name == "~/.bruin/uv" &&
			len(c.Args) > 0 &&
			c.Args[0] == "run"
	})).Run(func(args mock.Arguments) {
		command := args.Get(2).(*CommandInstance)
		scriptPath := command.Args[len(command.Args)-1]
		script, err := os.ReadFile(scriptPath)
		require.NoError(t, err)

		arrowPath := extractArrowPathFromScript(t, string(script))
		require.NoError(t, os.WriteFile(arrowPath, []byte("arrow"), 0o600))
	}).Return(nil)

	cmd.On("Run", mock.Anything, repo, mock.MatchedBy(func(c *CommandInstance) bool {
		return c.Name == "~/.bruin/ingestr/"+IngestrVersionV1+"/ingestr" &&
			len(c.Args) > 0 &&
			c.Args[0] == "ingest" &&
			c.EnvVars["INGESTR_DISABLE_TELEMETRY"] == "true" &&
			c.EnvVars["PYTHONUNBUFFERED"] == "1" &&
			containsArg(c.Args, "mmap://")
	})).Return(nil)

	inst := new(mockUvInstaller)
	inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)
	ingestrInst := new(mockIngestrInstaller)
	ingestrInst.On("EnsureIngestrInstalled", mock.Anything, IngestrVersionV1).
		Return("~/.bruin/ingestr/"+IngestrVersionV1+"/ingestr", nil)

	runner := &UvPythonRunner{
		Cmd:              cmd,
		UvInstaller:      inst,
		IngestrInstaller: ingestrInst,
		conn: fakeConnectionGetter{
			"dest": fakeIngestrConnection{uri: "postgres://user:pass@localhost:5432/db"},
		},
	}

	err := runner.Run(t.Context(), &executionContext{
		repo:     repo,
		module:   "path.to.module",
		pipeline: &pipeline.Pipeline{},
		asset: &pipeline.Asset{
			Name:       "public.asset_data",
			Type:       pipeline.AssetTypePython,
			Connection: "dest",
			Materialization: pipeline.Materialization{
				Type: "table",
			},
		},
	})

	require.NoError(t, err)
	cmd.AssertExpectations(t)
	ingestrInst.AssertExpectations(t)
}

func Test_uvPythonRunner_RunWithMaterialization_RejectsIncrementalPredicate(t *testing.T) {
	t.Parallel()

	runner := &UvPythonRunner{}

	err := runner.runWithMaterialization(t.Context(), &executionContext{
		asset: &pipeline.Asset{
			Name:       "public.asset_data",
			Type:       pipeline.AssetTypePython,
			Connection: "dest",
			Materialization: pipeline.Materialization{
				Type:                 "table",
				Strategy:             pipeline.MaterializationStrategyMerge,
				IncrementalPredicate: "target.event_date >= DATE '2026-07-01'",
			},
		},
	}, "")

	require.ErrorContains(t, err, "incremental_predicate is not supported for Python assets")
}

func Test_uvPythonRunner_RunWithMaterialization_PassesTableSettings(t *testing.T) {
	t.Parallel()

	mat := pipeline.Materialization{
		Type: "table", Strategy: pipeline.MaterializationStrategyDeleteInsert,
		IncrementalKey: "day", PartitionBy: "day", ClusterBy: []string{"app", "country"},
	}
	columns := []pipeline.Column{
		{Name: "day"},
		{Name: "app", Type: "varchar(20)", PrimaryKey: true},
		{Name: "installs", Type: "integer", SourceColumn: "n"},
		{Name: "revenue", Type: "numeric"},
		{Name: "untyped"},
	}
	tests := []struct {
		name       string
		parameters pipeline.ParameterMap
		partition  string
		cluster    string
		columns    string
	}{
		{
			name: "materialization values are applied", partition: "day", cluster: "app,country",
			columns: `[["day","text"],["app","text"],["installs","bigint"],["revenue","double"]]`,
		},
		{
			name:       "parameters win",
			parameters: pipeline.ParameterMap{"partition_by": "month", "cluster_by": "country", "enforce_schema": "true"},
			partition:  "month", cluster: "country",
			columns: `[["day","text"],["app","text"],["n","bigint"],["revenue","double"]]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := &git.Repo{Path: "/repo"}
			var script string
			var ingestrArgs []string
			cmd := new(mockCmd)
			cmd.On("Run", mock.Anything, repo, mock.Anything).Run(func(args mock.Arguments) {
				command := args.Get(2).(*CommandInstance)
				if command.Args[0] == "ingest" {
					ingestrArgs = command.Args
					return
				}
				content, err := os.ReadFile(command.Args[len(command.Args)-1])
				require.NoError(t, err)
				script = string(content)
				require.NoError(t, os.WriteFile(extractArrowPathFromScript(t, script), []byte("arrow"), 0o600))
			}).Return(nil)
			inst := new(mockUvInstaller)
			inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)
			ingestrInst := new(mockIngestrInstaller)
			ingestrInst.On("EnsureIngestrInstalled", mock.Anything, IngestrVersionV1).Return("ingestr", nil)
			runner := &UvPythonRunner{
				Cmd: cmd, UvInstaller: inst, IngestrInstaller: ingestrInst,
				conn: fakeConnectionGetter{"dest": fakeIngestrConnection{uri: "postgres://user:pass@localhost:5432/db"}},
			}

			require.NoError(t, runner.Run(t.Context(), &executionContext{
				repo: repo, module: "path.to.module", pipeline: &pipeline.Pipeline{},
				asset: &pipeline.Asset{
					Name: "public.asset_data", Type: pipeline.AssetTypePython, Connection: "dest",
					Materialization: mat, Parameters: tt.parameters, Columns: columns,
				},
			}))

			flags := strings.Join(ingestrArgs, " ")
			assert.Contains(t, flags, "--partition-by "+tt.partition+" ")
			assert.Contains(t, flags, "--cluster-by "+tt.cluster+" ")
			assert.Contains(t, script, "for name, kind in "+tt.columns+"}")
		})
	}
}

func extractArrowPathFromScript(t *testing.T, script string) string {
	t.Helper()

	matches := regexp.MustCompile(`pa\.OSFile\("([^"]+)", 'wb'\)`).FindStringSubmatch(script)
	require.Len(t, matches, 2)
	return strings.ReplaceAll(matches[1], `\\`, `\`)
}

func containsArg(args []string, value string) bool {
	for _, arg := range args {
		if strings.Contains(arg, value) {
			return true
		}
	}
	return false
}

func TestPythonArrowTemplate_UsesNativePolarsIPC(t *testing.T) {
	t.Parallel()

	polarsCheckIndex := strings.Index(PythonArrowTemplate, "if is_polars_dataframe(df):")
	polarsWriteIndex := strings.Index(PythonArrowTemplate, `df.write_ipc("$ARROW_FILE_PATH")`)
	pandasCheckIndex := strings.Index(PythonArrowTemplate, "if is_pandas_dataframe(df):")
	arrowTableIndex := strings.Index(PythonArrowTemplate, "elif isinstance(df, pa.Table):")
	arrowTablesWriterIndex := strings.Index(PythonArrowTemplate, "def write_arrow_tables(tables):")
	pyarrowWriteIndex := strings.Index(PythonArrowTemplate, `with pa.OSFile("$ARROW_FILE_PATH", 'wb') as f:`)

	require.NotEqual(t, -1, polarsCheckIndex)
	require.NotEqual(t, -1, polarsWriteIndex)
	require.NotEqual(t, -1, pandasCheckIndex)
	require.NotEqual(t, -1, arrowTableIndex)
	require.NotEqual(t, -1, arrowTablesWriterIndex)
	require.NotEqual(t, -1, pyarrowWriteIndex)

	assert.Less(t, arrowTablesWriterIndex, polarsCheckIndex)
	assert.Less(t, arrowTablesWriterIndex, pyarrowWriteIndex)
	assert.Less(t, pyarrowWriteIndex, polarsCheckIndex)
	assert.Less(t, polarsCheckIndex, polarsWriteIndex)
	assert.Less(t, polarsWriteIndex, pandasCheckIndex)
	assert.Less(t, pandasCheckIndex, arrowTableIndex)
	assert.Equal(t, 1, strings.Count(PythonArrowTemplate, "df.to_arrow()"), "only an empty polars DataFrame may go through PyArrow")
	assert.Contains(t, PythonArrowTemplate, "write_arrow_tables(rows_to_tables(df))")
}

func TestPythonArrowTemplate_PreservesNoDataAndIterableHandling(t *testing.T) {
	t.Parallel()

	assert.Contains(t, PythonArrowTemplate, "if df is None:")
	assert.Contains(t, PythonArrowTemplate, "if not df:")
	assert.Contains(t, PythonArrowTemplate, "if not leading:")

	// Generators are streamed: each yielded value becomes its own Arrow batch
	// without buffering the whole dataset first.
	assert.Contains(t, PythonArrowTemplate, "def rows_to_tables(items):")
	// Leading rows are buffered until a null-free schema is found, then locked so
	// nullable fields and missing optional keys in later yields conform instead of
	// raising "All yielded pyarrow Tables must have the same schema."
	assert.Contains(t, PythonArrowTemplate, "locked_schema = None")
	assert.Contains(t, PythonArrowTemplate, "pa.types.is_null(field.type)")
	assert.Contains(t, PythonArrowTemplate, "pa.Table.from_pylist(list(rows), schema=locked_schema)")
	// A yielded pa.Table's explicit schema flushes pending rows and locks the
	// schema, so a table next to nullable dict rows agrees in either order.
	assert.Contains(t, PythonArrowTemplate, "pa.Table.from_pylist(pending, schema=item.schema)")
	// The old buffer-everything path must be gone.
	assert.NotContains(t, PythonArrowTemplate, "rows = [first_row, *iterator]")
}

func Test_uvPythonRunner_Run(t *testing.T) {
	t.Parallel()

	type fields struct {
		cmd         cmd
		uvInstaller uvInstaller
	}

	repo := &git.Repo{}

	module := "path.to.module"
	tests := []struct {
		name    string
		fields  func() *fields
		execCtx *executionContext
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "if no dependencies are found the basic CommandInstance should be executed, and error should be propagated",
			fields: func() *fields {
				cmd := new(mockCmd)
				cmd.On("Run", mock.Anything, repo, &CommandInstance{
					Name: "~/.bruin/uv",
					Args: []string{"run", "--no-config", "--no-project", "--python", "3.11", "--module", module},
				}).Return(assert.AnError)

				inst := new(mockUvInstaller)
				inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)

				return &fields{
					cmd:         cmd,
					uvInstaller: inst,
				}
			},
			execCtx: &executionContext{
				repo:            repo,
				module:          module,
				requirementsTxt: "",
				asset: &pipeline.Asset{
					Image: "",
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "requirements should be installed",
			fields: func() *fields {
				cmd := new(mockCmd)
				cmd.On("Run", mock.Anything, repo, &CommandInstance{
					Name: "~/.bruin/uv",
					Args: []string{"run", "--no-config", "--no-project", "--python", "3.11", "--with-requirements", "/path/to/requirements.txt", "--module", module},
				}).Return(assert.AnError)

				inst := new(mockUvInstaller)
				inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)

				return &fields{
					cmd:         cmd,
					uvInstaller: inst,
				}
			},
			execCtx: &executionContext{
				repo:            repo,
				module:          module,
				requirementsTxt: "/path/to/requirements.txt",
				asset: &pipeline.Asset{
					Image: "",
				},
			},
			wantErr: assert.Error,
		},
		{
			name: "different python versions are supported",
			fields: func() *fields {
				cmd := new(mockCmd)
				cmd.On("Run", mock.Anything, repo, &CommandInstance{
					Name: "~/.bruin/uv",
					Args: []string{"run", "--no-config", "--no-project", "--python", "3.13", "--with-requirements", "/path/to/requirements.txt", "--module", module},
				}).Return(assert.AnError)

				inst := new(mockUvInstaller)
				inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)

				return &fields{
					cmd:         cmd,
					uvInstaller: inst,
				}
			},
			execCtx: &executionContext{
				repo:            repo,
				module:          module,
				requirementsTxt: "/path/to/requirements.txt",
				asset: &pipeline.Asset{
					Image: "python:3.13",
				},
			},
			wantErr: assert.Error,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := tt.fields()
			l := &UvPythonRunner{
				Cmd:         f.cmd,
				UvInstaller: f.uvInstaller,
			}
			tt.wantErr(t, l.Run(t.Context(), tt.execCtx))
		})
	}
}

func Test_ingestrPackage_HonorsCtxIngestrVersion(t *testing.T) {
	t.Parallel()

	u := &UvPythonRunner{}

	defaultPkg, _ := u.ingestrPackage(t.Context())
	assert.Equal(t, "ingestr@"+IngestrVersionV1, defaultPkg)

	pinnedCtx := context.WithValue(t.Context(), CtxIngestrVersion, "0.14.2")
	pinnedPkg, isLocal := u.ingestrPackage(pinnedCtx)
	assert.Equal(t, "ingestr@0.14.2", pinnedPkg)
	assert.False(t, isLocal)

	// LocalIngestr (debug-ingestr-src) takes precedence over CtxIngestrVersion.
	localCtx := context.WithValue(pinnedCtx, LocalIngestr, "/local/path/to/ingestr")
	localPkg, isLocal := u.ingestrPackage(localCtx)
	assert.Equal(t, "/local/path/to/ingestr", localPkg)
	assert.True(t, isLocal)
}

func Test_uvIngestrRunCmd_UsesResolvedPackage(t *testing.T) {
	t.Parallel()

	u := &UvPythonRunner{}
	ctx := context.WithValue(t.Context(), CtxIngestrVersion, "0.14.155")

	args := u.uvIngestrRunCmd(ctx, []string{"pyodbc", "duckdb"}, []string{"ingest", "--source-uri", "csv:///tmp/seed.csv"})

	assert.Equal(t, []string{
		"tool",
		"run",
		"--no-config",
		"--prerelease",
		"allow",
		"--python",
		"3.11",
		"--from",
		"ingestr@0.14.155",
		"--with",
		"pyodbc",
		"--with",
		"duckdb",
		"ingestr",
		"ingest",
		"--source-uri",
		"csv:///tmp/seed.csv",
	}, args)
}

func Test_uvIngestrRunCmd_LocalPathForcesReinstall(t *testing.T) {
	t.Parallel()

	u := &UvPythonRunner{}
	ctx := context.WithValue(t.Context(), LocalIngestr, "/local/ingestr")

	args := u.uvIngestrRunCmd(ctx, nil, []string{"ingest"})

	assert.Equal(t, []string{
		"tool",
		"run",
		"--no-config",
		"--prerelease",
		"allow",
		"--python",
		"3.11",
		"--reinstall-package",
		"ingestr",
		"--from",
		"/local/ingestr",
		"ingestr",
		"ingest",
	}, args)
}

func TestResolvePythonVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		requiresPython string
		defaultVersion string
		want           string
		wantErr        bool
	}{
		{
			name:           "empty string returns default",
			requiresPython: "",
			defaultVersion: "3.11",
			want:           "3.11",
		},
		{
			name:           "whitespace only returns default",
			requiresPython: "   ",
			defaultVersion: "3.11",
			want:           "3.11",
		},
		{
			name:           ">=3.13 returns 3.13",
			requiresPython: ">=3.13",
			defaultVersion: "3.11",
			want:           "3.13",
		},
		{
			name:           ">=3.11 returns 3.11",
			requiresPython: ">=3.11",
			defaultVersion: "3.11",
			want:           "3.11",
		},
		{
			name:           ">=3.12,<3.14 returns 3.12",
			requiresPython: ">=3.12,<3.14",
			defaultVersion: "3.11",
			want:           "3.12",
		},
		{
			name:           "==3.12 returns 3.12",
			requiresPython: "==3.12",
			defaultVersion: "3.11",
			want:           "3.12",
		},
		{
			name:           ">3.11 returns 3.12",
			requiresPython: ">3.11",
			defaultVersion: "3.11",
			want:           "3.12",
		},
		{
			name:           "~=3.10 returns 3.10",
			requiresPython: "~=3.10",
			defaultVersion: "3.11",
			want:           "3.10",
		},
		{
			name:           ">=3.8 returns lowest default 3.8",
			requiresPython: ">=3.8",
			defaultVersion: "3.11",
			want:           "3.8",
		},
		{
			name:           ">=3.14 returns 3.14",
			requiresPython: ">=3.14",
			defaultVersion: "3.11",
			want:           "3.14",
		},
		{
			name:           "==3.14 returns 3.14",
			requiresPython: "==3.14",
			defaultVersion: "3.11",
			want:           "3.14",
		},
		{
			name:           "handles spaces in specifier",
			requiresPython: ">= 3.12 , < 3.14",
			defaultVersion: "3.11",
			want:           "3.12",
		},
		{
			name:           "wildcard suffix is handled",
			requiresPython: "==3.12.*",
			defaultVersion: "3.11",
			want:           "3.12",
		},
		{
			name:           "patch version is stripped >=3.13.0",
			requiresPython: ">=3.13.0",
			defaultVersion: "3.11",
			want:           "3.13",
		},
		{
			name:           "patch version is stripped >=3.12.1",
			requiresPython: ">=3.12.1",
			defaultVersion: "3.11",
			want:           "3.12",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ResolvePythonVersion(tt.requiresPython, tt.defaultVersion)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func Test_uvPythonRunner_Run_UsesRequiresPython(t *testing.T) {
	t.Parallel()

	repo := &git.Repo{}
	module := "path.to.module"

	tests := []struct {
		name             string
		image            string
		dependencyConfig *DependencyConfig
		expectedVersion  string
	}{
		{
			name:  "pyproject with requires-python >=3.13 uses 3.13",
			image: "",
			dependencyConfig: &DependencyConfig{
				Type:           DependencyTypePyproject,
				RequiresPython: ">=3.13",
				ProjectRoot:    "/tmp/project",
				PyprojectPath:  "/tmp/project/pyproject.toml",
			},
			expectedVersion: "3.13",
		},
		{
			name:  "explicit image overrides requires-python",
			image: "python:3.12",
			dependencyConfig: &DependencyConfig{
				Type:           DependencyTypePyproject,
				RequiresPython: ">=3.13",
				ProjectRoot:    "/tmp/project",
				PyprojectPath:  "/tmp/project/pyproject.toml",
			},
			expectedVersion: "3.12",
		},
		{
			name:  "no image and no requires-python uses default",
			image: "",
			dependencyConfig: &DependencyConfig{
				Type:          DependencyTypePyproject,
				ProjectRoot:   "/tmp/project",
				PyprojectPath: "/tmp/project/pyproject.toml",
			},
			expectedVersion: "3.11",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd := new(mockCmd)

			// For pyproject-based runs, expect lock then run calls
			projectRepo := &git.Repo{Path: tt.dependencyConfig.ProjectRoot}
			cmd.On("Run", mock.Anything, projectRepo, &CommandInstance{
				Name: "~/.bruin/uv",
				Args: []string{"lock", "--python", tt.expectedVersion},
			}).Return(nil)
			cmd.On("Run", mock.Anything, projectRepo, mock.MatchedBy(func(c *CommandInstance) bool {
				return len(c.Args) > 0 && c.Args[0] == "run" &&
					c.Args[2] == tt.expectedVersion
			})).Return(nil)

			inst := new(mockUvInstaller)
			inst.On("EnsureUvInstalled", mock.Anything).Return("~/.bruin/uv", nil)

			runner := &UvPythonRunner{
				Cmd:         cmd,
				UvInstaller: inst,
			}

			err := runner.Run(t.Context(), &executionContext{
				repo:             repo,
				module:           module,
				dependencyConfig: tt.dependencyConfig,
				asset: &pipeline.Asset{
					Image: tt.image,
				},
			})
			require.NoError(t, err)
			cmd.AssertExpectations(t)
		})
	}
}

func TestTailBuffer(t *testing.T) {
	t.Parallel()
	const omitted = "[earlier ingestr output omitted]\n"
	tests := []struct {
		name   string
		writes []string
		want   string
	}{
		{
			name:   "under the cap is kept as is",
			writes: []string{"one\n", "two\n"},
			want:   "one\ntwo\n",
		},
		{
			name:   "exactly the cap is kept as is",
			writes: []string{"0123456789\n", "abcd\n"},
			want:   "0123456789\nabcd\n",
		},
		{
			name:   "single write of exactly the cap is kept as is",
			writes: []string{"0123456789abcde\n"},
			want:   "0123456789abcde\n",
		},
		{
			name:   "cut mid-line drops the rest of that line",
			writes: []string{"aaaaaaaa\n", "bbbbbbbbbbbb\n"},
			want:   omitted + "bbbbbbbbbbbb\n",
		},
		{
			name:   "cut at a line boundary keeps every line",
			writes: []string{"aaaaa\n", "bbbbbbb\n", "ccccccc\n"},
			want:   omitted + "bbbbbbb\nccccccc\n",
		},
		{
			name:   "cut mid-line with no newline left drops everything",
			writes: []string{"aaaa\n", "bbbbbbbbbbbbbbbbbb"},
			want:   omitted,
		},
		{
			name:   "single oversized write cut mid-line drops the rest of that line",
			writes: []string{"aaaaaaaaaaaaaaaaaaaa\nbbbb\n"},
			want:   omitted + "bbbb\n",
		},
		{
			name:   "single oversized write cut at a line boundary keeps every line",
			writes: []string{"aaaa\nbbbbbbb\nccccccc\n"},
			want:   omitted + "bbbbbbb\nccccccc\n",
		},
		{
			name:   "single oversized write with no newline drops everything",
			writes: []string{"aaaaaaaaaaaaaaaaaaaaaaaa"},
			want:   omitted,
		},
		{
			name:   "single write of exactly the cap after earlier output",
			writes: []string{"old\n", "0123456789abcde\n"},
			want:   omitted + "0123456789abcde\n",
		},
		{
			name:   "line from the other pipe after an unfinished cut line is kept",
			writes: []string{"xxxxxxxxxxxxxxxxxxxxxxxx", "err: failed\n"},
			want:   omitted + "err: failed\n",
		},
		{
			name:   "repeated cuts print the notice once",
			writes: []string{"aaaaaaa\n", "bbbbbbb\n", "ccccccc\n", "ddddddd\n"},
			want:   omitted + "ccccccc\nddddddd\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tb := newTailBuffer(16)
			for _, w := range tt.writes {
				n, err := tb.Write([]byte(w))
				require.NoError(t, err)
				require.Equal(t, len(w), n)
			}
			var out bytes.Buffer
			tb.flushTo(&out)
			assert.Equal(t, tt.want, out.String())
		})
	}
}

func TestWarningLines(t *testing.T) {
	t.Parallel()

	output := ">> loading rows\n>> WARNING: source returned 0 rows\n>> swarm of 10 rows loaded\n>> UserWarning: column dropped\n>> [CSV] Warning: Row 3: skipping row\n"

	assert.Equal(t, []string{
		"WARNING: source returned 0 rows",
		"UserWarning: column dropped",
		"[CSV] Warning: Row 3: skipping row",
	}, warningLines([]byte(output)))
	assert.Empty(t, warningLines([]byte(">> all good\n")))
}

func TestTailBufferKeepsWarningsItDropsFromTheTail(t *testing.T) {
	t.Parallel()
	tb := newTailBuffer(40)
	for _, w := range []string{">> Warning: skipped 3 rows\n", ">> aaaaaaa\n", ">> bbbbbbb\n", ">> WARNING: late\n"} {
		_, _ = tb.Write([]byte(w))
	}

	var out bytes.Buffer
	tb.flushTo(&out)
	require.NotContains(t, out.String(), "skipped 3 rows")
	assert.Equal(t, []string{"Warning: skipped 3 rows", "WARNING: late"}, tb.warnings)
}

func TestTailBufferCapsWarningsAndCountsTheRest(t *testing.T) {
	t.Parallel()
	tb := newTailBuffer(20)
	for _, w := range []string{">> Warning: one\n", ">> Warning: two\n", ">> Warning: three\n", ">> Warning: 4\n"} {
		_, _ = tb.Write([]byte(w))
	}

	assert.Equal(t, []string{"Warning: one"}, tb.warnings)
	assert.Equal(t, 3, tb.omittedWarnings)
}

func TestTailBufferNeverPrintsPartOfASecret(t *testing.T) {
	t.Parallel()
	const secret = "SECRETabcdefghij0123456789"
	tests := []struct {
		name   string
		writes []string
		want   string
	}{
		{
			name:   "secret cut across writes",
			writes: []string{"password=" + secret + "\n", strings.Repeat("x", 50) + "\n"},
			want:   "[earlier ingestr output omitted]\n" + strings.Repeat("x", 50) + "\n",
		},
		{
			name:   "secret cut in a single oversized write",
			writes: []string{"password=" + secret + "\n" + strings.Repeat("x", 50) + "\n"},
			want:   "[earlier ingestr output omitted]\n" + strings.Repeat("x", 50) + "\n",
		},
		{
			name:   "secret cut in an unfinished last line",
			writes: []string{"error: password=" + secret + strings.Repeat("x", 60)},
			want:   "[earlier ingestr output omitted]\n",
		},
		{
			name:   "whole secret in a kept line is masked",
			writes: []string{strings.Repeat("x", 70) + "\n", "password=" + secret + "\n"},
			want:   "[earlier ingestr output omitted]\npassword=****\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tb := newTailBuffer(64)
			for _, w := range tt.writes {
				_, _ = tb.Write([]byte(w))
			}
			var out bytes.Buffer
			w := mask.New([]string{secret}).Writer(&out)
			tb.flushTo(w)
			require.NoError(t, w.Flush())
			assert.Equal(t, tt.want, out.String())
		})
	}
}
