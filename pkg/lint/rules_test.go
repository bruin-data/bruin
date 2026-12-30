package lint

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/glossary"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var noIssues = make([]*Issue, 0)

func TestEnsureAssetNameComponentCountIsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		assetName string
		assetType pipeline.AssetType
		wantIssue bool
	}{
		// enabled three-level platforms accept three components
		{name: "snowflake three-part valid", assetName: "raw.analytics.events", assetType: pipeline.AssetTypeSnowflakeQuery},
		{name: "bigquery three-part valid", assetName: "proj.ds.tbl", assetType: pipeline.AssetTypeBigqueryQuery},
		{name: "databricks three-part valid", assetName: "main.silver.orders", assetType: pipeline.AssetTypeDatabricksQuery},
		{name: "duckdb three-part valid", assetName: "cat.main.t", assetType: pipeline.AssetTypeDuckDBQuery},
		{name: "mssql three-part valid", assetName: "db.dbo.t", assetType: pipeline.AssetTypeMsSQLQuery},
		// two-level engines reject three components
		{name: "postgres three-part rejected", assetName: "db.public.users", assetType: pipeline.AssetTypePostgresQuery, wantIssue: true},
		{name: "clickhouse three-part rejected", assetName: "cat.db.t", assetType: pipeline.AssetTypeClickHouse, wantIssue: true},
		{name: "mysql three-part rejected", assetName: "a.b.c", assetType: pipeline.AssetTypeMySQLQuery, wantIssue: true},
		{name: "doris three-part rejected", assetName: "a.b.c", assetType: pipeline.AssetTypeDorisQuery, wantIssue: true},
		// two-part still valid on two-level engines
		{name: "postgres two-part valid", assetName: "public.users", assetType: pipeline.AssetTypePostgresQuery},
		{name: "doris two-part valid", assetName: "analytics.orders", assetType: pipeline.AssetTypeDorisQuery},
		// athena asset names accept one to three components
		{name: "athena two-part valid", assetName: "events.adjust", assetType: pipeline.AssetTypeAthenaQuery},
		{name: "athena three-part valid", assetName: "catalog.events.adjust", assetType: pipeline.AssetTypeAthenaSource},
		{name: "athena four-part rejected", assetName: "a.catalog.events.adjust", assetType: pipeline.AssetTypeAthenaQuery, wantIssue: true},
		// bigquery requires at least two components
		{name: "bigquery one-part rejected", assetName: "tbl", assetType: pipeline.AssetTypeBigqueryQuery, wantIssue: true},
		// empty components rejected
		{name: "empty component rejected", assetName: "raw..events", assetType: pipeline.AssetTypeSnowflakeQuery, wantIssue: true},
		{name: "athena empty component rejected", assetName: "events..adjust", assetType: pipeline.AssetTypeAthenaQuery, wantIssue: true},
		// non-database asset types are out of scope (no capability) -> no-op even with many dots
		{name: "python dotted name no-op", assetName: "a.b.c.d", assetType: pipeline.AssetTypePython},
		{name: "ingestr dotted name no-op", assetName: "a.b.c.d", assetType: pipeline.AssetTypeIngestr},
		// empty name handled elsewhere -> no-op here
		{name: "empty name no-op", assetName: "", assetType: pipeline.AssetTypeSnowflakeQuery},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{Name: tt.assetName, Type: tt.assetType}
			issues, err := EnsureAssetNameComponentCountIsValid(context.Background(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			if tt.wantIssue {
				assert.Len(t, issues, 1)
			} else {
				assert.Empty(t, issues)
			}
		})
	}
}

func TestEnsureTaskNameIsNotEmpty(t *testing.T) {
	t.Parallel()

	taskWithEmptyName := pipeline.Asset{
		Name: "",
	}

	type args struct {
		pipeline *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "all tasks have names, no error",
			args: args{
				pipeline: &pipeline.Pipeline{
					Name: "test",
					Assets: []*pipeline.Asset{
						{
							Name: "task1",
						},
						{
							Name: "task2",
						},
					},
				},
			},
			want:    make([]*Issue, 0),
			wantErr: false,
		},
		{
			name: "tasks with missing name are reported",
			args: args{
				pipeline: &pipeline.Pipeline{
					Name: "test",
					Assets: []*pipeline.Asset{
						{
							Name: "task1",
						},
						&taskWithEmptyName,
						{
							Name: "some-other-task",
						},
						{
							Name: "task name with spaces",
						},
					},
				},
			},
			want: []*Issue{
				{
					Task:        &taskWithEmptyName,
					Description: taskNameMustExist,
				},
				{
					Task: &pipeline.Asset{
						Name: "task name with spaces",
					},
					Description: taskNameMustBeAlphanumeric,
				},
			},
			wantErr: false,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureTaskNameIsValidForASingleAsset)(ctx, tt.args.pipeline)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureExecutableFileIsValid(t *testing.T) {
	t.Parallel()

	// this is done outside because windows and unix treat paths differently
	// which means we cannot simply put some-path/some-file.sh in the test cases, we need to dynamically join them.
	// e.g. Windows created `some-path\some-file.sh` while macOS creates `some-path/some-file.sh`
	filePath := filepath.Join("some-path", "some-file.sh")
	secondFilePath := filepath.Join("some-path", "some-other-file.sh")

	type args struct {
		setupFilesystem func(t *testing.T, fs afero.Fs)
		pipeline        pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "comment task is skipped",
			args: args{
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.CommentTask,
							},
						},
					},
				},
			},
			want: noIssues,
		},
		{
			name: "task with no executable is skipped",
			args: args{
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
						},
					},
				},
			},
			want: noIssues,
		},
		{
			name: "task with no executable is reported for python files",
			args: args{
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Type: pipeline.AssetTypePython,
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Type: pipeline.AssetTypePython,
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
					},
					Description: executableFileCannotBeEmpty,
				},
			},
		},
		{
			name: "task with no executable is skipped",
			args: args{
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-file.sh",
								Path: "some-path.sh",
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
						ExecutableFile: pipeline.ExecutableFile{
							Name: "some-file.sh",
							Path: "some-path.sh",
						},
					},
					Description: executableFileDoesNotExist,
				},
			},
		},
		{
			name: "executable is a directory",
			args: args{
				setupFilesystem: func(t *testing.T, fs afero.Fs) {
					err := fs.MkdirAll(filePath, 0o644)
					require.NoError(t, err, "failed to create the in-memory directory")
				},
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-file",
								Path: filePath,
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
						ExecutableFile: pipeline.ExecutableFile{
							Name: "some-file",
							Path: filePath,
						},
					},
					Description: executableFileIsADirectory,
				},
			},
		},
		{
			name: "executable is an empty file",
			args: args{
				setupFilesystem: func(t *testing.T, fs afero.Fs) {
					file, err := fs.Create(filePath)
					require.NoError(t, err)
					err = fs.Chmod(filePath, 0o755)
					require.NoError(t, err)
					require.NoError(t, file.Close())
				},
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-file.sh",
								Path: filePath,
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
						ExecutableFile: pipeline.ExecutableFile{
							Name: "some-file.sh",
							Path: filePath,
						},
					},
					Description: executableFileIsEmpty,
				},
				{
					Task: &pipeline.Asset{
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
						ExecutableFile: pipeline.ExecutableFile{
							Name: "some-file.sh",
							Path: filePath,
						},
					},
					Description: executableFileIsNotExecutable,
				},
			},
		},
		{
			name: "executable file has the wrong permissions",
			args: args{
				setupFilesystem: func(t *testing.T, fs afero.Fs) {
					file, err := fs.Create(filePath)
					require.NoError(t, err)
					err = fs.Chmod(filePath, os.FileMode(0o100))
					require.NoError(t, err)
					defer func() { require.NoError(t, file.Close()) }()

					_, err = file.Write([]byte("some content"))
					require.NoError(t, err)
				},
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-file.sh",
								Path: filePath,
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						DefinitionFile: pipeline.TaskDefinitionFile{
							Type: pipeline.YamlTask,
						},
						ExecutableFile: pipeline.ExecutableFile{
							Name: "some-file.sh",
							Path: filePath,
						},
					},
					Description: executableFileIsNotExecutable,
				},
			},
		},
		{
			name: "all good for the executable, no issues found",
			args: args{
				setupFilesystem: func(t *testing.T, fs afero.Fs) {
					file, err := fs.Create(filePath)
					require.NoError(t, err)
					defer func() { require.NoError(t, file.Close()) }()

					err = fs.Chmod(filePath, 0o644)
					require.NoError(t, err)

					_, err = file.Write([]byte("some content"))
					require.NoError(t, err)

					file, err = fs.Create(secondFilePath)
					require.NoError(t, err)
					defer func() { require.NoError(t, file.Close()) }()

					err = fs.Chmod(secondFilePath, 0o644)
					require.NoError(t, err)

					_, err = file.Write([]byte("some other content"))
					require.NoError(t, err)
				},
				pipeline: pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-file.sh",
								Path: filePath,
							},
						},
						{
							DefinitionFile: pipeline.TaskDefinitionFile{
								Type: pipeline.YamlTask,
							},
							ExecutableFile: pipeline.ExecutableFile{
								Name: "some-other-file.sh",
								Path: secondFilePath,
							},
						},
					},
				},
			},
			want: noIssues,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fs := afero.NewMemMapFs()
			if tt.args.setupFilesystem != nil {
				tt.args.setupFilesystem(t, fs)
			}

			checker := CallFuncForEveryAsset(EnsureExecutableFileIsValidForASingleAsset(fs))

			got, err := checker(ctx, &tt.args.pipeline)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureDependencyExists(t *testing.T) {
	t.Parallel()

	type args struct {
		p *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "empty pipeline works fine",
			args: args{
				p: &pipeline.Pipeline{},
			},
			want: noIssues,
		},
		{
			name: "pipeline with no dependency has no issues",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Name: "task1",
						},
						{
							Name: "task2",
						},
						{
							Name: "task3",
						},
					},
				},
			},
			want: noIssues,
		},
		{
			name: "dependency on a non-existing task is caught",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Name:      "task1",
							Upstreams: []pipeline.Upstream{},
						},
						{
							Name: "task2",
							Upstreams: []pipeline.Upstream{
								{
									Type:  "asset",
									Value: "task1",
								},
								{
									Type:  "asset",
									Value: "task3",
								},
								{
									Type:  "asset",
									Value: "task5",
								},
							},
						},
						{
							Name: "task3",
							Upstreams: []pipeline.Upstream{
								{
									Type:  "asset",
									Value: "task1",
								},
								{
									Type:  "asset",
									Value: "task4",
								},
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "task2",
						Upstreams: []pipeline.Upstream{
							{
								Type:  "asset",
								Value: "task1",
							},
							{
								Type:  "asset",
								Value: "task3",
							},
							{
								Type:  "asset",
								Value: "task5",
							},
						},
					},
					Description: "Dependency 'task5' does not exist",
				},
				{
					Task: &pipeline.Asset{
						Name: "task3",
						Upstreams: []pipeline.Upstream{
							{
								Type:  "asset",
								Value: "task1",
							},
							{
								Type:  "asset",
								Value: "task4",
							},
						},
					},
					Description: "Dependency 'task4' does not exist",
				},
			},
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureDependencyExistsForASingleAsset)(ctx, tt.args.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsurePipelineScheduleIsValidCron(t *testing.T) {
	t.Parallel()

	type args struct {
		p *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "empty schedule is skipped",
			args: args{
				p: &pipeline.Pipeline{
					Schedule: "",
				},
			},
			want: noIssues,
		},
		{
			name: "invalid schedule is reported",
			args: args{
				p: &pipeline.Pipeline{
					Schedule: "some random schedule",
				},
			},
			want: []*Issue{
				{
					Description: "Invalid cron schedule 'some random schedule'",
				},
			},
		},
		{
			name: "valid schedule passes the check",
			args: args{
				p: &pipeline.Pipeline{
					Schedule: "* * * 1 *",
				},
			},
			want: noIssues,
		},
		{
			name: "valid descriptor passes the check",
			args: args{
				p: &pipeline.Pipeline{
					Schedule: "@daily",
				},
			},
			want: noIssues,
		},
		{
			name: "valid descriptor passes the check even if it doesnt have the @ prefix",
			args: args{
				p: &pipeline.Pipeline{
					Schedule: "daily",
				},
			},
			want: noIssues,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsurePipelineScheduleIsValidCron(ctx, tt.args.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureOnlyAcceptedTaskTypesAreThere(t *testing.T) {
	t.Parallel()

	type args struct {
		p *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "task with empty type is flagged",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Type: "",
						},
					},
				},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{},
					Description: taskTypeMustExist,
				},
			},
		},
		{
			name: "task invalid type is flagged",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Type: "some.random.type",
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Type: "some.random.type",
					},
					Description: "Invalid asset type 'some.random.type'",
				},
			},
		},
		{
			name: "task with valid type is not flagged",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Type: "bq.sql",
						},
					},
				},
			},
			want: noIssues,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureTypeIsCorrectForASingleAsset)(ctx, tt.args.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureTaskNameIsUnique(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []*Issue
		wantErr bool
	}{
		{
			name: "empty name is skipped",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "",
					},
				},
			},
			want:    noIssues,
			wantErr: false,
		},
		{
			name: "duplicates are reported",

			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path1",
						},
					},
					{
						Name: "name2",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path2",
						},
					},
					{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path3",
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path1",
						},
					},
					Description: "Asset name 'name1' is not unique, please make sure all the task names are unique",
					Context:     []string{"path1", "path3"},
				},
			},
			wantErr: false,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsureTaskNameIsUnique(ctx, tt.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureTaskNameIsUniqueForASingleAsset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		asset   *pipeline.Asset
		want    []*Issue
		wantErr bool
	}{
		{
			name: "empty name is skipped",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "",
					},
				},
			},
			asset:   &pipeline.Asset{Name: ""},
			want:    noIssues,
			wantErr: false,
		},
		{
			name: "duplicates are reported",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path1",
						},
					},
					{
						Name: "name2",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path2",
						},
					},
					{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path3",
						},
					},
				},
			},
			asset: &pipeline.Asset{
				Name: "name1",
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "path3",
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path3",
						},
					},
					Description: "Asset name 'name1' is not unique, please make sure all the task names are unique",
					Context:     []string{"path1", "path3"},
				},
			},
			wantErr: false,
		},
		{
			name: "no duplicates are found, all good",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "name1",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path1",
						},
					},
					{
						Name: "name2",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path2",
						},
					},
					{
						Name: "name3",
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "path3",
						},
					},
				},
			},
			asset: &pipeline.Asset{
				Name: "name1",
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "path1",
				},
			},
			want: noIssues,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsureTaskNameIsUniqueForASingleAsset(t.Context(), tt.p, tt.asset)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsurePipelineNameIsValid(t *testing.T) {
	t.Parallel()
	type args struct {
		p *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "empty pipeline name is reported",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Name: "",
						},
					},
				},
			},
			want: []*Issue{
				{
					Description: pipelineNameCannotBeEmpty,
					Context:     nil,
				},
			},
			wantErr: false,
		},
		{
			name: "spaces are not accepted",
			args: args{
				p: &pipeline.Pipeline{
					Name: "some test pipeline",
				},
			},
			want: []*Issue{
				{
					Description: pipelineNameMustBeAlphanumeric,
					Context:     nil,
				},
			},
			wantErr: false,
		},
		{
			name: "valid pipeline name passes",
			args: args{
				p: &pipeline.Pipeline{
					Name: "test",
				},
			},
			want:    []*Issue{},
			wantErr: false,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsurePipelineNameIsValid(ctx, tt.args.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsurePipelineHasNoCycles(t *testing.T) {
	t.Parallel()
	type args struct {
		p *pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "cycles are detected",
			args: args{
				p: &pipeline.Pipeline{
					Assets: []*pipeline.Asset{
						{
							Name: "task0",
						},
						{
							Name: "task1",
							Upstreams: []pipeline.Upstream{
								{Type: "asset", Value: "task2"},
								{Type: "asset", Value: "task0"},
							},
						},
						{
							Name: "task2",
							Upstreams: []pipeline.Upstream{
								{Type: "asset", Value: "task3"},
							},
						},
						{
							Name: "task3",
							Upstreams: []pipeline.Upstream{
								{Type: "asset", Value: "task1"},
							},
						},
						{
							Name: "task4",
						},
						{
							Name: "task5",
							Upstreams: []pipeline.Upstream{
								{Type: "asset", Value: "task4"},
								{Type: "asset", Value: "task1"},
							},
						},
						{
							Name: "task6",
							Upstreams: []pipeline.Upstream{
								{Type: "asset", Value: "task4"},
								{Type: "asset", Value: "task6"},
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Description: pipelineContainsCycle,
					Context: []string{
						"Asset `task6` depends on itself",
					},
				},
				{
					Description: pipelineContainsCycle,
					Context: []string{
						"task3 ➜ task1",
						"task2 ➜ task3",
						"task1 ➜ task2",
					},
				},
			},
			wantErr: false,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsurePipelineHasNoCycles(ctx, tt.args.p)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestEnsurePipelineNotificationsAreValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		p    *pipeline.Pipeline
		want []*Issue
	}{
		{
			name: "no notifications configured",
			p:    &pipeline.Pipeline{},
			want: noIssues,
		},
		{
			name: "valid slack channel",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: "#data"}},
				},
			},
			want: noIssues,
		},
		{
			name: "empty slack channel",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: ""}},
				},
			},
			want: []*Issue{{Description: slackChannelEmpty}},
		},
		{
			name: "duplicate slack channel with and without hash",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: "#data"}, {Channel: "data"}},
				},
			},
			want: []*Issue{{Description: slackChannelNotUnique}},
		},
		{
			name: "duplicate slack channel",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: "#data"}, {Channel: "#data"}},
				},
			},
			want: []*Issue{{Description: slackChannelNotUnique}},
		},
		{
			name: "valid ms teams connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					MSTeams: []pipeline.MSTeamsNotification{{Connection: "some_conn"}},
				},
			},
			want: noIssues,
		},
		{
			name: "empty ms teams connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					MSTeams: []pipeline.MSTeamsNotification{{Connection: ""}},
				},
			},
			want: []*Issue{{Description: msTeamsConnectionEmpty}},
		},
		{
			name: "duplicate ms teams connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					MSTeams: []pipeline.MSTeamsNotification{{Connection: "some_conn"}, {Connection: "some_conn"}},
				},
			},
			want: []*Issue{{Description: msTeamsConnectionNotUnique}},
		},
		{
			name: "valid discord connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Discord: []pipeline.DiscordNotification{{Connection: "dc-conn"}},
				},
			},
			want: noIssues,
		},
		{
			name: "empty discord connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Discord: []pipeline.DiscordNotification{{Connection: ""}},
				},
			},
			want: []*Issue{{Description: discordConnectionEmpty}},
		},
		{
			name: "duplicate discord connection",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Discord: []pipeline.DiscordNotification{{Connection: "dc-conn"}, {Connection: "dc-conn"}},
				},
			},
			want: []*Issue{{Description: discordConnectionNotUnique}},
		},
		{
			name: "valid email recipients",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Email: []pipeline.EmailNotification{{Recipients: []string{"alerts@example.com", "oncall@example.com"}}},
				},
			},
			want: noIssues,
		},
		{
			name: "email recipients are required",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{Email: []pipeline.EmailNotification{{}}},
			},
			want: []*Issue{{Description: emailRecipientsEmpty}},
		},
		{
			name: "email recipient cannot be empty",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{Email: []pipeline.EmailNotification{{Recipients: []string{""}}}},
			},
			want: []*Issue{{Description: emailRecipientEmpty}},
		},
		{
			name: "duplicate email recipient groups",
			p: &pipeline.Pipeline{
				Notifications: pipeline.Notifications{
					Email: []pipeline.EmailNotification{
						{Recipients: []string{"alerts@example.com"}},
						{Recipients: []string{"alerts@example.com"}},
					},
				},
			},
			want: []*Issue{{Description: emailRecipientsNotUnique}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := EnsurePipelineNotificationsAreValid(context.Background(), tt.p)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureMaterializationValuesAreValid_ClickHouseOptions(t *testing.T) {
	t.Parallel()

	options := []struct {
		name   string
		config pipeline.ClickHouseConfig
	}{
		{"engine", pipeline.ClickHouseConfig{Engine: "ReplacingMergeTree()"}},
		{"order_by", pipeline.ClickHouseConfig{OrderBy: []string{"id", "created_at"}}},
		{"primary_key", pipeline.ClickHouseConfig{PrimaryKey: []string{"id"}}},
		{"indexes", pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{{Name: "idx_id", Expression: "id", Type: "minmax"}}}},
		{"projections", pipeline.ClickHouseConfig{Projections: []pipeline.ClickHouseProjection{{Name: "p_by_d", Select: "SELECT d, count() GROUP BY d"}}}},
		{"ttl", pipeline.ClickHouseConfig{TTL: "created_at + INTERVAL 30 DAY"}},
		{"settings", pipeline.ClickHouseConfig{Settings: map[string]string{"index_granularity": "8192"}}},
	}
	type testCase struct {
		name     string
		asset    pipeline.Asset
		wantRule string
	}
	tests := make([]testCase, 0, 12)
	tests = append(tests, []testCase{
		{
			name: "clickhouse view",
			asset: pipeline.Asset{
				Type:            pipeline.AssetTypeClickHouse,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			},
			wantRule: "is not supported for views",
		},
		{
			name: "postgres table",
			asset: pipeline.Asset{
				Type: pipeline.AssetTypePostgresQuery,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
			},
			wantRule: "is only supported for clickhouse.sql assets",
		},
		{
			name: "postgres implicit strategy",
			asset: pipeline.Asset{
				Type:            pipeline.AssetTypePostgresQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			},
			wantRule: "is only supported for clickhouse.sql assets",
		},
		{
			name:     "python",
			asset:    pipeline.Asset{Type: pipeline.AssetTypePython},
			wantRule: "is only supported for clickhouse.sql assets",
		},
		{
			name:     "ingestr",
			asset:    pipeline.Asset{Type: pipeline.AssetTypeIngestr},
			wantRule: "is only supported for clickhouse.sql assets",
		},
		{
			name:     "clickhouse seed",
			asset:    pipeline.Asset{Type: pipeline.AssetTypeClickHouseSeed},
			wantRule: "is only supported for clickhouse.sql assets",
		},
		{
			name:     "clickhouse source",
			asset:    pipeline.Asset{Type: pipeline.AssetTypeClickHouseSource},
			wantRule: "is only supported for clickhouse.sql assets",
		},
	}...)
	for _, strategy := range []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyNone,
		pipeline.MaterializationStrategyCreateReplace,
		pipeline.MaterializationStrategyDDL,
		pipeline.MaterializationStrategyAppend,
		pipeline.MaterializationStrategyTruncateInsert,
	} {
		tests = append(tests, testCase{
			name: "clickhouse table " + string(strategy),
			asset: pipeline.Asset{
				Type: pipeline.AssetTypeClickHouse,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: strategy,
				},
			},
		})
	}

	for _, option := range options {
		for _, test := range tests {
			t.Run(option.name+"/"+test.name, func(t *testing.T) {
				t.Parallel()
				asset := test.asset
				asset.ClickHouse = option.config
				issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, &asset)
				require.NoError(t, err)
				if test.wantRule == "" {
					assert.Empty(t, issues)
					return
				}
				require.Len(t, issues, 1)
				assert.Same(t, &asset, issues[0].Task)
				assert.Equal(t, fmt.Sprintf("ClickHouse option 'clickhouse.%s' %s", option.name, test.wantRule), issues[0].Description)
			})
		}
	}
}

func TestEnsureMaterializationValuesAreValid_ClickHouseTableDefinitions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		config pipeline.ClickHouseConfig
		want   string
	}{
		{
			name: "physical primary key independent of logical columns",
			config: pipeline.ClickHouseConfig{
				OrderBy:    []string{"account_id", "id"},
				PrimaryKey: []string{"account_id"},
				Indexes: []pipeline.ClickHouseIndex{
					{Name: "idx_id", Expression: "id", Type: "minmax"},
					{Name: "idx_account", Expression: "account_id", Type: "bloom_filter(0.01)", Granularity: 4},
				},
				Projections: []pipeline.ClickHouseProjection{{Name: "p_by_d", Select: "SELECT d, count() GROUP BY d"}},
			},
		},
		{
			name:   "blank primary key",
			config: pipeline.ClickHouseConfig{PrimaryKey: []string{" "}},
			want:   "clickhouse.primary_key[0] must not be empty",
		},
		{
			name:   "physical primary key is not a sorting key prefix",
			config: pipeline.ClickHouseConfig{PrimaryKey: []string{"id"}, OrderBy: []string{"account_id", "id"}},
			want:   "ClickHouse primary key columns must be a prefix of clickhouse.order_by",
		},
		{
			name:   "blank index name",
			config: pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{{Name: " ", Expression: "id", Type: "minmax"}}},
			want:   "clickhouse.indexes[0].name is required",
		},
		{
			name:   "blank index expression",
			config: pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{{Name: "idx_id", Expression: " ", Type: "minmax"}}},
			want:   "clickhouse.indexes[0].expression is required",
		},
		{
			name:   "blank index type",
			config: pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{{Name: "idx_id", Expression: "id", Type: " "}}},
			want:   "clickhouse.indexes[0].type is required",
		},
		{
			name:   "negative index granularity",
			config: pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{{Name: "idx_id", Expression: "id", Type: "minmax", Granularity: -1}}},
			want:   "clickhouse.indexes[0].granularity must be greater than zero",
		},
		{
			name: "duplicate index name",
			config: pipeline.ClickHouseConfig{Indexes: []pipeline.ClickHouseIndex{
				{Name: "idx_id", Expression: "id", Type: "minmax"},
				{Name: "idx_id", Expression: "account_id", Type: "minmax"},
			}},
			want: `duplicate ClickHouse index name "idx_id"`,
		},
		{
			name:   "blank projection name",
			config: pipeline.ClickHouseConfig{Projections: []pipeline.ClickHouseProjection{{Name: " ", Select: "SELECT id ORDER BY id"}}},
			want:   "clickhouse.projections[0].name is required",
		},
		{
			name:   "blank projection select",
			config: pipeline.ClickHouseConfig{Projections: []pipeline.ClickHouseProjection{{Name: "p_by_d", Select: " "}}},
			want:   "clickhouse.projections[0].select is required",
		},
		{
			name: "duplicate projection name",
			config: pipeline.ClickHouseConfig{Projections: []pipeline.ClickHouseProjection{
				{Name: "p_by_d", Select: "SELECT d, count() GROUP BY d"},
				{Name: "p_by_d", Select: "SELECT id ORDER BY id"},
			}},
			want: `duplicate ClickHouse projection name "p_by_d"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, strategy := range []pipeline.MaterializationStrategy{
				pipeline.MaterializationStrategyNone,
				pipeline.MaterializationStrategyCreateReplace,
				pipeline.MaterializationStrategyDDL,
				pipeline.MaterializationStrategyAppend,
			} {
				asset := &pipeline.Asset{
					Type:            pipeline.AssetTypeClickHouse,
					Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
					ClickHouse:      tt.config,
					Columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}},
				}
				issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
				require.NoError(t, err)
				if tt.want == "" {
					assert.Empty(t, issues, "strategy: %s", strategy)
					continue
				}
				require.Len(t, issues, 1, "strategy: %s", strategy)
				assert.Same(t, asset, issues[0].Task)
				assert.Equal(t, tt.want, issues[0].Description, "strategy: %s", strategy)
			}
		})
	}
}

func TestEnsureMaterializationValuesAreValid_ClickHouseSCD2(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		strategy       pipeline.MaterializationStrategy
		incrementalKey string
		columns        []pipeline.Column
		want           []string
	}{
		{
			name:     "column strategy requires a primary key",
			strategy: pipeline.MaterializationStrategySCD2ByColumn,
			columns:  []pipeline.Column{{Name: "id"}},
			want:     []string{"Materialization strategy 'scd2_by_column' requires the 'primary_key' field to be set on at least one column"},
		},
		{
			name:     "column strategy does not require an incremental key",
			strategy: pipeline.MaterializationStrategySCD2ByColumn,
			columns:  []pipeline.Column{{Name: "id", PrimaryKey: true}},
		},
		{
			name:           "column strategy accepts an incremental key",
			strategy:       pipeline.MaterializationStrategySCD2ByColumn,
			incrementalKey: "updated_at",
			columns:        []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "updated_at", Type: "DateTime64(6)"}},
		},
		{
			name:     "time strategy requires an incremental key",
			strategy: pipeline.MaterializationStrategySCD2ByTime,
			columns:  []pipeline.Column{{Name: "id", PrimaryKey: true}},
			want:     []string{"Materialization strategy 'scd2_by_time' requires the 'incremental_key' field to be set"},
		},
		{
			name:           "time strategy requires a primary key",
			strategy:       pipeline.MaterializationStrategySCD2ByTime,
			incrementalKey: "updated_at",
			columns:        []pipeline.Column{{Name: "id"}, {Name: "updated_at", Type: "DateTime64(6)"}},
			want:           []string{"Materialization strategy 'scd2_by_time' requires the 'primary_key' field to be set on at least one column"},
		},
		{
			name:     "time strategy requires both keys",
			strategy: pipeline.MaterializationStrategySCD2ByTime,
			want: []string{
				"Materialization strategy 'scd2_by_time' requires the 'incremental_key' field to be set",
				"Materialization strategy 'scd2_by_time' requires the 'primary_key' field to be set on at least one column",
			},
		},
		{
			name:           "time strategy accepts both keys",
			strategy:       pipeline.MaterializationStrategySCD2ByTime,
			incrementalKey: "updated_at",
			columns:        []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "updated_at", Type: "DateTime64(6)"}},
		},
		{
			name:     "reserved names remain available outside SCD2",
			strategy: pipeline.MaterializationStrategyCreateReplace,
			columns:  []pipeline.Column{{Name: "_valid_from"}, {Name: "_valid_until"}, {Name: "_is_current"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Type: pipeline.AssetTypeClickHouse,
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       tt.strategy,
					IncrementalKey: tt.incrementalKey,
				},
				Columns: tt.columns,
			}
			issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			descriptions := make([]string, 0, len(issues))
			for _, issue := range issues {
				assert.Same(t, asset, issue.Task)
				descriptions = append(descriptions, issue.Description)
			}
			assert.ElementsMatch(t, tt.want, descriptions)
		})
	}
}

func TestEnsureMaterializationValuesAreValid_TableFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		assetType pipeline.AssetType
		matType   pipeline.MaterializationType
		format    pipeline.MaterializationTableFormat
		want      []string
	}{
		{
			name:      "no table format",
			assetType: pipeline.AssetTypeSnowflakeQuery,
			matType:   pipeline.MaterializationTypeTable,
		},
		{
			name:      "unknown table format",
			assetType: pipeline.AssetTypeSnowflakeQuery,
			matType:   pipeline.MaterializationTypeTable,
			format:    "delta",
			want:      []string{"Materialization table_format 'delta' is not supported, the only supported value is 'iceberg'"},
		},
		{
			name:      "Iceberg table on Snowflake",
			assetType: pipeline.AssetTypeSnowflakeQuery,
			matType:   pipeline.MaterializationTypeTable,
			format:    pipeline.MaterializationTableFormatIceberg,
		},
		{
			name:      "Iceberg view on Snowflake",
			assetType: pipeline.AssetTypeSnowflakeQuery,
			matType:   pipeline.MaterializationTypeView,
			format:    pipeline.MaterializationTableFormatIceberg,
			want:      []string{"Materialization table_format 'iceberg' requires the materialization type to be 'table'"},
		},
		{
			name:      "Iceberg table on BigQuery",
			assetType: pipeline.AssetTypeBigqueryQuery,
			matType:   pipeline.MaterializationTypeTable,
			format:    pipeline.MaterializationTableFormatIceberg,
		},
		{
			name:      "Iceberg on an asset type that does not support it",
			assetType: pipeline.AssetTypePostgresQuery,
			matType:   pipeline.MaterializationTypeTable,
			format:    pipeline.MaterializationTableFormatIceberg,
			want:      []string{"Materialization table_format 'iceberg' is not supported for pg.sql assets"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Type: tt.assetType,
				Materialization: pipeline.Materialization{
					Type:        tt.matType,
					TableFormat: tt.format,
				},
			}
			issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			descriptions := make([]string, 0, len(issues))
			for _, issue := range issues {
				descriptions = append(descriptions, issue.Description)
			}
			assert.ElementsMatch(t, tt.want, descriptions)
		})
	}
}

func TestEnsureMaterializationValuesAreValid_SCD2ReservedColumns(t *testing.T) {
	t.Parallel()

	for _, assetType := range []pipeline.AssetType{pipeline.AssetTypeClickHouse, pipeline.AssetTypeDuckDBQuery} {
		for _, strategy := range []pipeline.MaterializationStrategy{pipeline.MaterializationStrategySCD2ByColumn, pipeline.MaterializationStrategySCD2ByTime} {
			for _, column := range []string{"_valid_from", "_valid_until", "_is_current", "_VALID_FROM", "_VALID_UNTIL", "_IS_CURRENT", "`_valid_from`", `"_valid_until"`} {
				t.Run(string(assetType)+"/"+string(strategy)+"/"+column, func(t *testing.T) {
					t.Parallel()
					asset := &pipeline.Asset{
						Type: assetType,
						Materialization: pipeline.Materialization{
							Type:           pipeline.MaterializationTypeTable,
							Strategy:       strategy,
							IncrementalKey: "updated_at",
						},
						Columns: []pipeline.Column{
							{Name: "id", PrimaryKey: true},
							{Name: "updated_at", Type: "timestamp"},
							{Name: column},
						},
					}
					issues, err := EnsureMaterializationValuesAreValidForSingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
					require.NoError(t, err)
					require.Len(t, issues, 1)
					assert.Same(t, asset, issues[0].Task)
					assert.Equal(t, fmt.Sprintf("Column name '%s' is reserved for SCD2 materialization strategies", column), issues[0].Description)
				})
			}
		}
	}
}

func TestEnsureMaterializationValuesAreValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		assets  []*pipeline.Asset
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "no materialization",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "view materialization has extra fields",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeView,
						Strategy:             "whatever",
						IncrementalKey:       "whatever",
						IncrementalPredicate: "whatever",
						ClusterBy:            []string{"whatever"},
						PartitionBy:          "whatever",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				materializationStrategyIsNotSupportedForViews,
				materializationIncrementalKeyNotSupportedForViews,
				"Materialization incremental predicate is not supported for views",
				materializationClusterByNotSupportedForViews,
				materializationPartitionByNotSupportedForViews,
			},
		},
		{
			name: "table materialization has create+replace, all good",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyCreateReplace,
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has append, all good",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyAppend,
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has incremental key but wrong strategy",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:           pipeline.MaterializationTypeTable,
						Strategy:       pipeline.MaterializationStrategyCreateReplace,
						IncrementalKey: "dt",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Incremental key is only supported with 'delete+insert', 'time_interval', 'scd2_by_time' and 'scd2_by_column' strategies.",
			},
		},
		{
			name: "table materialization has incremental predicate but wrong strategy",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyAppend,
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Incremental predicate is only supported with the 'merge' strategy, or with 'delete+insert' on DuckDB, BigQuery, Snowflake, Postgres, Databricks, MySQL, MS SQL and Oracle.",
			},
		},
		{
			name: "duckdb delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeDuckDBQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.region = 'eu'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "bigquery delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeBigqueryQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "snowflake delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeSnowflakeQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "postgres delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypePostgresQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "databricks delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeDatabricksQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "mysql delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeMySQLQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "mssql delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeMsSQLQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "oracle delete+insert accepts an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeOracleQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "batch_id",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "delete+insert on an unsupported platform rejects an incremental predicate",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeRedshiftQuery,
					Materialization: pipeline.Materialization{
						Type:                 pipeline.MaterializationTypeTable,
						Strategy:             pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey:       "dt",
						IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Incremental predicate is only supported with the 'merge' strategy, or with 'delete+insert' on DuckDB, BigQuery, Snowflake, Postgres, Databricks, MySQL, MS SQL and Oracle.",
			},
		},
		{
			name: "table materialization has delete+insert but no incremental key",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDeleteInsert,
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'delete+insert' requires the 'incremental_key' field to be set",
			},
		},
		{
			name: "some random materialization strategy is used",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: "whatever",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				fmt.Sprintf(
					"Materialization strategy 'whatever' is not supported, available strategies are: %v",
					pipeline.AllAvailableMaterializationStrategies,
				),
			},
		},
		{
			name: "some random materialization type is used",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type: "whatever",
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				fmt.Sprintf(
					"Materialization type 'whatever' is not supported, available types are: %v",
					[]pipeline.MaterializationType{
						pipeline.MaterializationTypeView,
						pipeline.MaterializationTypeTable,
					},
				),
			},
		},
		{
			name: "successful table incremental materialization",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:           pipeline.MaterializationTypeTable,
						Strategy:       pipeline.MaterializationStrategyDeleteInsert,
						IncrementalKey: "dt",
						ClusterBy:      []string{"dt"},
						PartitionBy:    "dt",
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has merge but no columns",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyMerge,
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'merge' requires the 'columns' field to be set with actual columns",
				"Materialization strategy 'merge' requires the 'primary_key' field to be set on at least one column",
			},
		},
		{
			name: "table materialization has merge but no columns",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyMerge,
					},
					Columns: []pipeline.Column{
						{Name: "dt"},
						{Name: "abc"},
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'merge' requires the 'primary_key' field to be set on at least one column",
			},
		},
		{
			name: "starrocks merge accepts starrocks.keys instead of primary_key columns",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeStarRocksQuery,
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyMerge,
					},
					Columns: []pipeline.Column{
						{Name: "dt"},
						{Name: "abc"},
					},
					StarRocks: pipeline.StarRocksConfig{Keys: []string{"dt"}},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "starrocks.keys does not satisfy merge on other platforms",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Type: pipeline.AssetTypeDuckDBQuery,
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyMerge,
					},
					Columns: []pipeline.Column{
						{Name: "dt"},
						{Name: "abc"},
					},
					StarRocks: pipeline.StarRocksConfig{Keys: []string{"dt"}},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'merge' requires the 'primary_key' field to be set on at least one column",
			},
		},
		{
			name: "table materialization has merge and it is successful",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyMerge,
					},
					Columns: []pipeline.Column{
						{Name: "dt", PrimaryKey: true},
						{Name: "abc"},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has datavault_hub and it is successful",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultHub,
					},
					Columns: []pipeline.Column{
						{Name: "customer_hk", Type: "text", PrimaryKey: true},
						{Name: "customer_bk", Type: "text"},
						{Name: "load_dts", Type: "timestamptz"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has datavault_link and it is successful",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultLink,
					},
					Columns: []pipeline.Column{
						{Name: "customer_order_hk", Type: "text", PrimaryKey: true},
						{Name: "customer_hk", Type: "text"},
						{Name: "order_hk", Type: "text"},
						{Name: "load_dts", Type: "timestamptz"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has datavault_link with hk suffix link key and it is successful",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultLink,
					},
					Columns: []pipeline.Column{
						{Name: "customer_order_hk", Type: "text"},
						{Name: "customer_key", Type: "text", Meta: map[string]string{"datavault_role": "hub_hash_key"}},
						{Name: "order_key", Type: "text", Meta: map[string]string{"datavault_role": "hub_hash_key"}},
						{Name: "load_dts", Type: "timestamptz"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has datavault_satellite and it is successful",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
					},
					Columns: []pipeline.Column{
						{Name: "customer_hk", Type: "text", PrimaryKey: true},
						{Name: "hashdiff", Type: "text"},
						{Name: "load_dts", Type: "timestamptz"},
						{Name: "record_source", Type: "text"},
						{Name: "customer_name", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "table materialization has datavault_hub but no columns",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultHub,
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'datavault_hub' requires the 'columns' field to be set with actual columns",
			},
		},
		{
			name: "table materialization has datavault_hub with an ambiguous hash key",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultHub,
					},
					Columns: []pipeline.Column{
						{Name: "customer_hk", Type: "text"},
						{Name: "order_hk", Type: "text"},
						{Name: "customer_bk", Type: "text"},
						{Name: "load_dts", Type: "timestamp"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'datavault_hub' requires exactly one hash key column, identified by 'datavault_role: hash_key', a single column with 'primary_key: true', or a single column name ending in '_hk'",
			},
		},
		{
			name: "table materialization has datavault_satellite with several primary keys and no explicit role",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
					},
					Columns: []pipeline.Column{
						{Name: "load_dts", Type: "timestamp", PrimaryKey: true},
						{Name: "customer_hk", Type: "text", PrimaryKey: true},
						{Name: "hashdiff", Type: "text"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
			want: []string{
				"Materialization strategy 'datavault_satellite' requires exactly one parent hash key column, identified by 'datavault_role: parent_hash_key', a single column with 'primary_key: true', or a single column name ending in '_hk'",
			},
		},
		{
			name: "table materialization has datavault_satellite with several primary keys and an explicit role",
			assets: []*pipeline.Asset{
				{
					Name: "task1",
					Materialization: pipeline.Materialization{
						Type:     pipeline.MaterializationTypeTable,
						Strategy: pipeline.MaterializationStrategyDataVaultSatellite,
					},
					Columns: []pipeline.Column{
						{Name: "load_dts", Type: "timestamp", PrimaryKey: true},
						{Name: "customer_hk", Type: "text", PrimaryKey: true, Meta: map[string]string{"datavault_role": "parent_hash_key"}},
						{Name: "hashdiff", Type: "text"},
						{Name: "record_source", Type: "text"},
					},
				},
			},
			wantErr: assert.NoError,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureMaterializationValuesAreValidForSingleAsset)(ctx, &pipeline.Pipeline{
				Assets: tt.assets,
			})

			if !tt.wantErr(t, err) {
				return
			}

			// I am doing this because I don't care if I get a nil or empty slice
			if tt.want != nil {
				gotMessages := make([]string, len(got))
				for i, issue := range got {
					gotMessages[i] = issue.Description
				}

				assert.Equal(t, tt.want, gotMessages)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestEnsureBigQueryTableOptionsAreValid(t *testing.T) {
	t.Parallel()

	trueValue := true
	falseValue := false
	thirtyDays := 30.0
	negativeDays := -1.0
	tests := []struct {
		name                   string
		assetType              pipeline.AssetType
		materializationType    pipeline.MaterializationType
		strategy               pipeline.MaterializationStrategy
		partitionBy            string
		incrementalKey         string
		columns                []pipeline.Column
		requirePartitionFilter *bool
		expirationDays         *float64
		partitionKeyImmutable  *bool
		defaultRequireFilter   *bool
		wantIssueContains      string
	}{
		{
			name:                   "allows a partition-scoped merge when the partition column is a primary key",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyMerge,
			partitionBy:            "DATE(ts)",
			columns:                []pipeline.Column{{Name: "ts", Type: "TIMESTAMP", PrimaryKey: true}},
			requirePartitionFilter: &trueValue,
		},
		{
			name:                 "allows a safe partition-scoped merge with an inherited required filter",
			assetType:            pipeline.AssetTypeBigqueryQuery,
			materializationType:  pipeline.MaterializationTypeTable,
			strategy:             pipeline.MaterializationStrategyMerge,
			partitionBy:          "DATE(ts)",
			columns:              []pipeline.Column{{Name: "ts", Type: "TIMESTAMP", PrimaryKey: true}},
			defaultRequireFilter: &trueValue,
		},
		{
			name:                   "rejects a partition-scoped merge when the partition key may move",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyMerge,
			partitionBy:            "event_date",
			columns:                []pipeline.Column{{Name: "id", Type: "INT64", PrimaryKey: true}, {Name: "event_date", Type: "DATE"}},
			requirePartitionFilter: &trueValue,
			wantIssueContains:      "partition column \"event_date\" to be a primary key or bigquery.partition_key_immutable to be true",
		},
		{
			name:                   "allows a partition-scoped merge with an immutable partition key",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyMerge,
			partitionBy:            "event_date",
			columns:                []pipeline.Column{{Name: "id", Type: "INT64", PrimaryKey: true}, {Name: "event_date", Type: "DATE"}},
			requirePartitionFilter: &trueValue,
			partitionKeyImmutable:  &trueValue,
		},
		{
			name:                   "rejects a required partition filter without a partition",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyCreateReplace,
			requirePartitionFilter: &trueValue,
			wantIssueContains:      "requires materialization.partition_by to be set",
		},
		{
			name:                   "rejects a required partition filter with SCD2",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategySCD2ByTime,
			incrementalKey:         "ts",
			requirePartitionFilter: &trueValue,
			wantIssueContains:      "not supported with materialization strategy scd2_by_time",
		},
		{
			name:                   "rejects delete+insert when the partition does not use the incremental key",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyDeleteInsert,
			partitionBy:            "DATE(created_at)",
			incrementalKey:         "ts",
			columns:                []pipeline.Column{{Name: "ts", Type: "TIMESTAMP"}},
			requirePartitionFilter: &trueValue,
			wantIssueContains:      "requires materialization.partition_by to use materialization.incremental_key",
		},
		{
			name:                   "rejects delete+insert when the incremental key column type is missing",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyDeleteInsert,
			partitionBy:            "DATE(ts)",
			incrementalKey:         "ts",
			requirePartitionFilter: &trueValue,
			wantIssueContains:      "requires the incremental key column type to be set",
		},
		{
			name:                "rejects a negative partition expiration",
			assetType:           pipeline.AssetTypeBigqueryQuery,
			materializationType: pipeline.MaterializationTypeTable,
			strategy:            pipeline.MaterializationStrategyCreateReplace,
			partitionBy:         "DATE(ts)",
			expirationDays:      &negativeDays,
			wantIssueContains:   "must be a positive number",
		},
		{
			name:                "rejects a partition expiration without a partition",
			assetType:           pipeline.AssetTypeBigqueryQuery,
			materializationType: pipeline.MaterializationTypeTable,
			strategy:            pipeline.MaterializationStrategyCreateReplace,
			expirationDays:      &thirtyDays,
			wantIssueContains:   "requires materialization.partition_by to be set",
		},
		{
			name:                   "an explicit false value overrides a true default",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyMerge,
			requirePartitionFilter: &falseValue,
			defaultRequireFilter:   &trueValue,
		},
		{
			name:                 "allows merge when the default disables the option",
			assetType:            pipeline.AssetTypeBigqueryQuery,
			materializationType:  pipeline.MaterializationTypeTable,
			strategy:             pipeline.MaterializationStrategyMerge,
			defaultRequireFilter: &falseValue,
		},
		{
			name:                   "allows delete+insert partitioned on the incremental key",
			assetType:              pipeline.AssetTypeBigqueryQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyDeleteInsert,
			partitionBy:            "DATE(ts)",
			incrementalKey:         "ts",
			columns:                []pipeline.Column{{Name: "ts", Type: "TIMESTAMP"}},
			requirePartitionFilter: &trueValue,
			expirationDays:         &thirtyDays,
		},
		{
			name:                 "ignores views that inherit the option from defaults",
			assetType:            pipeline.AssetTypeBigqueryQuery,
			materializationType:  pipeline.MaterializationTypeView,
			defaultRequireFilter: &trueValue,
		},
		{
			name:                   "ignores non-BigQuery assets",
			assetType:              pipeline.AssetTypeSnowflakeQuery,
			materializationType:    pipeline.MaterializationTypeTable,
			strategy:               pipeline.MaterializationStrategyMerge,
			requirePartitionFilter: &trueValue,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name:    "dataset.events",
				Type:    tt.assetType,
				Columns: tt.columns,
				Materialization: pipeline.Materialization{
					Type:           tt.materializationType,
					Strategy:       tt.strategy,
					PartitionBy:    tt.partitionBy,
					IncrementalKey: tt.incrementalKey,
				},
				BigQuery: pipeline.BigQueryConfig{
					RequirePartitionFilter:  tt.requirePartitionFilter,
					PartitionExpirationDays: tt.expirationDays,
					PartitionKeyImmutable:   tt.partitionKeyImmutable,
				},
			}
			p := &pipeline.Pipeline{
				Assets: []*pipeline.Asset{asset},
			}
			if tt.defaultRequireFilter != nil {
				p.DefaultValues = &pipeline.DefaultValues{
					BigQuery: pipeline.BigQueryConfig{
						RequirePartitionFilter: tt.defaultRequireFilter,
					},
				}
				_, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
				require.NoError(t, err)
			}

			got, err := EnsureBigQueryTableOptionsAreValid(t.Context(), p, asset)
			require.NoError(t, err)
			if tt.wantIssueContains == "" {
				assert.Empty(t, got)
				return
			}

			require.Len(t, got, 1)
			assert.Same(t, asset, got[0].Task)
			assert.Contains(t, got[0].Description, tt.wantIssueContains)
		})
	}
}

func TestEnsureSnowflakeSensorHasQueryParameter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "no query param",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeSnowflakeQuerySensor,
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"Snowflake query sensor requires a `query` parameter"},
		},
		{
			name: "query param exists but empty",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeSnowflakeQuerySensor,
						Parameters: pipeline.ParameterMap{
							"query": "",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"Snowflake query sensor requires a `query` parameter that is not empty"},
		},
		{
			name: "no issues",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeSnowflakeQuerySensor,
						Parameters: pipeline.ParameterMap{
							"query": "SELECT 1",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureSnowflakeSensorHasQueryParameterForASingleAsset)(ctx, tt.p)
			if !tt.wantErr(t, err) {
				return
			}

			// I am doing this because I don't care if I get a nil or empty slice
			if tt.want != nil {
				gotMessages := make([]string, len(got))
				for i, issue := range got {
					gotMessages[i] = issue.Description
				}

				assert.Equal(t, tt.want, gotMessages)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestEnsureBigqueryQuerySensorHasQueryParameter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "no query param",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"BigQuery query sensor requires a `query` parameter"},
		},
		{
			name: "query param exists but empty",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"query": "",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"BigQuery query sensor requires a `query` parameter that is not empty"},
		},
		{
			name: "no issues",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"query": "SELECT 1",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(EnsureBigQueryQuerySensorHasQueryParameterForASingleAsset)(ctx, tt.p)
			if !tt.wantErr(t, err) {
				return
			}

			// I am doing this because I don't care if I get a nil or empty slice
			if tt.want != nil {
				gotMessages := make([]string, len(got))
				for i, issue := range got {
					gotMessages[i] = issue.Description
				}

				assert.Equal(t, tt.want, gotMessages)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestValidateSensorTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "non-sensor asset is skipped even with bogus timeout",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuery,
						Parameters: pipeline.ParameterMap{
							"timeout": "bogus",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "sensor without timeout param is fine",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "empty timeout string is fine (uses default)",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "valid 1h",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "1h",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "valid 2d",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeDuckDBQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "2d",
						},
					},
				},
			},
			wantErr: assert.NoError,
		},
		{
			name: "month suffix rejected",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "1M",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"parameters.timeout is invalid: M (months) is not supported for timeout; use d, h, m, or s"},
		},
		{
			name: "negative duration rejected",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "-1h",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"parameters.timeout is invalid: duration must be positive, got -1"},
		},
		{
			name: "zero duration rejected",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeS3KeySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "0s",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"parameters.timeout is invalid: duration must be positive, got 0"},
		},
		{
			name: "garbage value rejected",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "task1",
						Type: pipeline.AssetTypeBigqueryQuerySensor,
						Parameters: pipeline.ParameterMap{
							"timeout": "foo",
						},
					},
				},
			},
			wantErr: assert.NoError,
			want:    []string{"parameters.timeout is invalid: invalid numeric portion in \"foo\""},
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := CallFuncForEveryAsset(ValidateSensorTimeout)(ctx, tt.p)
			if !tt.wantErr(t, err) {
				return
			}

			if tt.want != nil {
				gotMessages := make([]string, len(got))
				for i, issue := range got {
					gotMessages[i] = issue.Description
				}
				assert.Equal(t, tt.want, gotMessages)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestEnsureIngestrAssetIsValidForASingleAsset(t *testing.T) {
	t.Parallel()

	expectedErr := "Ingestr assets require the following parameters: source_connection, source_table"
	tests := []struct {
		name           string
		asset          *pipeline.Asset
		wantErrMessage string
		wantErr        assert.ErrorAssertionFunc
	}{
		{
			name: "empty asset",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
			},
			wantErrMessage: expectedErr,
			wantErr:        assert.NoError,
		},
		{
			name: "asset with some params missing",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source": "source",
				},
			},
			wantErrMessage: expectedErr,
			wantErr:        assert.NoError,
		},
		{
			name: "asset with all params there but has some update-on-merge columns",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":      "source_connection",
					"source_table":           "source_table",
					"destination":            "destination",
					"destination_connection": "destination_connection",
					"destination_table":      "destination_table",
				},
				Columns: []pipeline.Column{
					{Name: "dt", PrimaryKey: true},
					{Name: "abc", UpdateOnMerge: true},
				},
			},
			wantErrMessage: "Ingestr assets do not support the 'update_on_merge' field, the strategy used decide the update behavior",
			wantErr:        assert.NoError,
		},
		{
			name: "asset with all params there",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":      "source_connection",
					"source_table":           "source_table",
					"destination":            "destination",
					"destination_connection": "destination_connection",
					"destination_table":      "destination_table",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "asset without destination or connection",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "source_connection",
					"source_table":      "source_table",
				},
			},
			wantErrMessage: "Ingestr assets require either a `destination` parameter or a connection to write to, set via `connection` or the `destination_connection` parameter",
			wantErr:        assert.NoError,
		},
		{
			name: "connection whose destination was inferred",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Connection: "bigquery-prod",
				Parameters: pipeline.ParameterMap{
					"source_connection": "source_connection",
					"source_table":      "source_table",
					"destination":       "bigquery",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "connection whose destination could not be inferred",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Connection: "bigquery-prod",
				Parameters: pipeline.ParameterMap{
					"source_connection": "source_connection",
					"source_table":      "source_table",
				},
			},
			wantErrMessage: "Could not determine the destination platform from connection 'bigquery-prod': it is not defined in the selected environment or its type is not a supported ingestr destination. Set the `destination` parameter",
			wantErr:        assert.NoError,
		},
		{
			name: "destination_connection whose destination could not be inferred",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":      "source_connection",
					"source_table":           "source_table",
					"destination_connection": "pg-prod",
				},
			},
			wantErrMessage: "Could not determine the destination platform from connection 'pg-prod': it is not defined in the selected environment or its type is not a supported ingestr destination. Set the `destination` parameter",
			wantErr:        assert.NoError,
		},
		{
			name: "public source via source_connection is valid",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "chess.com",
					"source_table":      "profiles:magnuscarlsen",
					"destination":       "duckdb",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL update strategy on hubspot",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "hubspot",
					"incremental_strategy": "update",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL delete strategy on hubspot",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "hubspot",
					"incremental_strategy": "delete",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL update strategy on salesforce",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "salesforce",
					"incremental_strategy": "update",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL delete strategy on salesforce",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "salesforce",
					"incremental_strategy": "delete",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL update strategy on attio",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "attio",
					"incremental_strategy": "update",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with reverse-ETL delete strategy on attio",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "attio",
					"incremental_strategy": "delete",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with merge strategy on clevertap",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "clevertap",
					"incremental_strategy": "merge",
				},
				Columns: []pipeline.Column{{Name: "id", PrimaryKey: true}},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with a strategy clevertap does not support",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "clevertap",
					"incremental_strategy": "delete",
				},
			},
			wantErrMessage: "Incremental strategy 'delete' is not supported for destination 'clevertap'. Supported strategies are: merge, append",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with reverse-ETL update strategy on a non-reverse-ETL destination",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "duckdb",
					"incremental_strategy": "update",
				},
			},
			wantErrMessage: "Incremental strategy 'update' is only supported for reverse-ETL destinations (e.g. hubspot); destination 'duckdb' does not support it.",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with merge strategy but no primary key",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"incremental_strategy": "merge",
				},
				Columns: []pipeline.Column{
					{Name: "col1"},
					{Name: "col2"},
				},
			},
			wantErrMessage: "Materialization strategy 'merge' requires the 'primary_key' field to be set on at least one column",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with merge strategy and primary key",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"incremental_strategy": "merge",
				},
				Columns: []pipeline.Column{
					{Name: "col1", PrimaryKey: true},
					{Name: "col2"},
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with materialization merge but no primary key",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "col1"},
				},
			},
			wantErrMessage: "Materialization strategy 'merge' requires the 'primary_key' field to be set on at least one column",
			wantErr:        assert.NoError,
		},
		{
			name: "valid ingestr asset with materialization merge and primary key",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyMerge,
					IncrementalKey: "updated_at",
				},
				Columns: []pipeline.Column{
					{Name: "col1", PrimaryKey: true},
					{Name: "updated_at"},
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with unsupported materialization strategy",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
			},
			wantErrMessage: "Materialization strategy 'ddl' is not supported for ingestr assets. Supported strategies are: create+replace, append, merge, delete+insert, truncate+insert",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with incremental predicate",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: "target.updated_at >= DATE '2026-07-01'",
				},
				Columns: []pipeline.Column{
					{Name: "col1", PrimaryKey: true},
				},
			},
			wantErrMessage: "Incremental predicate is not supported for ingestr assets",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with incremental predicate parameter and no materialization",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":     "conn1",
					"source_table":          "table1",
					"destination":           "dest1",
					"incremental_predicate": "target.updated_at >= DATE '2026-07-01'",
				},
			},
			wantErrMessage: "Incremental predicate is not supported for ingestr assets",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with unsupported materialization type",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeView,
				},
			},
			wantErrMessage: "Ingestr assets only support materialization type 'table'",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with conflicting materialization strategy",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"incremental_strategy": "append",
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "col1", PrimaryKey: true},
				},
			},
			wantErrMessage: `Ingestr asset defines both parameters.incremental_strategy="append" and materialization.strategy="merge"`,
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with append materialization should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
					"cdc":               "true",
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			wantErrMessage: "CDC ingestr assets require incremental strategy 'merge'",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with append parameter should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"incremental_strategy": "append",
				},
			},
			wantErrMessage: "CDC ingestr assets require incremental strategy 'merge'",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with create replace materialization and incremental key should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
				},
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyCreateReplace,
					IncrementalKey: "updated_at",
				},
			},
			wantErrMessage: "Materialization incremental key is only supported for append, merge, and delete+insert strategies on ingestr assets",
			wantErr:        assert.NoError,
		},
		{
			name: "ingestr asset with create replace materialization and legacy incremental key should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "conn1",
					"source_table":      "table1",
					"destination":       "dest1",
					"incremental_key":   "updated_at",
				},
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
			},
			wantErrMessage: "Materialization incremental key is only supported for append, merge, and delete+insert strategies on ingestr assets",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with merge strategy but no primary key should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with cdc_mode stream should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_mode":             "stream",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with cdc_mode batch should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_mode":             "batch",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with invalid cdc_mode should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_mode":             "invalid",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "Invalid 'cdc_mode' value: must be 'stream' or 'batch'",
			wantErr:        assert.NoError,
		},
		{
			name: "Change Tracking asset with a wildcard source table should fail",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "*",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_sql_capture":      "change_tracking",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "SQL Server Change Tracking replicates a single table: name one in 'source_table', or use 'cdc_sql_capture: cdc' to replicate every table",
			wantErr:        assert.NoError,
		},
		{
			name: "Change Tracking asset with a single source table should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "dbo.users",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_sql_capture":      "change_tracking",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "log-based CDC asset with a wildcard source table should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "*",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_sql_capture":      "cdc",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "CDC ingestr asset with publication and slot params should pass",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection":    "conn1",
					"source_table":         "table1",
					"destination":          "dest1",
					"cdc":                  "true",
					"cdc_publication":      "my_publication",
					"cdc_slot":             "my_slot",
					"incremental_strategy": "merge",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid version v0",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v0",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid version v0.14.2",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v0.14.2",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid version v1",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v1",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "valid future major v2.0.0",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v2.0.0",
				},
			},
			wantErrMessage: "",
			wantErr:        assert.NoError,
		},
		{
			name: "rejected partial version v0.14",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v0.14",
				},
			},
			wantErrMessage: `Invalid 'version' value "v0.14": must be 'vMAJOR' or fully-qualified 'vMAJOR.MINOR.PATCH'`,
			wantErr:        assert.NoError,
		},
		{
			name: "rejected leading-zero major",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "v01",
				},
			},
			wantErrMessage: `Invalid 'version' value "v01": must be 'vMAJOR' or fully-qualified 'vMAJOR.MINOR.PATCH'`,
			wantErr:        assert.NoError,
		},
		{
			name: "rejected version latest",
			asset: &pipeline.Asset{
				Type: pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{
					"source_connection": "sf",
					"source_table":      "t",
					"destination":       "bigquery",
					"version":           "latest",
				},
			},
			wantErrMessage: `Invalid 'version' value "latest": must be 'vMAJOR' or fully-qualified 'vMAJOR.MINOR.PATCH'`,
			wantErr:        assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}
			got, err := EnsureIngestrAssetIsValidForASingleAsset(t.Context(), p, tt.asset)
			if !tt.wantErr(t, err) {
				return
			}

			if tt.wantErrMessage != "" {
				assert.Len(t, got, 1)
				assert.Equal(t, tt.wantErrMessage, got[0].Description)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestEnsureIngestrAssetCDCDeleteBehavior(t *testing.T) {
	t.Parallel()

	const invalidBehavior = "Invalid 'cdc_delete_behavior' value: must be 'soft' or 'hard'"
	const requiresCDC = "'cdc_delete_behavior' requires 'cdc: true'"
	tests := []struct {
		name       string
		parameters pipeline.ParameterMap
		wantIssue  string
	}{
		{
			name:       "unset behavior in batch CDC",
			parameters: pipeline.ParameterMap{"cdc": "true"},
		},
		{
			name:       "unset behavior in streaming CDC",
			parameters: pipeline.ParameterMap{"cdc": "true", "stream": "true"},
		},
		{
			name:       "soft deletes in batch CDC",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": "soft"},
		},
		{
			name:       "hard deletes in batch CDC",
			parameters: pipeline.ParameterMap{"cdc": "true", "stream": "false", "cdc_delete_behavior": "hard"},
		},
		{
			name:       "soft deletes in streaming CDC",
			parameters: pipeline.ParameterMap{"cdc": "true", "stream": "true", "cdc_delete_behavior": "soft"},
		},
		{
			name:       "hard deletes in streaming CDC with YAML booleans",
			parameters: pipeline.ParameterMap{"cdc": true, "stream": true, "cdc_delete_behavior": "hard"},
		},
		{
			name:       "invalid behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": "ignore"},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "empty behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": ""},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "boolean behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": true},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "numeric behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": 1},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "null behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": nil},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "list behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": []string{"soft"}},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "map behavior",
			parameters: pipeline.ParameterMap{"cdc": "true", "cdc_delete_behavior": map[string]string{"mode": "soft"}},
			wantIssue:  invalidBehavior,
		},
		{
			name:       "CDC disabled",
			parameters: pipeline.ParameterMap{"cdc": "false", "cdc_delete_behavior": "soft"},
			wantIssue:  requiresCDC,
		},
		{
			name:       "CDC unset",
			parameters: pipeline.ParameterMap{"cdc_delete_behavior": "hard"},
			wantIssue:  requiresCDC,
		},
		{
			name:       "streaming without CDC",
			parameters: pipeline.ParameterMap{"stream": "true", "cdc_delete_behavior": "hard"},
			wantIssue:  requiresCDC,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.parameters["source_connection"] = "postgres"
			tt.parameters["source_table"] = "public.users"
			tt.parameters["destination"] = "bigquery"
			asset := &pipeline.Asset{Type: pipeline.AssetTypeIngestr, Parameters: tt.parameters}
			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}

			issues, err := EnsureIngestrAssetIsValidForASingleAsset(t.Context(), p, asset)
			require.NoError(t, err)
			if tt.wantIssue == "" {
				assert.Empty(t, issues)
				return
			}

			require.Len(t, issues, 1)
			assert.Equal(t, tt.wantIssue, issues[0].Description)
		})
	}
}

func TestEnsureIngestrAssetCDCSnapshotParameters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		parameters        pipeline.ParameterMap
		refreshRestricted bool
		wantIssue         string
	}{
		{
			name:       "batch bootstrap without declared primary keys",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "never", "cdc_start_lsn": "0/16B6C50", "incremental_strategy": "merge"},
		},
		{
			name:       "streaming bootstrap",
			parameters: pipeline.ParameterMap{"stream": true, "cdc_snapshot_mode": "never", "cdc_start_lsn": "0/16B6C50"},
		},
		{
			name:       "automatic snapshots",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "auto"},
		},
		{
			name:       "empty mode is invalid",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": ""},
			wantIssue:  "invalid cdc_snapshot_mode: must be \"auto\" or \"never\"",
		},
		{
			name:       "snapshot options require CDC",
			parameters: pipeline.ParameterMap{"cdc": false, "cdc_snapshot_mode": "auto"},
			wantIssue:  "cdc_snapshot_mode and cdc_start_lsn require cdc: true",
		},
		{
			name:       "zero LSN is invalid",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "never", "cdc_start_lsn": "0/0"},
			wantIssue:  "invalid cdc_start_lsn: must be a nonzero PostgreSQL LSN in X/Y hexadecimal format with at most 8 digits per part",
		},
		{
			name:       "bootstrap requires explicit snapshot policy",
			parameters: pipeline.ParameterMap{"cdc_start_lsn": "0/16B6C50"},
			wantIssue:  "cdc_start_lsn requires cdc_snapshot_mode: never",
		},
		{
			name:       "snapshot free mode requires slot",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "never", "cdc_slot": ""},
			wantIssue:  "cdc_snapshot_mode: never requires a nonempty cdc_slot",
		},
		{
			name:       "snapshot free mode rejects wildcard tables",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "never", "source_table": "*"},
			wantIssue:  "cdc_snapshot_mode: never requires explicit, nonempty source_table names without wildcards",
		},
		{
			name:       "snapshot free mode rejects full refresh",
			parameters: pipeline.ParameterMap{"cdc_snapshot_mode": "never", "full_refresh": true},
			wantIssue:  "cdc_snapshot_mode: never cannot be used with full refresh",
		},
		{
			name:              "refresh restriction prevents full refresh conflict",
			parameters:        pipeline.ParameterMap{"cdc_snapshot_mode": "never", "full_refresh": true},
			refreshRestricted: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			parameters := pipeline.ParameterMap{
				"cdc":               true,
				"cdc_slot":          "bruin_slot",
				"source_connection": "postgres",
				"source_table":      "public.users",
				"destination":       "bigquery",
			}
			for key, value := range tt.parameters {
				parameters[key] = value
			}
			asset := &pipeline.Asset{Type: pipeline.AssetTypeIngestr, Parameters: parameters, RefreshRestricted: &tt.refreshRestricted}
			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}
			issues, err := EnsureIngestrAssetIsValidForASingleAsset(t.Context(), p, asset)
			require.NoError(t, err)
			if tt.wantIssue == "" {
				assert.Empty(t, issues)
				return
			}
			require.Len(t, issues, 1)
			assert.Equal(t, tt.wantIssue, issues[0].Description)
		})
	}
}

func TestWarnIngestrCDCModeDeprecated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		asset    *pipeline.Asset
		wantWarn bool
	}{
		{
			name: "non-ingestr asset is ignored",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypePython,
				Parameters: pipeline.ParameterMap{"cdc": "true", "cdc_mode": "stream"},
			},
		},
		{
			name: "non-cdc streaming asset is fine",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"stream": "true"},
			},
		},
		{
			name: "cdc asset using stream is fine",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"cdc": "true", "stream": "true"},
			},
		},
		{
			name: "cdc asset without cdc_mode (batch) is fine",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"cdc": "true"},
			},
		},
		{
			name: "cdc asset using deprecated cdc_mode warns",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"cdc": "true", "cdc_mode": "stream"},
			},
			wantWarn: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}
			got, err := WarnIngestrCDCModeDeprecated(t.Context(), p, tt.asset)
			require.NoError(t, err)
			if tt.wantWarn {
				assert.Len(t, got, 1)
				assert.Contains(t, got[0].Description, "deprecated")
			} else {
				assert.Empty(t, got)
			}
		})
	}
}

func TestEnsureIngestrDestinationTableNotSetForQueryable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		asset    *pipeline.Asset
		wantWarn bool
	}{
		{
			name: "non-ingestr asset is ignored",
			asset: &pipeline.Asset{
				Type:       pipeline.AssetTypePython,
				Parameters: pipeline.ParameterMap{"destination_table": "other_table"},
			},
		},
		{
			name: "no destination_table is fine",
			asset: &pipeline.Asset{
				Name:       "asset_name",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"destination": "bigquery"},
			},
		},
		{
			name: "destination_table equal to the asset name is fine",
			asset: &pipeline.Asset{
				Name:       "public.users",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"destination": "bigquery", "destination_table": "public.users"},
			},
		},
		{
			name: "non-queryable destination (gsheets) is not flagged",
			asset: &pipeline.Asset{
				Name:       "sheet_export",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"destination": "gsheets", "destination_table": "some_tab"},
			},
		},
		{
			name: "unknown destination is not flagged",
			asset: &pipeline.Asset{
				Name:       "clevertap_profiles",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"destination": "clevertap", "destination_table": "profiles?identity_column=email"},
			},
		},
		{
			name: "diverging destination_table on a queryable destination warns",
			asset: &pipeline.Asset{
				Name:       "asset_name",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{"destination": "bigquery", "destination_table": "public.other_table"},
			},
			wantWarn: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}
			got, err := EnsureIngestrDestinationTableNotSetForQueryable(t.Context(), p, tt.asset)
			require.NoError(t, err)
			if tt.wantWarn {
				assert.Len(t, got, 1)
				assert.Contains(t, got[0].Description, "destination_table")
			} else {
				assert.Empty(t, got)
			}
		})
	}
}

func TestEnsurePipelineStartDateIsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []*Issue
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "empty start date is skipped",
			p: &pipeline.Pipeline{
				StartDate: "",
			},
			want:    noIssues,
			wantErr: assert.NoError,
		},
		{
			name: "invalid start date is reported",
			p: &pipeline.Pipeline{
				StartDate: "20240101",
			},
			want:    []*Issue{{Description: "start_date must be in the format of YYYY-MM-DD in the pipeline definition, '20240101' given"}},
			wantErr: assert.NoError,
		},
		{
			name: "valid start date is not reported as error",
			p: &pipeline.Pipeline{
				StartDate: "2024-01-01",
			},
			want:    noIssues,
			wantErr: assert.NoError,
		},
	}
	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsurePipelineStartDateIsValid(ctx, tt.p)
			tt.wantErr(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureAssetStartDateIsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []*Issue
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "empty start date is skipped",
			asset: &pipeline.Asset{
				Name:      "test-asset",
				StartDate: "",
			},
			want:    noIssues,
			wantErr: assert.NoError,
		},
		{
			name: "invalid start date is reported",
			asset: &pipeline.Asset{
				Name:      "test-asset",
				StartDate: "20240101",
			},
			want: []*Issue{{
				Task:        &pipeline.Asset{Name: "test-asset", StartDate: "20240101"},
				Description: "start_date must be in the format of YYYY-MM-DD in the asset definition, '20240101' given",
			}},
			wantErr: assert.NoError,
		},
		{
			name: "valid start date is not reported as error",
			asset: &pipeline.Asset{
				Name:      "test-asset",
				StartDate: "2024-01-01",
			},
			want:    noIssues,
			wantErr: assert.NoError,
		},
	}
	ctx := t.Context()
	p := &pipeline.Pipeline{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := EnsureAssetStartDateIsValid(ctx, p, tt.asset)
			tt.wantErr(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGlossaryChecker_EnsureAssetEntitiesExistInGlossary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "asset with no cols skipped",
			asset: &pipeline.Asset{
				Name: "asset1",
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "asset with no attribute reference skipped",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{Name: "col2"},
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "asset with empty entity is reported",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{
						Name: "col2",
						EntityAttribute: &pipeline.EntityAttribute{
							Entity: "",
						},
					},
				},
			},
			want:    []string{"Entity name cannot be empty"},
			wantErr: assert.NoError,
		},
		{
			name: "asset with empty attribute is reported",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{
						Name: "col2",
						EntityAttribute: &pipeline.EntityAttribute{
							Entity:    "SomeEntity",
							Attribute: "",
						},
					},
				},
			},
			want:    []string{"Attribute name cannot be empty"},
			wantErr: assert.NoError,
		},
		{
			name: "asset with missing entity reference is reported",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{
						Name: "col2",
						EntityAttribute: &pipeline.EntityAttribute{
							Entity:    "SomeEntity",
							Attribute: "SomeAttribute",
						},
					},
				},
			},
			want:    []string{"Entity 'SomeEntity' does not exist in the glossary"},
			wantErr: assert.NoError,
		},
		{
			name: "asset with missing attribute reference is reported",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{
						Name: "col2",
						EntityAttribute: &pipeline.EntityAttribute{
							Entity:    "entity1",
							Attribute: "SomeAttribute",
						},
					},
				},
			},
			want:    []string{"Attribute 'SomeAttribute' does not exist in the entity 'entity1'"},
			wantErr: assert.NoError,
		},
		{
			name: "asset with accurate entity is not reported",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{
						Name: "col2",
						EntityAttribute: &pipeline.EntityAttribute{
							Entity:    "entity1",
							Attribute: "attr2",
						},
					},
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checker := GlossaryChecker{
				foundGlossary: &glossary.Glossary{
					Entities: []*glossary.Entity{
						{
							Name: "entity1",
							Attributes: map[string]*glossary.Attribute{
								"attr1": {
									Name: "attr1",
								},
								"attr2": {
									Name: "attr2",
								},
							},
						},
					},
				},
			}

			got, err := checker.EnsureAssetEntitiesExistInGlossary(t.Context(), &pipeline.Pipeline{}, tt.asset)
			if !tt.wantErr(t, err) {
				return
			}

			gotMessages := make([]string, len(got))
			for i, issue := range got {
				gotMessages[i] = issue.Description
			}

			assert.Equal(t, tt.want, gotMessages)
		})
	}
}

func TestGlossaryChecker_EnsureParentDomainsExistInGlossary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		glossary *glossary.Glossary
		want     []string
		wantErr  assert.ErrorAssertionFunc
	}{
		{
			name: "no domains in glossary",
			glossary: &glossary.Glossary{
				Domains:  []*glossary.Domain{},
				Entities: []*glossary.Entity{},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "domains with no parent domains",
			glossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "domain1", ParentDomain: ""},
					{Name: "domain2", ParentDomain: ""},
				},
				Entities: []*glossary.Entity{},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "domain with valid parent domain",
			glossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "parent-domain", ParentDomain: ""},
					{Name: "child-domain", ParentDomain: "parent-domain"},
				},
				Entities: []*glossary.Entity{},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "domain with missing parent domain",
			glossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "domain1", ParentDomain: ""},
					{Name: "domain2", ParentDomain: "nonexistent-parent"},
				},
				Entities: []*glossary.Entity{},
			},
			want:    []string{"Parent domain 'nonexistent-parent' for domain 'domain2' does not exist in the glossary"},
			wantErr: assert.NoError,
		},
		{
			name: "multiple domains with missing parent domains",
			glossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "domain1", ParentDomain: ""},
					{Name: "domain2", ParentDomain: "missing-parent1"},
					{Name: "domain3", ParentDomain: "missing-parent2"},
					{Name: "domain4", ParentDomain: "domain1"}, // valid
				},
				Entities: []*glossary.Entity{},
			},
			want: []string{
				"Parent domain 'missing-parent1' for domain 'domain2' does not exist in the glossary",
				"Parent domain 'missing-parent2' for domain 'domain3' does not exist in the glossary",
			},
			wantErr: assert.NoError,
		},
		{
			name: "complex domain hierarchy",
			glossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "root-domain", ParentDomain: ""},
					{Name: "level1-domain1", ParentDomain: "root-domain"},
					{Name: "level1-domain2", ParentDomain: "root-domain"},
					{Name: "level2-domain1", ParentDomain: "level1-domain1"},
					{Name: "level2-domain2", ParentDomain: "level1-domain1"},
					{Name: "orphan-domain", ParentDomain: "missing-root"},
				},
				Entities: []*glossary.Entity{},
			},
			want:    []string{"Parent domain 'missing-root' for domain 'orphan-domain' does not exist in the glossary"},
			wantErr: assert.NoError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checker := GlossaryChecker{
				foundGlossary: tt.glossary,
			}

			got, err := checker.EnsureParentDomainsExistInGlossary(t.Context(), &pipeline.Pipeline{})
			if !tt.wantErr(t, err) {
				return
			}

			gotMessages := make([]string, len(got))
			for i, issue := range got {
				gotMessages[i] = issue.Description
			}

			assert.Equal(t, tt.want, gotMessages)
		})
	}
}

func TestGlossaryChecker_EnsureParentDomainsExistInGlossary_WithCache(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		initialGlossary *glossary.Glossary
		cacheGlossary   bool
		want            []string
		wantErr         assert.ErrorAssertionFunc
	}{
		{
			name: "uses cached glossary when available",
			initialGlossary: &glossary.Glossary{
				Domains: []*glossary.Domain{
					{Name: "parent", ParentDomain: ""},
					{Name: "child", ParentDomain: "parent"},
					{Name: "orphan", ParentDomain: "missing"},
				},
				Entities: []*glossary.Entity{},
			},
			cacheGlossary: true,
			want:          []string{"Parent domain 'missing' for domain 'orphan' does not exist in the glossary"},
			wantErr:       assert.NoError,
		},
		{
			name: "handles empty cached glossary",
			initialGlossary: &glossary.Glossary{
				Domains:  []*glossary.Domain{},
				Entities: []*glossary.Entity{},
			},
			cacheGlossary: true,
			want:          []string{},
			wantErr:       assert.NoError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checker := GlossaryChecker{
				foundGlossary:      tt.initialGlossary,
				cacheFoundGlossary: tt.cacheGlossary,
			}

			got, err := checker.EnsureParentDomainsExistInGlossary(t.Context(), &pipeline.Pipeline{})
			if !tt.wantErr(t, err) {
				return
			}

			gotMessages := make([]string, len(got))
			for i, issue := range got {
				gotMessages[i] = issue.Description
			}

			assert.Equal(t, tt.want, gotMessages)
		})
	}
}

type mockSQLParser struct {
	mock.Mock
}

func (m *mockSQLParser) Start() error {
	args := m.Called()
	return args.Error(0)
}

func (m *mockSQLParser) UsedTables(sql, dialect string) ([]string, error) {
	args := m.Called(sql, dialect)
	return args.Get(0).([]string), args.Error(1)
}

func (m *mockSQLParser) GetMissingDependenciesForAsset(asset *pipeline.Asset, pipeline *pipeline.Pipeline, renderer jinja.RendererInterface) ([]string, error) {
	args := m.Called(asset, pipeline, renderer)
	return args.Get(0).([]string), args.Error(1)
}

func (m *mockSQLParser) ColumnLineage(sql, dialect string, schema sqlparser.Schema) (*sqlparser.Lineage, error) {
	args := m.Called(sql, dialect, schema)
	return args.Get(0).(*sqlparser.Lineage), args.Error(1)
}

func (m *mockSQLParser) RenameTables(sql, dialect string, tableMapping map[string]string) (string, error) {
	args := m.Called(sql, dialect, tableMapping)
	return args.String(0), args.Error(1)
}

func (m *mockSQLParser) AddLimit(sql string, limit int, dialect string) (string, error) {
	args := m.Called(sql, limit, dialect)
	return args.String(0), args.Error(1)
}

func (m *mockSQLParser) IsSingleSelectQuery(sql string, dialect string) (bool, error) {
	args := m.Called(sql, dialect)
	return args.Bool(0), args.Error(1)
}

func (m *mockSQLParser) Close() error {
	args := m.Called()
	return args.Error(0)
}

func TestOfflineSQLValidation(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	p := &pipeline.Pipeline{Assets: []*pipeline.Asset{{Name: "raw.orders"}}}
	for name, query := range map[string]string{
		"broken":   "{% for i in [1,2,3] %}SELECT {{ i }} AS id UNION ALL {% endfor %}SELECT 4 AS id WHERE",
		"template": "SELECT {{ missing_fn() }} AS answer",
		"quote":    "SELECT 'unterminated",
		"valid":    "SELECT * FROM raw.orders",
	} {
		p.Assets = append(p.Assets, &pipeline.Asset{Name: name, Type: pipeline.AssetTypeBigqueryQuery, ExecutableFile: pipeline.ExecutableFile{Content: query}})
	}
	for _, exclude := range []bool{false, true} {
		rules, err := GetRules(afero.NewMemMapFs(), nil, exclude, parser, false)
		require.NoError(t, err)
		var checks []Rule
		for _, rule := range rules {
			if rule.IsFast() && (rule.Name() == "sql-syntax" || rule.Name() == "used-tables") {
				checks = append(checks, rule)
			}
		}
		result, err := RunLintRulesOnPipeline(t.Context(), p, checks, parser)
		require.NoError(t, err)
		got := map[string]string{}
		for rule, issues := range result.Issues {
			for _, issue := range issues {
				got[issue.Task.Name] = issue.Description
				if issue.Task.Name == "valid" {
					assert.Equal(t, ValidatorSeverityWarning, rule.GetSeverity())
				} else {
					assert.Equal(t, ValidatorSeverityCritical, rule.GetSeverity())
				}
			}
		}
		assert.Contains(t, got["broken"], "WHERE")
		assert.Contains(t, got["template"], "missing_fn")
		assert.Contains(t, got["quote"], "[SQL002] Unterminated string")
		assert.Equal(t, !exclude, got["valid"] != "")
	}
}

func TestUsedTableValidatorPipelineNames(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	rule := UsedTableValidatorRule{renderer: jinja.NewRendererWithYesterday("test", "test"), parser: parser}
	query := &pipeline.Asset{Name: "report", Type: pipeline.AssetTypeDuckDBQuery, ExecutableFile: pipeline.ExecutableFile{Content: "SELECT * FROM raw.events"}}
	source := &pipeline.Asset{Name: "RAW.Events"}
	pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{query, source}}
	for _, name := range []string{"RAW.Events", "other"} {
		source.Name = name
		got, err := rule.Validate(t.Context(), pl)
		require.NoError(t, err)
		want, err := rule.ValidateAsset(t.Context(), pl, query)
		require.NoError(t, err)
		require.Equal(t, want, got)
		if name == "RAW.Events" {
			require.Len(t, got, 1)
			require.Equal(t, []string{"raw.events"}, got[0].Context)
		} else {
			require.Empty(t, got)
		}
	}
}

func TestUsedTableValidatorCustomCheckTables(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	rule := UsedTableValidatorRule{renderer: jinja.NewRendererWithYesterday("test", "test"), parser: parser}
	report := &pipeline.Asset{
		Name: "mart.report", Type: pipeline.AssetTypeDuckDBQuery,
		ExecutableFile: pipeline.ExecutableFile{Content: "SELECT * FROM raw.events"},
		Upstreams:      []pipeline.Upstream{{Type: "asset", Value: "raw.events"}},
		CustomChecks: []pipeline.CustomCheck{
			{Name: "orders_match", Query: "SELECT count(*) FROM mart.report r LEFT JOIN {{ orders() }} o ON r.id = o.id WHERE o.id IS NULL"},
			{Name: "broken", Query: "SELECT 'unterminated"},
		},
	}
	pl := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{report, {Name: "raw.events"}, {Name: "raw.orders"}},
		Macros: []pipeline.Macro{"{% macro orders() %}raw.orders{% endmacro %}"},
	}

	issues, err := rule.ValidateAsset(t.Context(), pl, report)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	require.Equal(t, []string{"raw.orders"}, issues[0].Context)

	report.Upstreams = append(report.Upstreams, pipeline.Upstream{Type: "asset", Value: "raw.orders"})
	issues, err = rule.ValidateAsset(t.Context(), pl, report)
	require.NoError(t, err)
	require.Empty(t, issues)
}

func TestUsedTableValidatorIssueOrder(t *testing.T) {
	t.Parallel()
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(t, err)
	defer parser.Close()
	rule := UsedTableValidatorRule{renderer: jinja.NewRenderer(jinja.Context{"source": "src"}), parser: parser}
	pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{{Name: "src"}}}
	for i := range 24 {
		query := "SELECT * FROM {{ source }}"
		if i%3 == 0 {
			query = "SELECT * FROM"
		}
		pl.Assets = append(pl.Assets, &pipeline.Asset{
			Name: fmt.Sprintf("report_%d", i), Type: pipeline.AssetTypeDuckDBQuery,
			ExecutableFile: pipeline.ExecutableFile{Content: query},
		})
	}
	pl.Assets[4].Tags = []string{"skip"}
	selected := pl.Assets[2:21]
	ctx := context.WithValue(t.Context(), AssetsToValidateKey, selected)
	ctx = context.WithValue(ctx, excludeTagKey, "skip")
	var want []*Issue
	for _, asset := range selected {
		if asset != pl.Assets[4] {
			issues, err := rule.ValidateAsset(ctx, pl, asset)
			require.NoError(t, err)
			want = append(want, issues...)
		}
	}
	require.Len(t, want, len(selected)-1)
	got, err := rule.Validate(ctx, pl)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func BenchmarkUsedTableValidatorPipeline(b *testing.B) {
	parser, err := sqlparser.NewSQLParser(false)
	require.NoError(b, err)
	defer parser.Close()
	rule := UsedTableValidatorRule{renderer: jinja.NewRendererWithYesterday("test", "test"), parser: parser}
	for _, tc := range []struct {
		name  string
		size  int
		query string
	}{
		{"1000", 1000, "SELECT * FROM raw.events"},
		{"4000", 4000, "SELECT * FROM raw.events"},
		{"1000-wide", 1000, "SELECT " + strings.Repeat("x + 1, ", 99) + "x FROM raw.events"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pl := &pipeline.Pipeline{}
			for i := range tc.size {
				pl.Assets = append(pl.Assets, &pipeline.Asset{
					Name: fmt.Sprintf("report_%d", i), Type: pipeline.AssetTypeDuckDBQuery,
					ExecutableFile: pipeline.ExecutableFile{Content: tc.query},
				})
			}
			for b.Loop() {
				issues, err := rule.Validate(b.Context(), pl)
				if err != nil || len(issues) != 0 {
					b.Fatalf("unexpected issues: %v, %v", issues, err)
				}
			}
		})
	}
}

func TestUsedTableValidatorRule_ValidateAsset(t *testing.T) {
	t.Parallel()

	pp := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{
			{
				Name: "asset1",
			},
			{
				Name: "asset2",
			},
			{
				Name: "asset3",
			},
			{
				Name: "asset4",
			},
		},
	}

	tests := []struct {
		name    string
		setup   func(p *mockSQLParser)
		asset   *pipeline.Asset
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "error returned from missing deps",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT 1"},
			},
			setup: func(p *mockSQLParser) {
				p.On("UsedTables", mock.Anything, mock.Anything).Return([]string{}, errors.New("invalid SQL"))
			},
			want:    []string{"failed to get missing dependencies: failed to get used tables: invalid SQL"},
			wantErr: assert.NoError,
		},
		{
			name: "parse error highlighting is stripped",
			asset: &pipeline.Asset{
				Type:           pipeline.AssetTypeDuckDBQuery,
				ExecutableFile: pipeline.ExecutableFile{Content: "SELEC 1"},
			},
			setup: func(p *mockSQLParser) {
				p.On("UsedTables", mock.Anything, mock.Anything).Return([]string{}, errors.New("Invalid expression / Unexpected token. Line 1, Col: 5.\n  \x1b[4mSELEC\x1b[0m 1"))
			},
			want:    []string{"failed to get missing dependencies: failed to get used tables: Invalid expression / Unexpected token. Line 1, Col: 5.\n  SELEC 1"},
			wantErr: assert.NoError,
		},
		{
			name: "no missing dependencies, no error",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT * FROM asset1 JOIN asset2"},
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "asset1"},
					{Type: "asset", Value: "asset2"},
				},
			},
			setup: func(p *mockSQLParser) {
				p.On("UsedTables", mock.Anything, mock.Anything).Return([]string{"asset1", "asset2"}, nil)
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "some missing dependencies, no error",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT * FROM asset1 JOIN asset2"},
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "asset1"},
					{Type: "asset", Value: "asset2"},
				},
			},
			setup: func(p *mockSQLParser) {
				p.On("UsedTables", mock.Anything, mock.Anything).Return([]string{"asset3"}, nil)
			},
			want:    []string{"There are some tables that are referenced in the query or its custom checks but not included in the 'depends' list."},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parser := new(mockSQLParser)
			parser.On("Start").Return(nil)
			if tt.setup != nil {
				tt.setup(parser)
			}

			u := UsedTableValidatorRule{renderer: jinja.NewRendererWithYesterday("test", "test"), parser: parser}
			got, err := u.ValidateAsset(t.Context(), pp, tt.asset)
			if !tt.wantErr(t, err) {
				return
			}

			issueMessages := make([]string, len(got))
			for i, issue := range got {
				issueMessages[i] = issue.Description
			}

			sort.Strings(issueMessages)

			assert.Equal(t, tt.want, issueMessages)
		})
	}
}

func TestValidateDuplicateColumnNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []*Issue
		wantErr bool
	}{
		{
			name: "no duplicate column names",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{Name: "col2"},
					{Name: "col3"},
				},
			},
			want:    nil,
			wantErr: false,
		},
		{
			name: "duplicate column names",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{Name: "col2"},
					{Name: "Col1"},
				},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Name: "asset1", Columns: []pipeline.Column{{Name: "col1"}, {Name: "col2"}, {Name: "Col1"}}},
					Description: "Duplicate column name 'Col1' found ",
				},
			},
			wantErr: false,
		},
		{
			name: "multiple duplicate column names",
			asset: &pipeline.Asset{
				Name: "asset1",
				Columns: []pipeline.Column{
					{Name: "col1"},
					{Name: "Col1"},
					{Name: "col2"},
					{Name: "COL2"},
				},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Name: "asset1", Columns: []pipeline.Column{{Name: "col1"}, {Name: "Col1"}, {Name: "col2"}, {Name: "COL2"}}},
					Description: "Duplicate column name 'Col1' found ",
				},
				{
					Task:        &pipeline.Asset{Name: "asset1", Columns: []pipeline.Column{{Name: "col1"}, {Name: "Col1"}, {Name: "col2"}, {Name: "COL2"}}},
					Description: "Duplicate column name 'COL2' found ",
				},
			},
			wantErr: false,
		},
		{
			name: "no columns in asset",
			asset: &pipeline.Asset{
				Name: "asset1",
			},
			want:    nil,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ValidateDuplicateColumnNames(t.Context(), &pipeline.Pipeline{}, tt.asset)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateColumnMetadata(t *testing.T) {
	t.Parallel()

	customers := &pipeline.Asset{
		Name:    "customers",
		Columns: []pipeline.Column{{Name: "id"}},
	}
	intPtr := func(i int) *int { return &i }

	tests := []struct {
		name      string
		asset     *pipeline.Asset
		wantDescs []string
	}{
		{
			name: "valid foreign key and type detail produce no issues",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "customer_id", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"}},
					{Name: "amount", Precision: intPtr(10), Scale: intPtr(2)},
					{Name: "name", Length: intPtr(255)},
				},
			},
			wantDescs: nil,
		},
		{
			name: "self-referential relationships check is valid",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "id"},
					{
						Name:       "parent_order_id",
						ForeignKey: &pipeline.ColumnReference{Table: "orders", Column: "id"},
						Checks:     []pipeline.ColumnCheck{{Name: "relationships"}},
					},
				},
			},
			wantDescs: nil,
		},
		{
			name: "foreign key missing table and column",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "customer_id", ForeignKey: &pipeline.ColumnReference{}},
				},
			},
			wantDescs: []string{
				"Column 'customer_id' has a foreign key without a referenced table",
				"Column 'customer_id' has a foreign key without a referenced column",
			},
		},
		{
			name: "relationships check requires foreign key metadata",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "customer_id", Checks: []pipeline.ColumnCheck{{Name: "relationships"}}},
				},
			},
			wantDescs: []string{
				"Column 'customer_id' has a relationships check without foreign_key metadata",
			},
		},
		{
			name: "foreign key references a non-existent asset",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "customer_id", ForeignKey: &pipeline.ColumnReference{Table: "missing", Column: "id"}},
				},
			},
			wantDescs: []string{
				"Column 'customer_id' has a foreign key referencing asset 'missing', which does not exist in the pipeline",
			},
		},
		{
			name: "foreign key references a non-existent column",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "customer_id", ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "nope"}},
				},
			},
			wantDescs: []string{
				"Column 'customer_id' has a foreign key referencing column 'customers.nope', which does not exist",
			},
		},
		{
			name: "invalid precision/scale combinations",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "a", Precision: intPtr(0)},
					{Name: "b", Length: intPtr(-1)},
					{Name: "c", Scale: intPtr(-2)},
					{Name: "d", Precision: intPtr(2), Scale: intPtr(5)},
				},
			},
			wantDescs: []string{
				"Column 'a' has an invalid precision '0'; it must be a positive integer",
				"Column 'b' has an invalid length '-1'; it must be a positive integer",
				"Column 'c' has an invalid scale '-2'; it must not be negative",
				"Column 'd' has a scale '5' greater than its precision '2'",
			},
		},
		{
			name: "invalid precision does not also trigger scale-greater-than-precision",
			asset: &pipeline.Asset{
				Name: "orders",
				Columns: []pipeline.Column{
					{Name: "a", Precision: intPtr(0), Scale: intPtr(2)},
				},
			},
			wantDescs: []string{
				"Column 'a' has an invalid precision '0'; it must be a positive integer",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{customers, tt.asset}}
			got, err := ValidateColumnMetadata(t.Context(), p, tt.asset)
			require.NoError(t, err)

			gotDescs := make([]string, 0, len(got))
			for _, issue := range got {
				gotDescs = append(gotDescs, issue.Description)
			}
			assert.ElementsMatch(t, tt.wantDescs, gotDescs)
		})
	}
}

func TestWarnBlockingRelationshipsCheckReferencesDownstream(t *testing.T) {
	t.Parallel()

	blocking := false
	orders := &pipeline.Asset{
		Name: "orders",
		Columns: []pipeline.Column{
			{
				Name:       "customer_id",
				ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"},
				Checks:     []pipeline.ColumnCheck{{Name: "relationships"}},
			},
		},
	}
	nonBlockingOrders := &pipeline.Asset{
		Name: "orders",
		Columns: []pipeline.Column{
			{
				Name:       "customer_id",
				ForeignKey: &pipeline.ColumnReference{Table: "customers", Column: "id"},
				Checks: []pipeline.ColumnCheck{
					{Name: "relationships", Blocking: pipeline.DefaultTrueBool{Value: &blocking}},
				},
			},
		},
	}

	tests := []struct {
		name             string
		orders           *pipeline.Asset
		customers        *pipeline.Asset
		extraAsset       *pipeline.Asset
		additionalAssets []*pipeline.Asset
		want             string
	}{
		{
			name:   "warns when referenced asset directly depends on checked asset",
			orders: orders,
			customers: &pipeline.Asset{
				Name:      "customers",
				Columns:   []pipeline.Column{{Name: "id"}},
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "orders"}},
			},
			want: "Column 'customer_id' has a blocking relationships check referencing downstream asset 'customers'; the check runs before that asset is refreshed. Set blocking to false or restructure the dependencies",
		},
		{
			name:   "warns for transitive downstream dependency",
			orders: orders,
			customers: &pipeline.Asset{
				Name:      "customers",
				Columns:   []pipeline.Column{{Name: "id"}},
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "customer_staging"}},
			},
			extraAsset: &pipeline.Asset{
				Name:      "customer_staging",
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "orders"}},
			},
			want: "Column 'customer_id' has a blocking relationships check referencing downstream asset 'customers'; the check runs before that asset is refreshed. Set blocking to false or restructure the dependencies",
		},
		{
			name:   "does not warn for non-blocking check",
			orders: nonBlockingOrders,
			customers: &pipeline.Asset{
				Name:      "customers",
				Columns:   []pipeline.Column{{Name: "id"}},
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "orders"}},
			},
		},
		{
			name:   "does not warn for symbolic dependency",
			orders: orders,
			customers: &pipeline.Asset{
				Name:      "customers",
				Columns:   []pipeline.Column{{Name: "id"}},
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "orders", Mode: pipeline.UpstreamModeSymbolic}},
			},
		},
		{
			name:   "does not warn when referenced asset is independent",
			orders: orders,
			customers: &pipeline.Asset{
				Name:    "customers",
				Columns: []pipeline.Column{{Name: "id"}},
			},
		},
		{
			name:   "does not warn for independent assets with reciprocal relationships checks",
			orders: orders,
			customers: &pipeline.Asset{
				Name: "customers",
				Columns: []pipeline.Column{
					{Name: "id"},
					{
						Name:       "order_id",
						ForeignKey: &pipeline.ColumnReference{Table: "orders", Column: "id"},
						Checks:     []pipeline.ColumnCheck{{Name: "relationships"}},
					},
				},
			},
		},
		{
			name:   "does not warn when assets are connected only through relationships checks",
			orders: orders,
			customers: &pipeline.Asset{
				Name:      "customers",
				Columns:   []pipeline.Column{{Name: "id"}},
				Upstreams: []pipeline.Upstream{{Type: "asset", Value: "customer_quality"}},
			},
			extraAsset: &pipeline.Asset{
				Name: "customer_quality",
				Columns: []pipeline.Column{
					{
						Name:       "order_id",
						ForeignKey: &pipeline.ColumnReference{Table: "order_reporting", Column: "id"},
						Checks:     []pipeline.ColumnCheck{{Name: "relationships"}},
					},
				},
			},
			additionalAssets: []*pipeline.Asset{
				{
					Name:      "order_reporting",
					Upstreams: []pipeline.Upstream{{Type: "asset", Value: "orders"}},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assets := []*pipeline.Asset{tt.orders, tt.customers}
			if tt.extraAsset != nil {
				assets = append(assets, tt.extraAsset)
			}
			assets = append(assets, tt.additionalAssets...)
			p := &pipeline.Pipeline{Assets: assets}

			issues, err := WarnBlockingRelationshipsCheckReferencesDownstream(t.Context(), p, tt.orders)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Empty(t, issues)
				return
			}
			require.Len(t, issues, 1)
			assert.Same(t, tt.orders, issues[0].Task)
			assert.Equal(t, tt.want, issues[0].Description)
		})
	}
}

func TestBlockingRelationshipsCheckReferencesDownstreamRuleIsWarning(t *testing.T) {
	t.Parallel()

	const ruleName = "blocking-relationships-check-references-downstream"
	findRule := func(rules []Rule) Rule {
		for _, rule := range rules {
			if rule.Name() == ruleName {
				return rule
			}
		}
		return nil
	}

	rules, err := GetRules(afero.NewMemMapFs(), nil, false, nil, false)
	require.NoError(t, err)
	rule := findRule(rules)
	require.NotNil(t, rule)
	assert.Equal(t, ValidatorSeverityWarning, rule.GetSeverity())
	assert.Contains(t, rule.GetApplicableLevels(), LevelAsset)

	rulesWithoutWarnings, err := GetRules(afero.NewMemMapFs(), nil, true, nil, false)
	require.NoError(t, err)
	assert.Nil(t, findRule(rulesWithoutWarnings))
}

func TestVariableSchemaValidationIsAWarning(t *testing.T) {
	t.Parallel()

	const ruleName = "valid-variable-schemas"
	findRule := func(rules []Rule) Rule {
		for _, rule := range rules {
			if rule.Name() == ruleName {
				return rule
			}
		}
		return nil
	}

	rules, err := GetRules(afero.NewMemMapFs(), nil, false, nil, false)
	require.NoError(t, err)
	rule := findRule(rules)
	require.NotNil(t, rule)
	assert.Equal(t, ValidatorSeverityWarning, rule.GetSeverity())
	assert.Contains(t, rule.GetApplicableLevels(), LevelPipeline)

	rulesWithoutWarnings, err := GetRules(afero.NewMemMapFs(), nil, true, nil, false)
	require.NoError(t, err)
	assert.Nil(t, findRule(rulesWithoutWarnings), "live run validation excludes warning rules")
}

func TestValidateVariableSchemas(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{
		Variables: pipeline.Variables{
			"days": {
				"type":    "array",
				"items":   map[string]any{"type": "int"},
				"default": []any{1, 2, 3},
			},
		},
	}

	issues, err := ValidateVariableSchemas(t.Context(), p)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Equal(t, `variables.days.items.type: legacy type "int" is treated as "integer"`, issues[0].Description)
}

func TestValidateDuplicateTags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []*Issue
		wantErr bool
	}{
		{
			name: "no duplicate tags",
			asset: &pipeline.Asset{
				Name:    "asset1",
				Tags:    []string{"tag1", "tag2"},
				Columns: []pipeline.Column{{Name: "col1", Tags: []string{"a", "b"}}},
			},
			want:    nil,
			wantErr: false,
		},
		{
			name: "duplicate asset tags",
			asset: &pipeline.Asset{
				Name: "asset1",
				Tags: []string{"tag1", "Tag1"},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Name: "asset1", Tags: []string{"tag1", "Tag1"}},
					Description: "Duplicate asset tag 'Tag1' found",
				},
			},
			wantErr: false,
		},
		{
			name: "duplicate column tags",
			asset: &pipeline.Asset{
				Name:    "asset1",
				Columns: []pipeline.Column{{Name: "col1", Tags: []string{"a", "A"}}},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Name: "asset1", Columns: []pipeline.Column{{Name: "col1", Tags: []string{"a", "A"}}}},
					Description: "Duplicate tag 'A' found in column 'col1'",
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ValidateDuplicateTags(t.Context(), &pipeline.Pipeline{}, tt.asset)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureValidPythonAssetMaterialization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []*Issue
		wantErr bool
	}{
		{
			name: "valid python asset materialization",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type: pipeline.MaterializationTypeTable,
						},
						Connection: "conn1",
					},
				},
			},
			want:    []*Issue{},
			wantErr: false,
		},
		{
			name: "invalid python asset materialization",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type: pipeline.MaterializationTypeTable,
						},
					},
				},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Name: "asset1", Type: pipeline.AssetTypePython, Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable}},
					Description: "A task with materialization must have a connection defined",
				},
			},
			wantErr: false,
		},
		{
			name: "valid python asset materialization with view",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type: pipeline.MaterializationTypeView,
						},
					},
				},
			},
			want:    []*Issue{},
			wantErr: false,
		},
		{
			name: "valid python asset with supported strategy",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type:     pipeline.MaterializationTypeTable,
							Strategy: pipeline.MaterializationStrategyMerge,
						},
						Connection: "conn1",
					},
				},
			},
			want:    []*Issue{},
			wantErr: false,
		},
		{
			name: "python asset with incremental predicate",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type:                 pipeline.MaterializationTypeTable,
							Strategy:             pipeline.MaterializationStrategyMerge,
							IncrementalPredicate: "target.updated_at >= DATE '2026-07-01'",
						},
						Connection: "conn1",
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type:                 pipeline.MaterializationTypeTable,
							Strategy:             pipeline.MaterializationStrategyMerge,
							IncrementalPredicate: "target.updated_at >= DATE '2026-07-01'",
						},
						Connection: "conn1",
					},
					Description: "Incremental predicate is not supported for Python assets",
				},
			},
			wantErr: false,
		},
		{
			name: "invalid python asset with unsupported strategy",
			p: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type:     pipeline.MaterializationTypeTable,
							Strategy: pipeline.MaterializationStrategySCD2ByTime,
						},
						Connection: "conn1",
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "asset1",
						Type: pipeline.AssetTypePython,
						Materialization: pipeline.Materialization{
							Type:     pipeline.MaterializationTypeTable,
							Strategy: pipeline.MaterializationStrategySCD2ByTime,
						},
						Connection: "conn1",
					},
					Description: "Materialization strategy 'scd2_by_time' is not supported for Python assets. Supported strategies are: create+replace, append, merge, delete+insert",
				},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ValidatePythonAssetMaterialization(t.Context(), tt.p, tt.p.Assets[0])
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateScriptAssetHooksUnsupported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		asset     *pipeline.Asset
		defaults  *pipeline.DefaultValues
		wantIssue bool
	}{
		{
			name: "python asset with hooks returns warning",
			asset: &pipeline.Asset{
				Name: "py_asset",
				Type: pipeline.AssetTypePython,
				Hooks: pipeline.Hooks{
					Pre: []pipeline.Hook{{Query: "select 1"}},
				},
			},
			wantIssue: true,
		},
		{
			name: "r asset with hooks returns warning",
			asset: &pipeline.Asset{
				Name: "r_asset",
				Type: pipeline.AssetTypeR,
				Hooks: pipeline.Hooks{
					Post: []pipeline.Hook{{Query: "select 2"}},
				},
			},
			wantIssue: true,
		},
		{
			name: "python asset without hooks does not return warning",
			asset: &pipeline.Asset{
				Name: "py_asset",
				Type: pipeline.AssetTypePython,
			},
			wantIssue: false,
		},
		{
			name: "sql asset with hooks does not return warning",
			asset: &pipeline.Asset{
				Name: "sql_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Hooks: pipeline.Hooks{
					Pre: []pipeline.Hook{{Query: "select 1"}},
				},
			},
			wantIssue: false,
		},
		{
			name: "script asset with hooks matching pipeline defaults returns warning",
			asset: &pipeline.Asset{
				Name: "py_asset",
				Type: pipeline.AssetTypePython,
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select default pre"}},
					Post: []pipeline.Hook{{Query: "select default post"}},
				},
			},
			defaults: &pipeline.DefaultValues{
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select default pre"}},
					Post: []pipeline.Hook{{Query: "select default post"}},
				},
			},
			wantIssue: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{
				Assets:        []*pipeline.Asset{tt.asset},
				DefaultValues: tt.defaults,
			}

			got, err := ValidateScriptAssetHooksUnsupported(t.Context(), p, tt.asset)
			require.NoError(t, err)

			if !tt.wantIssue {
				assert.Empty(t, got)
				return
			}

			require.Len(t, got, 1)
			assert.Equal(t, tt.asset, got[0].Task)
			expectedType := "Python"
			if tt.asset.Type == pipeline.AssetTypeR {
				expectedType = "R"
			}
			assert.Equal(t, fmt.Sprintf("Hooks are currently supported only for SQL assets. Hooks defined on %s assets are ignored during execution.", expectedType), got[0].Description)
		})
	}
}

func TestWarnAssetHookApplicableTypeIgnored(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		asset     *pipeline.Asset
		wantIssue bool
	}{
		{
			name: "asset hooks with applicable_type warns",
			asset: &pipeline.Asset{
				Name: "sql_asset",
				Type: pipeline.AssetTypeDuckDBQuery,
				Hooks: pipeline.Hooks{
					ApplicableTypes: []string{"duckdb.sql"},
					Pre:             []pipeline.Hook{{Query: "select 1"}},
				},
			},
			wantIssue: true,
		},
		{
			name: "asset hooks without applicable_type does not warn",
			asset: &pipeline.Asset{
				Name: "sql_asset",
				Type: pipeline.AssetTypeDuckDBQuery,
				Hooks: pipeline.Hooks{
					Pre: []pipeline.Hook{{Query: "select 1"}},
				},
			},
			wantIssue: false,
		},
		{
			name: "asset without hooks does not warn",
			asset: &pipeline.Asset{
				Name: "sql_asset",
				Type: pipeline.AssetTypeDuckDBQuery,
			},
			wantIssue: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}
			got, err := WarnAssetHookApplicableTypeIgnored(t.Context(), p, tt.asset)
			require.NoError(t, err)

			if !tt.wantIssue {
				assert.Empty(t, got)
				return
			}

			require.Len(t, got, 1)
			assert.Equal(t, tt.asset, got[0].Task)
			assert.Equal(t, "applicable_type has no effect on asset-level hooks; it only filters which asset types inherit pipeline default hooks.", got[0].Description)
		})
	}
}

func TestWarnRegularYamlFiles_WarnRegularYamlFilesInRepo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		p       *pipeline.Pipeline
		want    []*Issue
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "no regular yaml files",
			p: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: path.AbsPathForTests(t, "./testdata/regular-yaml-files/pipeline2/pipeline.yml"),
				},
			},
			want:    noIssues,
			wantErr: assert.NoError,
		},
		{
			name: "regular yaml files are caught",
			p: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: path.AbsPathForTests(t, "./testdata/regular-yaml-files/pipeline1/pipeline.yml"),
				},
			},
			want: []*Issue{
				{
					Description: "Regular YAML files are not treated as assets, please rename them to `.asset.yml` if you intended to create assets.",
					Context: []string{
						filepath.Join("assets", "file1.yml"),
					},
				},
			},
			wantErr: assert.NoError,
		},
	}

	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := &WarnRegularYamlFiles{
				fs: afero.NewOsFs(),
			}
			got, err := w.WarnRegularYamlFilesInRepo(ctx, tt.p)
			if !tt.wantErr(t, err, fmt.Sprintf("WarnRegularYamlFilesInRepo(%v)", tt.p)) {
				return
			}
			assert.Equalf(t, tt.want, got, "WarnRegularYamlFilesInRepo(%v)", tt.p)
		})
	}
}

type fakeQueryValidator struct {
	isValid bool
	err     error
}

func (f *fakeQueryValidator) IsValid(ctx context.Context, q *query.Query) (bool, error) {
	return f.isValid, f.err
}

type fakeConnectionManager struct {
	validator interface{}
	err       error
}

func (f *fakeConnectionManager) GetConnection(name string) any {
	return f.validator
}

type testPipeline struct {
	*pipeline.Pipeline
}

func (tp *testPipeline) GetConnectionNameForAsset(asset *pipeline.Asset) (string, error) {
	return "conn", nil
}

func TestValidateCustomCheckQueryDryRun(t *testing.T) {
	t.Parallel()

	assetWithValidCheck := &pipeline.Asset{
		Name: "asset1",
		Type: "bq.sql",
		CustomChecks: []pipeline.CustomCheck{
			{Name: "check1", Query: "SELECT 1"},
		},
	}
	assetWithInvalidCheck := &pipeline.Asset{
		Name: "asset2",
		Type: "bq.sql",
		CustomChecks: []pipeline.CustomCheck{
			{Name: "check2", Query: "SELECT * FROM non_existing_table"},
		},
	}
	assetWithEmptyCheck := &pipeline.Asset{
		Name: "asset3",
		Type: "bq.sql",
		CustomChecks: []pipeline.CustomCheck{
			{Name: "check3", Query: ""},
		},
	}

	basePipeline := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{assetWithValidCheck, assetWithInvalidCheck, assetWithEmptyCheck},
	}
	p := &testPipeline{Pipeline: basePipeline}

	t.Run("valid custom check query", func(t *testing.T) {
		t.Parallel()
		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: true}}
		validator := ValidateCustomCheckQueryDryRun(cm, jinja.NewRendererWithYesterday("test", "test"))
		issues, err := validator(t.Context(), p.Pipeline, assetWithValidCheck)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("invalid custom check query", func(t *testing.T) {
		t.Parallel()
		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: false}}
		validator := ValidateCustomCheckQueryDryRun(cm, jinja.NewRendererWithYesterday("test", "test"))
		issues, err := validator(t.Context(), p.Pipeline, assetWithInvalidCheck)
		require.NoError(t, err)
		assert.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "Custom check query is invalid")
	})

	t.Run("missing table is caught unless an asset builds it", func(t *testing.T) {
		t.Parallel()
		unbuilt := &fakeConnectionManager{validator: &fakeQueryValidator{err: errors.New("Catalog Error: Table with name asset1 does not exist!")}}
		issues, err := ValidateCustomCheckQueryDryRun(unbuilt, jinja.NewRendererWithYesterday("test", "test"))(t.Context(), p.Pipeline, assetWithValidCheck)
		require.NoError(t, err)
		assert.Empty(t, issues)

		misspelled := &fakeConnectionManager{validator: &fakeQueryValidator{err: errors.New("Catalog Error: Table with name aset1 does not exist!")}}
		issues, err = ValidateCustomCheckQueryDryRun(misspelled, jinja.NewRendererWithYesterday("test", "test"))(t.Context(), p.Pipeline, assetWithValidCheck)
		require.NoError(t, err)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0].Description, "aset1 does not exist")

		// Only an asset that builds the table on the checked connection, or a pre-hook, excuses it.
		check := []pipeline.CustomCheck{{Name: "c", Query: "SELECT count(*) FROM orders"}}
		reader := &pipeline.Asset{Name: "reader", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse", CustomChecks: check}
		withHook := &pipeline.Asset{Name: "hooked", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse", CustomChecks: check, Hooks: pipeline.Hooks{Pre: []pipeline.Hook{{Query: "CREATE TABLE orders AS SELECT 1"}}}}
		withTemplatedHook := &pipeline.Asset{Name: "templated", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse", CustomChecks: check, Hooks: pipeline.Hooks{Pre: []pipeline.Hook{{Query: "CREATE TABLE {{ 'ord' ~ 'ers' }} AS SELECT 1"}}}}
		withSetHook := &pipeline.Asset{Name: "set_hooked", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse", CustomChecks: check, Hooks: pipeline.Hooks{Pre: []pipeline.Hook{{Query: "SET threads = 2"}, {Query: "CREATE TABLE audit AS SELECT 1"}}}}
		missingOrders := &fakeConnectionManager{validator: &fakeQueryValidator{err: errors.New("Catalog Error: Table with name orders does not exist!")}}
		for _, tt := range []struct {
			name    string
			builder *pipeline.Asset
			asset   *pipeline.Asset
			want    int
		}{
			{"built on the same connection", &pipeline.Asset{Name: "main.orders", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse"}, reader, 0},
			{"built on another connection", &pipeline.Asset{Name: "orders", Type: pipeline.AssetTypeDuckDBQuery, Connection: "other"}, reader, 1},
			{"declared as a source", &pipeline.Asset{Name: "orders", Type: pipeline.AssetTypeDuckDBSource, Connection: "warehouse"}, reader, 1},
			{"created by a pre-hook", &pipeline.Asset{Name: "unrelated", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse"}, withHook, 0},
			{"created by a templated pre-hook", &pipeline.Asset{Name: "unrelated", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse"}, withTemplatedHook, 0},
			{"pre-hook that creates nothing", &pipeline.Asset{Name: "unrelated", Type: pipeline.AssetTypeDuckDBQuery, Connection: "warehouse"}, withSetHook, 1},
		} {
			pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.builder, tt.asset}}
			issues, err := ValidateCustomCheckQueryDryRun(missingOrders, jinja.NewRendererWithYesterday("test", "test"))(t.Context(), pl, tt.asset)
			require.NoError(t, err)
			assert.Len(t, issues, tt.want, tt.name)
		}
	})

	t.Run("custom check with empty query", func(t *testing.T) {
		t.Parallel()
		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: true}}
		validator := ValidateCustomCheckQueryDryRun(cm, jinja.NewRendererWithYesterday("test", "test"))
		issues, err := validator(t.Context(), p.Pipeline, assetWithEmptyCheck)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("connection error", func(t *testing.T) {
		t.Parallel()
		cm := &fakeConnectionManager{err: errors.New("connection error")}
		validator := ValidateCustomCheckQueryDryRun(cm, jinja.NewRendererWithYesterday("test", "test"))
		issues, err := validator(t.Context(), p.Pipeline, assetWithValidCheck)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("validator type assertion fails", func(t *testing.T) {
		t.Parallel()
		cm := &fakeConnectionManager{validator: struct{}{}}
		validator := ValidateCustomCheckQueryDryRun(cm, jinja.NewRendererWithYesterday("test", "test"))
		issues, err := validator(t.Context(), p.Pipeline, assetWithValidCheck)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})
}

func TestValidateHookQueryDryRun(t *testing.T) {
	t.Parallel()

	sqlAssetWithHooks := &pipeline.Asset{
		Name: "asset_with_hooks",
		Type: pipeline.AssetTypeSnowflakeQuery,
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{
				{Query: "SELECT 1"},
				{Query: " "},
			},
			Post: []pipeline.Hook{
				{Query: "SELECT 2;"},
			},
		},
	}
	sqlAssetWithoutHooks := &pipeline.Asset{
		Name: "asset_without_hooks",
		Type: pipeline.AssetTypeBigqueryQuery,
	}
	pythonAssetWithHooks := &pipeline.Asset{
		Name: "python_with_hooks",
		Type: pipeline.AssetTypePython,
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{{Query: "SELECT 1"}},
		},
	}
	bigQueryAssetWithHooks := &pipeline.Asset{
		Name: "bigquery_asset_with_hooks",
		Type: pipeline.AssetTypeBigqueryQuery,
		Hooks: pipeline.Hooks{
			Pre: []pipeline.Hook{{Query: "DECLARE window_start DATE"}},
		},
	}

	p := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{sqlAssetWithHooks, sqlAssetWithoutHooks, pythonAssetWithHooks, bigQueryAssetWithHooks},
	}

	t.Run("valid hook queries", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: true}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, sqlAssetWithHooks)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("invalid hook query", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: false}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, sqlAssetWithHooks)
		require.NoError(t, err)
		require.NotEmpty(t, issues)
		assert.Contains(t, issues[0].Description, "pre hook query #1 is invalid")
		assert.Contains(t, issues[0].Description, "SELECT 1")
	})

	t.Run("hook validation returns error", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{err: errors.New("syntax error")}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, sqlAssetWithHooks)
		require.NoError(t, err)
		require.NotEmpty(t, issues)
		assert.Contains(t, issues[0].Description, "Failed to validate pre hook query #1")
	})

	t.Run("sql asset without hooks", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: true}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, sqlAssetWithoutHooks)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("non sql asset with hooks", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: false}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, pythonAssetWithHooks)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	t.Run("DuckDB and MotherDuck hooks are skipped because they depend on earlier hooks", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{err: errors.New("Schema with name s does not exist")}}
		for _, assetType := range []pipeline.AssetType{pipeline.AssetTypeDuckDBQuery, pipeline.AssetTypeMotherduckQuery} {
			duckAsset := &pipeline.Asset{
				Name:  "duck_with_hooks",
				Type:  assetType,
				Hooks: pipeline.Hooks{Pre: []pipeline.Hook{{Query: "CREATE SCHEMA s"}, {Query: "CREATE TABLE s.t (a INT)"}}},
			}
			issues, err := ValidateHookQueryDryRun(cm)(t.Context(), p, duckAsset)
			require.NoError(t, err)
			assert.Empty(t, issues, assetType)
		}
	})

	t.Run("BigQuery hooks are validated with the complete asset script", func(t *testing.T) {
		t.Parallel()

		cm := &fakeConnectionManager{validator: &fakeQueryValidator{isValid: false}}
		validator := ValidateHookQueryDryRun(cm)
		issues, err := validator(t.Context(), p, bigQueryAssetWithHooks)
		require.NoError(t, err)
		assert.Empty(t, issues)
	})
}

func TestEnsurePipelineConcurrencyIsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		concurrency int
		want        []*Issue
		wantErr     bool
	}{
		{
			name:        "valid concurrency of 1",
			concurrency: 1,
			want:        noIssues,
			wantErr:     false,
		},
		{
			name:        "valid concurrency greater than 1",
			concurrency: 5,
			want:        noIssues,
			wantErr:     false,
		},
		{
			name:        "invalid concurrency of 0",
			concurrency: 0,
			want: []*Issue{
				{
					Description: pipelineConcurrencyMustBePositive,
				},
			},
			wantErr: false,
		},
		{
			name:        "invalid negative concurrency",
			concurrency: -1,
			want: []*Issue{
				{
					Description: pipelineConcurrencyMustBePositive,
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := &pipeline.Pipeline{
				Concurrency: tt.concurrency,
			}
			got, err := EnsurePipelineConcurrencyIsValid(t.Context(), p)
			if (err != nil) != tt.wantErr {
				t.Errorf("EnsurePipelineConcurrencyIsValid() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateDefaultHookApplicableTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		defaultValues *pipeline.DefaultValues
		want          []*Issue
	}{
		{
			name:          "no default values",
			defaultValues: nil,
			want:          noIssues,
		},
		{
			name:          "empty applicable_type is valid",
			defaultValues: &pipeline.DefaultValues{Hooks: pipeline.Hooks{ApplicableTypes: nil}},
			want:          noIssues,
		},
		{
			name:          "all valid SQL types",
			defaultValues: &pipeline.DefaultValues{Hooks: pipeline.Hooks{ApplicableTypes: []string{"duckdb.sql", "bq.sql", "ms.sql"}}},
			want:          noIssues,
		},
		{
			name:          "invalid type reported",
			defaultValues: &pipeline.DefaultValues{Hooks: pipeline.Hooks{ApplicableTypes: []string{"bq.sql", "python"}}},
			want: []*Issue{
				{
					Description: `Invalid applicable_type "python" in default hooks: hooks are only supported for SQL asset types`,
				},
			},
		},
		{
			name:          "unknown type reported",
			defaultValues: &pipeline.DefaultValues{Hooks: pipeline.Hooks{ApplicableTypes: []string{"totally.made.up"}}},
			want: []*Issue{
				{
					Description: `Invalid applicable_type "totally.made.up" in default hooks: hooks are only supported for SQL asset types`,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := &pipeline.Pipeline{}
			if tt.defaultValues != nil {
				p.DefaultValues = tt.defaultValues
			}
			got, err := ValidateDefaultHookApplicableTypes(t.Context(), p)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsurePipelineMaxActiveStepsIsValid(t *testing.T) {
	t.Parallel()

	intPtr := func(v int) *int { return &v }

	tests := []struct {
		name           string
		maxActiveSteps *int
		want           []*Issue
		wantErr        bool
	}{
		{
			name:           "nil is valid",
			maxActiveSteps: nil,
			want:           noIssues,
			wantErr:        false,
		},
		{
			name:           "positive value is valid",
			maxActiveSteps: intPtr(10),
			want:           noIssues,
			wantErr:        false,
		},
		{
			name:           "value of 1 is valid",
			maxActiveSteps: intPtr(1),
			want:           noIssues,
			wantErr:        false,
		},
		{
			name:           "zero is invalid",
			maxActiveSteps: intPtr(0),
			want: []*Issue{
				{
					Description: pipelineMaxActiveStepsMustBePositive,
				},
			},
			wantErr: false,
		},
		{
			name:           "negative value is invalid",
			maxActiveSteps: intPtr(-5),
			want: []*Issue{
				{
					Description: pipelineMaxActiveStepsMustBePositive,
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := &pipeline.Pipeline{
				MaxActiveSteps: tt.maxActiveSteps,
			}
			got, err := EnsurePipelineMaxActiveStepsIsValid(t.Context(), p)
			if (err != nil) != tt.wantErr {
				t.Errorf("EnsurePipelineMaxActiveStepsIsValid() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureAssetTierIsValidForASingleAsset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		tier    int
		want    []*Issue
		wantErr bool
	}{
		{
			name:    "valid tier 1",
			tier:    1,
			want:    noIssues,
			wantErr: false,
		},
		{
			name:    "valid tier 5",
			tier:    5,
			want:    noIssues,
			wantErr: false,
		},
		{
			name:    "missing tier defaults to valid",
			tier:    0,
			want:    noIssues,
			wantErr: false,
		},
		{
			name: "invalid tier 6",
			tier: 6,
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Tier: 6},
					Description: assetTierMustBeBetweenOneAndFive,
				},
			},
			wantErr: false,
		},
		{
			name: "invalid negative tier",
			tier: -1,
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Tier: -1},
					Description: assetTierMustBeBetweenOneAndFive,
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{Tier: tt.tier}
			got, err := EnsureAssetTierIsValidForASingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			if (err != nil) != tt.wantErr {
				t.Errorf("EnsureAssetTierIsValidForASingleAsset() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureAssetTimeoutIsValidForASingleAsset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout pipeline.DurationSeconds
		want    []*Issue
	}{
		{
			name:    "unset timeout is valid",
			timeout: 0,
			want:    noIssues,
		},
		{
			name:    "one second is valid",
			timeout: pipeline.DurationSeconds(time.Second),
			want:    noIssues,
		},
		{
			name:    "ninety minutes is valid",
			timeout: pipeline.DurationSeconds(90 * time.Minute),
			want:    noIssues,
		},
		{
			name:    "sub-second timeout is invalid",
			timeout: pipeline.DurationSeconds(500 * time.Millisecond),
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Timeout: pipeline.DurationSeconds(500 * time.Millisecond)},
					Description: assetTimeoutMustBeAtLeastOneSecond,
				},
			},
		},
		{
			name:    "negative timeout is invalid",
			timeout: pipeline.DurationSeconds(-5 * time.Second),
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Timeout: pipeline.DurationSeconds(-5 * time.Second)},
					Description: assetTimeoutMustBeAtLeastOneSecond,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{Timeout: tt.timeout}
			got, err := EnsureAssetTimeoutIsValidForASingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureStartDelayIsValidForASingleAsset(t *testing.T) {
	t.Parallel()

	for delay, valid := range map[time.Duration]bool{
		0:                      true,
		time.Second:            true,
		9 * time.Hour:          true,
		48 * time.Hour:         true,
		500 * time.Millisecond: false,
		-time.Hour:             false,
	} {
		t.Run(delay.String(), func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{StartDelay: pipeline.DurationSeconds(delay)}
			want := noIssues
			if !valid {
				want = []*Issue{{Task: asset, Description: startDelayMustBeAtLeastOneSecond}}
			}
			got, err := EnsureStartDelayIsValidForASingleAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func TestWarnStartDelayReachesNextRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		schedule pipeline.Schedule
		delay    time.Duration
		wantGap  string
	}{
		{name: "daily", schedule: "daily", delay: 9 * time.Hour},
		{name: "weekdays", schedule: "0 0 * * 1-5", delay: 23 * time.Hour},
		{name: "daily with a longer delay", schedule: "daily", delay: 30 * time.Hour, wantGap: "24h0m0s"},
		{name: "weekly with a two-day delay", schedule: "weekly", delay: 48 * time.Hour},
		{name: "hourly with a shorter delay", schedule: "@hourly", delay: 59 * time.Minute},
		{name: "hourly with the same delay", schedule: "hourly", delay: time.Hour, wantGap: "1h0m0s"},
		{name: "uneven gaps use the shortest", schedule: "0 6,8 * * *", delay: 3 * time.Hour, wantGap: "2h0m0s"},
		{name: "runs only on one day of the month", schedule: "0,30 9 15 * *", delay: time.Hour, wantGap: "30m0s"},
		{name: "midnight run on one day of the month", schedule: "0 0,23 1 * *", delay: 23 * time.Hour, wantGap: "23h0m0s"},
		{name: "short gap between two months", schedule: "0 0,23 1,31 * *", delay: 2 * time.Hour, wantGap: "1h0m0s"},
		{name: "short gap only in non-leap years", schedule: "0 0,23 1,28 2,3 *", delay: 2 * time.Hour, wantGap: "1h0m0s"},
		{name: "short gap only in leap years", schedule: "0 0,23 1,29 2,3 *", delay: 2 * time.Hour, wantGap: "1h0m0s"},
		{name: "no delay", schedule: "* * * * *"},
		{name: "no schedule", delay: 9 * time.Hour},
		{name: "continuous", schedule: "continuous", delay: 9 * time.Hour},
		{name: "invalid schedule", schedule: "not a cron", delay: 9 * time.Hour},
		{name: "never runs", schedule: "0 0 30 2 *", delay: 9 * time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{StartDelay: pipeline.DurationSeconds(tt.delay)}
			got, err := WarnStartDelayReachesNextRun(t.Context(), &pipeline.Pipeline{Schedule: tt.schedule}, asset)
			require.NoError(t, err)
			if tt.wantGap == "" {
				assert.Empty(t, got)
				return
			}
			require.Len(t, got, 1)
			assert.Contains(t, got[0].Description, "only "+tt.wantGap+" apart")
		})
	}
}

func TestEnsurePipelineDefaultTimeoutIsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		p    *pipeline.Pipeline
		want []*Issue
	}{
		{
			name: "missing defaults is valid",
			p:    &pipeline.Pipeline{},
			want: noIssues,
		},
		{
			name: "unset default timeout is valid",
			p: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{},
			},
			want: noIssues,
		},
		{
			name: "one second default is valid",
			p: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Timeout: pipeline.DurationSeconds(time.Second),
				},
			},
			want: noIssues,
		},
		{
			name: "sub-second default timeout is invalid",
			p: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Timeout: pipeline.DurationSeconds(250 * time.Millisecond),
				},
			},
			want: []*Issue{
				{Description: pipelineDefaultTimeoutMustBeAtLeastOneSecond},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := EnsurePipelineDefaultTimeoutIsValid(t.Context(), tt.p)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureSecretMappingsHaveKeyForASingleAsset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []*Issue
		wantErr bool
	}{
		{
			name: "secret without key returns issue",
			asset: &pipeline.Asset{
				Secrets: []pipeline.SecretMapping{{SecretKey: "", InjectedKey: "SENTRY_DSN"}},
			},
			want: []*Issue{
				{
					Task:        &pipeline.Asset{Secrets: []pipeline.SecretMapping{{SecretKey: "", InjectedKey: "SENTRY_DSN"}}},
					Description: secretMappingKeyMustExist,
				},
			},
			wantErr: false,
		},
		{
			name: "all secrets have keys",
			asset: &pipeline.Asset{
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "GCP", InjectedKey: "GCP"},
					{SecretKey: "SENTRY_DSN", InjectedKey: ""},
				},
			},
			want:    []*Issue{},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := EnsureSecretMappingsHaveKeyForASingleAsset(t.Context(), &pipeline.Pipeline{}, tt.asset)
			if (err != nil) != tt.wantErr {
				t.Errorf("EnsureSecretMappingsHaveKeyForASingleAsset() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateCrossPipelineURIDependencies(t *testing.T) {
	t.Parallel()

	type args struct {
		pipelines []*pipeline.Pipeline
	}
	tests := []struct {
		name    string
		args    args
		want    []*Issue
		wantErr bool
	}{
		{
			name: "no pipelines returns no issues",
			args: args{
				pipelines: []*pipeline.Pipeline{},
			},
			want: noIssues,
		},
		{
			name: "pipelines with no URI dependencies return no issues",
			args: args{
				pipelines: []*pipeline.Pipeline{
					{
						Name: "pipeline1",
						Assets: []*pipeline.Asset{
							{
								Name: "task1",
								Upstreams: []pipeline.Upstream{
									{Type: "asset", Value: "task2"},
								},
							},
							{
								Name: "task2",
							},
						},
					},
				},
			},
			want: noIssues,
		},
		{
			name: "valid URI dependencies are resolved correctly",
			args: args{
				pipelines: []*pipeline.Pipeline{
					{
						Name: "pipeline1",
						Assets: []*pipeline.Asset{
							{
								Name: "task1",
								Upstreams: []pipeline.Upstream{
									{Type: "uri", Value: "external://dataset1"},
								},
							},
						},
					},
					{
						Name: "pipeline2",
						Assets: []*pipeline.Asset{
							{
								Name: "task2",
								URI:  "external://dataset1",
							},
						},
					},
				},
			},
			want: noIssues,
		},
		{
			name: "missing URI dependencies are reported",
			args: args{
				pipelines: []*pipeline.Pipeline{
					{
						Name: "pipeline1",
						Assets: []*pipeline.Asset{
							{
								Name: "task1",
								Upstreams: []pipeline.Upstream{
									{Type: "uri", Value: "external://missing_dataset"},
									{Type: "uri", Value: "external://another_missing"},
								},
							},
							{
								Name: "task2",
								Upstreams: []pipeline.Upstream{
									{Type: "uri", Value: "external://dataset1"}, // this one exists
								},
							},
						},
					},
					{
						Name: "pipeline2",
						Assets: []*pipeline.Asset{
							{
								Name: "task3",
								URI:  "external://dataset1",
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "task1",
						Upstreams: []pipeline.Upstream{
							{Type: "uri", Value: "external://missing_dataset"},
							{Type: "uri", Value: "external://another_missing"},
						},
					},
					Description: "Cross-pipeline URI dependency 'external://missing_dataset' not found in any available pipeline",
				},
				{
					Task: &pipeline.Asset{
						Name: "task1",
						Upstreams: []pipeline.Upstream{
							{Type: "uri", Value: "external://missing_dataset"},
							{Type: "uri", Value: "external://another_missing"},
						},
					},
					Description: "Cross-pipeline URI dependency 'external://another_missing' not found in any available pipeline",
				},
			},
		},
		{
			name: "empty URI dependencies are reported",
			args: args{
				pipelines: []*pipeline.Pipeline{
					{
						Name: "pipeline1",
						Assets: []*pipeline.Asset{
							{
								Name: "task1",
								Upstreams: []pipeline.Upstream{
									{Type: "uri", Value: ""},
								},
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "task1",
						Upstreams: []pipeline.Upstream{
							{Type: "uri", Value: ""},
						},
					},
					Description: "URI dependency cannot be empty",
				},
			},
		},
		{
			name: "duplicate URIs are reported",
			args: args{
				pipelines: []*pipeline.Pipeline{
					{
						Name: "pipeline1",
						Assets: []*pipeline.Asset{
							{
								Name: "task1",
								URI:  "external://dataset1",
							},
							{
								Name: "task2",
								URI:  "external://dataset1", // duplicate
							},
						},
					},
					{
						Name: "pipeline2",
						Assets: []*pipeline.Asset{
							{
								Name: "task3",
								URI:  "external://dataset1", // another duplicate
							},
						},
					},
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "task1",
						URI:  "external://dataset1",
					},
					Description: "Duplicate URI 'external://dataset1' found across multiple assets: task1, task2, task3",
				},
			},
		},
	}

	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ValidateCrossPipelineURIDependencies(ctx, tt.args.pipelines)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

func TestValidateAssetSeedValidation_CaseInsensitive(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		csvData string
		want    []*Issue
	}{
		{
			name: "case insensitive - lowercase asset, uppercase CSV",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "./test.csv",
				},
				Columns: []pipeline.Column{
					{Name: "name"},
					{Name: "email"},
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			csvData: "NAME,EMAIL\nJohn,john@test.com",
			want:    []*Issue{},
		},
		{
			name: "case insensitive - uppercase asset, lowercase CSV",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "./test.csv",
				},
				Columns: []pipeline.Column{
					{Name: "NAME"},
					{Name: "EMAIL"},
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			csvData: "name,email\nJohn,john@test.com",
			want:    []*Issue{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tempDir := t.TempDir()
			assetDir := filepath.Join(tempDir, "assets")
			require.NoError(t, os.MkdirAll(assetDir, 0o755))

			tt.asset.DefinitionFile.Path = filepath.Join(assetDir, "test.asset.yml")
			csvPath := filepath.Join(assetDir, "test.csv")
			require.NoError(t, os.WriteFile(csvPath, []byte(tt.csvData), 0o644))

			got, err := ValidateAssetSeedValidation(ctx, &pipeline.Pipeline{}, tt.asset)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateAssetSeedValidation_URLSupport(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  []*Issue
	}{
		{
			name: "valid HTTPS URL - should skip local file validation",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "https://example.com/data.csv",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{},
		},
		{
			name: "valid HTTP URL - should skip local file validation",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "http://example.com/data.csv",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{},
		},
		{
			name: "URL with query parameters - should skip local file validation",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{},
		},
		{
			name: "uppercase HTTPS URL - should skip local file validation",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "HTTPS://example.com/data.csv",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{},
		},
		{
			name: "mixed case HTTP URL - should skip local file validation",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "Http://example.com/data.csv",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{},
		},
		{
			name: "empty path - should still error",
			asset: &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": "",
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name: "test_seed",
						Type: "duckdb.seed",
						Parameters: pipeline.ParameterMap{
							"path": "",
						},
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "/test/assets/test.asset.yml",
						},
					},
					Description: "Seed file path is required",
				},
			},
		},
		{
			name: "missing path parameter - should still error",
			asset: &pipeline.Asset{
				Name:       "test_seed",
				Type:       "duckdb.seed",
				Parameters: pipeline.ParameterMap{},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			},
			want: []*Issue{
				{
					Task: &pipeline.Asset{
						Name:       "test_seed",
						Type:       "duckdb.seed",
						Parameters: pipeline.ParameterMap{},
						DefinitionFile: pipeline.TaskDefinitionFile{
							Path: "/test/assets/test.asset.yml",
						},
					},
					Description: "Seed file path is required",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ValidateAssetSeedValidation(ctx, &pipeline.Pipeline{}, tt.asset)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateAssetSeedValidation_InvalidFileType(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmpDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "data.dat"), []byte{}, 0o600))

	asset := &pipeline.Asset{
		Name: "test_seed",
		Type: "duckdb.seed",
		Parameters: pipeline.ParameterMap{
			"path":      "data.dat",
			"file_type": "xml",
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Path: filepath.Join(tmpDir, "asset.yml"),
		},
	}

	issues, err := ValidateAssetSeedValidation(ctx, &pipeline.Pipeline{}, asset)
	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Contains(t, issues[0].Description, `Unsupported seed file_type "xml"`)
}

func TestValidateAssetSeedValidation_NonCSVFormats(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmpDir := t.TempDir()

	// Create empty placeholder files for each supported non-CSV format. The
	// validator should not try to parse them as CSV.
	for _, name := range []string{"data.parquet", "data.jsonl", "data.ndjson", "data.json", "data.avro", "data.dat"} {
		path := filepath.Join(tmpDir, name)
		require.NoError(t, os.WriteFile(path, []byte{}, 0o600))
	}

	tests := []struct {
		name     string
		seedPath string
		fileType string
	}{
		{name: "parquet skips CSV header check", seedPath: "data.parquet"},
		{name: "jsonl skips CSV header check", seedPath: "data.jsonl"},
		{name: "ndjson skips CSV header check", seedPath: "data.ndjson"},
		{name: "json skips CSV header check", seedPath: "data.json"},
		{name: "avro skips CSV header check", seedPath: "data.avro"},
		{name: "file_type=parquet on .dat skips CSV header check", seedPath: "data.dat", fileType: "parquet"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Name: "test_seed",
				Type: "duckdb.seed",
				Parameters: pipeline.ParameterMap{
					"path": tt.seedPath,
				},
				Columns: []pipeline.Column{
					{Name: "id"},
					{Name: "name"},
				},
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: filepath.Join(tmpDir, "asset.yml"),
				},
			}
			if tt.fileType != "" {
				asset.Parameters["file_type"] = tt.fileType
			}

			issues, err := ValidateAssetSeedValidation(ctx, &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			assert.Empty(t, issues, "non-CSV seeds should not produce header/column issues")
		})
	}
}

func TestValidateAssetSeedValidation_SparkCSVOnly(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		seedPath   string
		fileType   string
		wantIssues int
	}{
		{name: "CSV URL is supported", seedPath: "https://example.com/data.csv"},
		{name: "CSV file_type is case insensitive", seedPath: "https://example.com/data.dat", fileType: "CSV"},
		{name: "explicit Parquet file_type is rejected", seedPath: "https://example.com/data.dat", fileType: "parquet", wantIssues: 1},
		{name: "Parquet extension is rejected", seedPath: "https://example.com/data.parquet", wantIssues: 1},
		{name: "non-CSV URL extension before query is rejected", seedPath: "https://example.com/data.json?download=1", wantIssues: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			parameters := pipeline.ParameterMap{"path": tt.seedPath}
			if tt.fileType != "" {
				parameters["file_type"] = tt.fileType
			}
			asset := &pipeline.Asset{
				Name:       "test_seed",
				Type:       pipeline.AssetTypeSparkSeed,
				Parameters: parameters,
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: "/test/assets/test.asset.yml",
				},
			}

			issues, err := ValidateAssetSeedValidation(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			require.Len(t, issues, tt.wantIssues)
			if tt.wantIssues > 0 {
				assert.Equal(t, "Spark seed assets only support CSV files", issues[0].Description)
			}
		})
	}
}

func TestValidateTableSensorTableParameter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		want    []string
		wantErr assert.ErrorAssertionFunc
	}{
		// BigQuery tests
		{
			name: "BigQuery - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
			},
			want:    []string{"BigQuery table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "BigQuery - empty table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "",
				},
			},
			want:    []string{"BigQuery table sensor `table` parameter contains empty components, '' given"},
			wantErr: assert.NoError,
		},
		{
			name: "BigQuery - invalid format (single component)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "dataset",
				},
			},
			want:    []string{"BigQuery table sensor `table` parameter must be in format `dataset.table` or `project.dataset.table`, 'dataset' given"},
			wantErr: assert.NoError,
		},
		{
			name: "BigQuery - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "project.dataset.table.extra",
				},
			},
			want:    []string{"BigQuery table sensor `table` parameter must be in format `dataset.table` or `project.dataset.table`, 'project.dataset.table.extra' given"},
			wantErr: assert.NoError,
		},
		{
			name: "BigQuery - valid dataset.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "dataset.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "BigQuery - valid project.dataset.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "project.dataset.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Snowflake tests
		{
			name: "Snowflake - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSnowflakeTableSensor,
			},
			want:    []string{"Snowflake table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Snowflake - valid single component (table only, db+schema from config)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSnowflakeTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Snowflake - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSnowflakeTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Snowflake - valid database.schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSnowflakeTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "database.schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Databricks tests
		{
			name: "Databricks - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDatabricksTableSensor,
			},
			want:    []string{"Databricks table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Databricks - invalid format (single component)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDatabricksTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{"Databricks table sensor `table` parameter must be in format `schema.table` or `catalog.schema.table`, 'table' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Databricks - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDatabricksTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Databricks - valid catalog.schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDatabricksTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "catalog.schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Spark tests
		{
			name: "Spark - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSparkTableSensor,
			},
			want:    []string{"Spark table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Spark - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSparkTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Spark - valid catalog.schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSparkTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "catalog.schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Athena tests
		{
			name: "Athena - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
			},
			want:    []string{"Athena table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Athena - valid database.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "database.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Athena - valid catalog.database.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "catalog.database.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Athena - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "account.catalog.database.table",
				},
			},
			want:    []string{"Athena table sensor `table` parameter must be in format `table`, `database.table`, or `catalog.database.table`, 'account.catalog.database.table' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Athena - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Athena - table parameter with quote",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeAthenaTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "database.events'--",
				},
			},
			want:    []string{"Athena table sensor `table` parameter must be made of alphanumeric characters, dashes, dots and underscores, \"database.events'--\" given"},
			wantErr: assert.NoError,
		},

		// PostgreSQL tests
		{
			name: "PostgreSQL - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypePostgresTableSensor,
			},
			want:    []string{"PostgreSQL table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "PostgreSQL - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypePostgresTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table.extra",
				},
			},
			want:    []string{"PostgreSQL table sensor `table` parameter must be in format `table` or `schema.table`, 'schema.table.extra' given"},
			wantErr: assert.NoError,
		},
		{
			name: "PostgreSQL - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypePostgresTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "PostgreSQL - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypePostgresTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "PostgreSQL - valid table name with space",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypePostgresTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "public.Order Details",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Redshift tests
		{
			name: "Redshift - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeRedshiftTableSensor,
			},
			want:    []string{"Redshift table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Redshift - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeRedshiftTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Redshift - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeRedshiftTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// MS SQL tests
		{
			name: "MS SQL - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMsSQLTableSensor,
			},
			want:    []string{"MS SQL table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "MS SQL - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMsSQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "MS SQL - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMsSQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// ClickHouse tests
		{
			name: "ClickHouse - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeClickHouseTableSensor,
			},
			want:    []string{"ClickHouse table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "ClickHouse - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeClickHouseTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "database.table.extra",
				},
			},
			want:    []string{"ClickHouse table sensor `table` parameter must be in format `table` or `schema.table`, 'database.table.extra' given"},
			wantErr: assert.NoError,
		},
		{
			name: "ClickHouse - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeClickHouseTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "ClickHouse - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeClickHouseTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// MySQL tests
		{
			name: "MySQL - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMySQLTableSensor,
			},
			want:    []string{"MySQL table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "MySQL - empty table component",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMySQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "analytics.",
				},
			},
			want:    []string{"MySQL table sensor `table` parameter contains empty components, 'analytics.' given"},
			wantErr: assert.NoError,
		},
		{
			name: "MySQL - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMySQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "analytics.sales.daily",
				},
			},
			want:    []string{"MySQL table sensor `table` parameter must be in format `table` or `schema.table`, 'analytics.sales.daily' given"},
			wantErr: assert.NoError,
		},
		{
			name: "MySQL - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMySQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "orders",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "MySQL - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeMySQLTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "analytics.orders",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Doris - invalid format (too many components)",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDorisTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "analytics.sales.daily",
				},
			},
			want:    []string{"Doris table sensor `table` parameter must be in format `table` or `schema.table`, 'analytics.sales.daily' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Doris - valid database.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeDorisTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "analytics.orders",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Synapse tests
		{
			name: "Synapse - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSynapseTableSensor,
			},
			want:    []string{"Synapse table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Synapse - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSynapseTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Synapse - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeSynapseTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "schema.table",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Non-table sensor asset types (should be skipped)
		{
			name: "Non-table sensor asset type is skipped",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryQuery,
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Edge cases
		{
			name: "Empty components in table name",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "dataset..table",
				},
			},
			want:    []string{"BigQuery table sensor `table` parameter contains empty components, 'dataset..table' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Leading/trailing dots",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": ".dataset.table",
				},
			},
			want:    []string{"BigQuery table sensor `table` parameter contains empty components, '.dataset.table' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Valid table name characters",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeBigqueryTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "my-project.data_set.table-name",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},

		// Fabric tests
		{
			name: "Fabric - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
			},
			want:    []string{"Fabric table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric - empty table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "",
				},
			},
			want:    []string{"Fabric table sensor `table` parameter contains empty components, '' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric - too many components",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "database.schema.table.extra",
				},
			},
			want:    []string{"Fabric table sensor `table` parameter must be in format `table`, `schema.table`, or `database.schema.table`, 'database.schema.table.extra' given"},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric - valid table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "events",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "raw.events",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric - valid database.schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensor,
				Parameters: pipeline.ParameterMap{
					"table": "warehouse.raw.events",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric legacy - no table parameter",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensorLegacy,
			},
			want:    []string{"Fabric table sensor requires a `table` parameter"},
			wantErr: assert.NoError,
		},
		{
			name: "Fabric legacy - valid schema.table format",
			asset: &pipeline.Asset{
				Name: "task1",
				Type: pipeline.AssetTypeFabricTableSensorLegacy,
				Parameters: pipeline.ParameterMap{
					"table": "raw.events",
				},
			},
			want:    []string{},
			wantErr: assert.NoError,
		},
	}

	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}
			got, err := CallFuncForEveryAsset(ValidateTableSensorTableParameter)(ctx, p)
			if !tt.wantErr(t, err) {
				return
			}

			// Convert issues to strings for comparison
			if tt.want != nil {
				gotMessages := make([]string, len(got))
				for i, issue := range got {
					gotMessages[i] = issue.Description
				}
				assert.Equal(t, tt.want, gotMessages)
			} else {
				assert.Equal(t, []*Issue{}, got)
			}
		})
	}
}

func TestValidateUnknownYAMLFields_Pipeline(t *testing.T) {
	t.Parallel()

	t.Run("no definition file path returns no issues", func(t *testing.T) {
		t.Parallel()
		v := validateUnknownYAMLFields{fs: afero.NewMemMapFs()}
		issues, err := v.ValidatePipeline(t.Context(), &pipeline.Pipeline{})
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	tests := []struct {
		name     string
		yaml     string
		hasIssue bool
	}{
		{
			name: "valid pipeline with known fields",
			yaml: `name: test-pipeline
schedule: daily
start_date: "2024-01-01"
`,
			hasIssue: false,
		},
		{
			name: "unknown top-level field",
			yaml: `name: test-pipeline
unknown_field: some-value
`,
			hasIssue: true,
		},
		{
			name: "unknown nested field in notifications",
			yaml: `name: test-pipeline
notifications:
  slack:
    - channel: test
      unknown_nested: true
`,
			hasIssue: true,
		},
		{
			name:     "empty pipeline file",
			yaml:     "{}",
			hasIssue: false,
		},
		{
			name:     "truly empty file",
			yaml:     "",
			hasIssue: false,
		},
		{
			name: "type mismatch is not reported as unknown field",
			yaml: `name: [1, 2, 3]
`,
			hasIssue: false,
		},
	}

	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fs := afero.NewMemMapFs()
			pipelinePath := "/test/pipeline.yml"
			err := afero.WriteFile(fs, pipelinePath, []byte(tt.yaml), 0o644)
			require.NoError(t, err)

			v := validateUnknownYAMLFields{fs: fs}
			p := &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Name: "pipeline.yml",
					Path: pipelinePath,
				},
			}

			issues, err := v.ValidatePipeline(ctx, p)
			require.NoError(t, err)

			if tt.hasIssue {
				assert.NotEmpty(t, issues)
			} else {
				assert.Empty(t, issues)
			}
		})
	}
}

func TestValidateUnknownYAMLFields_Asset(t *testing.T) {
	t.Parallel()

	t.Run("no definition file path returns no issues", func(t *testing.T) {
		t.Parallel()
		v := validateUnknownYAMLFields{fs: afero.NewMemMapFs()}
		issues, err := v.ValidateAsset(t.Context(), &pipeline.Pipeline{}, &pipeline.Asset{})
		require.NoError(t, err)
		assert.Empty(t, issues)
	})

	tests := []struct {
		name     string
		yaml     string
		defType  pipeline.TaskDefinitionType
		hasIssue bool
	}{
		{
			name: "valid asset yaml",
			yaml: `name: test-asset
type: bq.sql
materialization:
  type: table
  strategy: merge
`,
			defType:  pipeline.YamlTask,
			hasIssue: false,
		},
		{
			name: "unknown top-level field in asset",
			yaml: `name: test-asset
type: bq.sql
some_unknown: value
`,
			defType:  pipeline.YamlTask,
			hasIssue: true,
		},
		{
			name: "unknown nested field in materialization",
			yaml: `name: test-asset
type: bq.sql
materialization:
  type: table
  unknown_mat_field: value
`,
			defType:  pipeline.YamlTask,
			hasIssue: true,
		},
		{
			name: "valid asset with columns",
			yaml: `name: test-asset
type: bq.sql
columns:
  - name: id
    type: integer
    checks:
      - name: not_null
`,
			defType:  pipeline.YamlTask,
			hasIssue: false,
		},
	}

	ctx := t.Context()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fs := afero.NewMemMapFs()
			assetPath := "/test/assets/task.yml"

			err := afero.WriteFile(fs, assetPath, []byte(tt.yaml), 0o644)
			require.NoError(t, err)

			v := validateUnknownYAMLFields{fs: fs}
			p := &pipeline.Pipeline{}
			asset := &pipeline.Asset{
				DefinitionFile: pipeline.TaskDefinitionFile{
					Name: "task.yml",
					Path: assetPath,
					Type: tt.defType,
				},
			}

			issues, err := v.ValidateAsset(ctx, p, asset)
			require.NoError(t, err)

			if tt.hasIssue {
				assert.NotEmpty(t, issues)
			} else {
				assert.Empty(t, issues)
			}
		})
	}
}

func TestEnsureAssetNotificationsAreValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  []*Issue
	}{
		{
			name:  "no notifications, no issues",
			asset: &pipeline.Asset{},
			want:  noIssues,
		},
		{
			name: "valid asset-level slack channel",
			asset: &pipeline.Asset{
				Notifications: &pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: "#alerts"}},
				},
			},
			want: noIssues,
		},
		{
			name: "empty asset-level slack channel",
			asset: &pipeline.Asset{
				Notifications: &pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: ""}},
				},
			},
			want: []*Issue{{Description: slackChannelEmpty}},
		},
		{
			name: "duplicate asset-level slack channel",
			asset: &pipeline.Asset{
				Notifications: &pipeline.Notifications{
					Slack: []pipeline.SlackNotification{{Channel: "#alerts"}, {Channel: "alerts"}},
				},
			},
			want: []*Issue{{Description: slackChannelNotUnique}},
		},
		{
			name: "empty asset-level ms teams connection",
			asset: &pipeline.Asset{
				Notifications: &pipeline.Notifications{
					MSTeams: []pipeline.MSTeamsNotification{{Connection: ""}},
				},
			},
			want: []*Issue{{Description: msTeamsConnectionEmpty}},
		},
		{
			name: "duplicate asset-level discord connection",
			asset: &pipeline.Asset{
				Notifications: &pipeline.Notifications{
					Discord: []pipeline.DiscordNotification{{Connection: "dc"}, {Connection: "dc"}},
				},
			},
			want: []*Issue{{Description: discordConnectionNotUnique}},
		},
		{
			name: "custom check with empty slack channel",
			asset: &pipeline.Asset{
				CustomChecks: []pipeline.CustomCheck{{
					Name:          "my_check",
					Notifications: &pipeline.Notifications{Slack: []pipeline.SlackNotification{{Channel: ""}}},
				}},
			},
			want: []*Issue{{Description: slackChannelEmpty, Context: []string{"custom_check:my_check"}}},
		},
		{
			name: "custom check with duplicate ms teams connection",
			asset: &pipeline.Asset{
				CustomChecks: []pipeline.CustomCheck{{
					Name: "my_check",
					Notifications: &pipeline.Notifications{MSTeams: []pipeline.MSTeamsNotification{
						{Connection: "hook"}, {Connection: "hook"},
					}},
				}},
			},
			want: []*Issue{{Description: msTeamsConnectionNotUnique, Context: []string{"custom_check:my_check"}}},
		},
		{
			name: "column check with empty discord connection",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{{
					Name: "email",
					Checks: []pipeline.ColumnCheck{{
						Name:          "not_null",
						Notifications: &pipeline.Notifications{Discord: []pipeline.DiscordNotification{{Connection: ""}}},
					}},
				}},
			},
			want: []*Issue{{Description: discordConnectionEmpty, Context: []string{"email.not_null"}}},
		},
		{
			name: "column check with duplicate slack channel",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{{
					Name: "age",
					Checks: []pipeline.ColumnCheck{{
						Name: "positive",
						Notifications: &pipeline.Notifications{Slack: []pipeline.SlackNotification{
							{Channel: "#alerts"}, {Channel: "#alerts"},
						}},
					}},
				}},
			},
			want: []*Issue{{Description: slackChannelNotUnique, Context: []string{"age.positive"}}},
		},
		{
			name: "custom check with no notifications is fine",
			asset: &pipeline.Asset{
				CustomChecks: []pipeline.CustomCheck{{Name: "my_check"}},
			},
			want: noIssues,
		},
		{
			name: "column check with no notifications is fine",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{{
					Name:   "id",
					Checks: []pipeline.ColumnCheck{{Name: "not_null"}},
				}},
			},
			want: noIssues,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := EnsureAssetNotificationsAreValid(context.Background(), &pipeline.Pipeline{}, tt.asset)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEnsureTimeIntervalIsValidForAssetWithPipelineMacros(t *testing.T) {
	t.Parallel()

	startDate := time.Date(2026, time.August, 24, 0, 0, 0, 0, time.UTC)
	endDate := time.Date(2026, time.August, 24, 23, 59, 59, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

	asset := &pipeline.Asset{Name: "dataset.table"}
	pl := &pipeline.Pipeline{
		Name:   "test-pipeline",
		Assets: []*pipeline.Asset{asset},
		Macros: []pipeline.Macro{
			`{% macro identity(value) %}{{ value }}{% endmacro %}`,
		},
	}

	issues, err := EnsureTimeIntervalIsValidForAsset(ctx, pl, asset)

	require.NoError(t, err)
	assert.Empty(t, issues)
}

func TestEnsureTimeIntervalIsValidForAssetReportsBrokenPipelineMacros(t *testing.T) {
	t.Parallel()

	startDate := time.Date(2026, time.August, 24, 0, 0, 0, 0, time.UTC)
	endDate := time.Date(2026, time.August, 24, 23, 59, 59, 0, time.UTC)
	ctx := context.WithValue(t.Context(), pipeline.RunConfigStartDate, startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, "test-run-id")

	asset := &pipeline.Asset{Name: "dataset.table"}
	pl := &pipeline.Pipeline{
		Name:   "test-pipeline",
		Assets: []*pipeline.Asset{asset},
		Macros: []pipeline.Macro{`{{ some_macro() }}`},
	}

	issues, err := EnsureTimeIntervalIsValidForAsset(ctx, pl, asset)

	require.NoError(t, err)
	require.Len(t, issues, 1)
	assert.Same(t, asset, issues[0].Task)
	assert.Equal(t, "failed to render the time interval for asset dataset.table: 'some_macro' is not callable, make sure it is a defined macro or function", issues[0].Description)
}

func TestTimeGranularityColumnTypeMismatchRule(t *testing.T) {
	t.Parallel()

	const ruleName = "time-granularity-matches-column-type"
	findRule := func(excludeWarnings bool) Rule {
		rules, err := GetRules(afero.NewMemMapFs(), nil, excludeWarnings, nil, false)
		require.NoError(t, err)
		for _, rule := range rules {
			if rule.Name() == ruleName {
				return rule
			}
		}
		return nil
	}
	rule := findRule(false)
	require.NotNil(t, rule)
	assert.Equal(t, ValidatorSeverityWarning, rule.GetSeverity())
	assert.Nil(t, findRule(true), "live run validation excludes warning rules")

	const useTimestamp = "Set 'time_granularity' to 'timestamp'"
	const useDate = "Set 'time_granularity' to 'date'"
	tests := []struct {
		name        string
		assetType   pipeline.AssetType
		strategy    pipeline.MaterializationStrategy
		key         string
		granularity pipeline.MaterializationTimeGranularity
		columnType  string
		want        string
	}{
		{name: "date on TIMESTAMP", granularity: "date", columnType: "TIMESTAMP", want: useTimestamp},
		{name: "date on zoned timestamp", granularity: "date", columnType: "timestamp(6) with time zone", want: useTimestamp},
		{name: "date on TIMESTAMP_NTZ", granularity: "date", columnType: "TIMESTAMP_NTZ", want: useTimestamp},
		{name: "date on DATETIME", granularity: "date", columnType: "DATETIME", want: useTimestamp},
		{name: "date on smalldatetime", granularity: "date", columnType: "smalldatetime", want: useTimestamp},
		{name: "date on nullable DateTime64", assetType: pipeline.AssetTypeClickHouse, granularity: "date", columnType: "Nullable(DateTime64(3, 'UTC'))", want: useTimestamp},
		{name: "key in another case", key: "TS", granularity: "date", columnType: "TIMESTAMP", want: useTimestamp},
		{name: "date on DATE", granularity: "date", columnType: "DATE"},
		{name: "timestamp on TIMESTAMP", granularity: "timestamp", columnType: "TIMESTAMP"},
		{name: "timestamp on DATE in MySQL", assetType: pipeline.AssetTypeMySQLQuery, granularity: "timestamp", columnType: "DATE", want: useDate},
		{name: "timestamp on nullable Date in ClickHouse", assetType: pipeline.AssetTypeClickHouse, granularity: "timestamp", columnType: "Nullable(Date)", want: useDate},
		{name: "timestamp on DATETIME in MySQL", assetType: pipeline.AssetTypeMySQLQuery, granularity: "timestamp", columnType: "DATETIME"},
		{name: "timestamp on DATE where bounds are cut to dates", assetType: pipeline.AssetTypeDuckDBQuery, granularity: "timestamp", columnType: "DATE"},
		{name: "type not declared", granularity: "date"},
		{name: "column not declared", key: "other", granularity: "date", columnType: "TIMESTAMP"},
		{name: "type without a time", granularity: "date", columnType: "STRING"},
		{name: "another strategy", strategy: pipeline.MaterializationStrategyDeleteInsert, granularity: "date", columnType: "TIMESTAMP"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "dataset.events",
				Type: cmp.Or(tt.assetType, pipeline.AssetTypeBigqueryQuery),
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        cmp.Or(tt.strategy, pipeline.MaterializationStrategyTimeInterval),
					IncrementalKey:  cmp.Or(tt.key, "ts"),
					TimeGranularity: tt.granularity,
				},
				Columns: []pipeline.Column{{Name: "ts", Type: tt.columnType}},
			}

			issues, err := rule.ValidateAsset(t.Context(), &pipeline.Pipeline{}, asset)
			require.NoError(t, err)
			if tt.want == "" {
				assert.Empty(t, issues)
				return
			}
			require.Len(t, issues, 1)
			assert.Same(t, asset, issues[0].Task)
			assert.Contains(t, issues[0].Description, tt.want)
		})
	}
}

type staticConnectionTypes map[string]string

func (s staticConnectionTypes) GetConnectionType(name string) string { return s[name] }

func TestValidateInferenceCheckPlatform(t *testing.T) {
	t.Parallel()

	validator := ValidateInferenceCheckPlatform(staticConnectionTypes{"wh": "duckdb", "my": "mysql"})
	newAsset := func(connection string, checks bool) *pipeline.Asset {
		asset := &pipeline.Asset{Name: "enriched", Type: pipeline.AssetTypeInference, Connection: connection}
		if checks {
			asset.Columns = []pipeline.Column{{Name: "id", Checks: []pipeline.ColumnCheck{{Name: "not_null"}}}}
		}
		return asset
	}

	tests := []struct {
		name       string
		asset      *pipeline.Asset
		wantIssues int
	}{
		{name: "supported platform", asset: newAsset("wh", true)},
		{name: "unsupported platform", asset: newAsset("my", true), wantIssues: 1},
		{name: "unsupported platform without checks", asset: newAsset("my", false)},
		{name: "unknown connection is left to other rules", asset: newAsset("missing", true)},
		{name: "non-inference asset", asset: &pipeline.Asset{Type: pipeline.AssetTypeIngestr, Connection: "my", CustomChecks: []pipeline.CustomCheck{{Name: "c"}}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			issues, err := validator(t.Context(), &pipeline.Pipeline{}, tt.asset)
			require.NoError(t, err)
			assert.Len(t, issues, tt.wantIssues)
		})
	}
}
