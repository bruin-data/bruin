package pipeline_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/cmd"
	"github.com/bruin-data/bruin/pkg/date"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/glossary"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type glossaryReader interface {
	GetEntities(pathToPipeline string) ([]*glossary.Entity, error)
}

type mockGlossaryReader struct {
	entities []*glossary.Entity
	err      error
}

func (m *mockGlossaryReader) GetEntities(pathToPipeline string) ([]*glossary.Entity, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.entities, nil
}

func sqlQueryAssetTypes() []pipeline.AssetType {
	return []pipeline.AssetType{
		pipeline.AssetTypeAthenaQuery,
		pipeline.AssetTypeBigqueryQuery,
		pipeline.AssetTypeClickHouse,
		pipeline.AssetTypeDatabricksQuery,
		pipeline.AssetTypeDorisQuery,
		pipeline.AssetTypeDremioQuery,
		pipeline.AssetTypeDuckDBQuery,
		pipeline.AssetTypeFabricQuery,
		pipeline.AssetTypeFabricSparkQuery,
		pipeline.AssetTypeFabricQueryLegacy,
		pipeline.AssetTypeMotherduckQuery,
		pipeline.AssetTypeMsSQLQuery,
		pipeline.AssetTypeMySQLQuery,
		pipeline.AssetTypeOracleQuery,
		pipeline.AssetTypePostgresQuery,
		pipeline.AssetTypeRedshiftQuery,
		pipeline.AssetTypeSailQuery,
		pipeline.AssetTypeSparkQuery,
		pipeline.AssetTypeSnowflakeQuery,
		pipeline.AssetTypeStarRocksQuery,
		pipeline.AssetTypeSynapseQuery,
		pipeline.AssetTypeTrinoQuery,
		pipeline.AssetTypeVerticaQuery,
	}
}

func TestIsSQLAssetTypeCoversQueryAssets(t *testing.T) {
	t.Parallel()

	for _, assetType := range sqlQueryAssetTypes() {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()
			require.True(t, pipeline.IsSQLAssetType(assetType))
		})
	}

	for _, assetType := range []pipeline.AssetType{
		pipeline.AssetTypePython,
		pipeline.AssetTypeBigquerySeed,
		pipeline.AssetTypeStarRocks,
	} {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()
			require.False(t, pipeline.IsSQLAssetType(assetType))
		})
	}
}

func TestGetMajorityAssetTypesFromSQLAssetsCoversQueryAssets(t *testing.T) {
	t.Parallel()

	for _, assetType := range sqlQueryAssetTypes() {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()
			pl := &pipeline.Pipeline{
				Assets: []*pipeline.Asset{{Type: assetType}},
			}

			require.Equal(t, assetType, pl.GetMajorityAssetTypesFromSQLAssets(pipeline.AssetTypeBigqueryQuery))
		})
	}
}

func TestParameterMapGetString(t *testing.T) {
	t.Parallel()

	params := pipeline.ParameterMap{
		"string": "value",
		"int":    3,
		"float":  1.5,
		"bool":   true,
		"nested": map[string]interface{}{"key": "value"},
		"list":   []interface{}{"value"},
		"nil":    nil,
	}

	got, ok := params.GetString("string")
	require.True(t, ok)
	assert.Equal(t, "value", got)

	got, ok = params.GetString("int")
	require.True(t, ok)
	assert.Equal(t, "3", got)

	got, ok = params.GetString("float")
	require.True(t, ok)
	assert.Equal(t, "1.5", got)

	got, ok = params.GetString("bool")
	require.True(t, ok)
	assert.Equal(t, "true", got)

	_, ok = params.GetString("nested")
	assert.False(t, ok)

	_, ok = params.GetString("list")
	assert.False(t, ok)

	_, ok = params.GetString("nil")
	assert.False(t, ok)

	_, ok = params.GetString("missing")
	assert.False(t, ok)
}

func TestAssetFullRefresh(t *testing.T) {
	t.Parallel()

	trueValue := true
	tests := []struct {
		name                string
		asset               *pipeline.Asset
		runFullRefresh      bool
		expectedRequested   bool
		expectedFullRefresh bool
	}{
		{
			name:                "disabled by default",
			asset:               &pipeline.Asset{},
			expectedRequested:   false,
			expectedFullRefresh: false,
		},
		{
			name: "enabled by a boolean asset parameter",
			asset: &pipeline.Asset{Parameters: pipeline.ParameterMap{
				"full_refresh": true,
			}},
			expectedRequested:   true,
			expectedFullRefresh: true,
		},
		{
			name: "enabled by a string asset parameter",
			asset: &pipeline.Asset{Parameters: pipeline.ParameterMap{
				"full_refresh": "true",
			}},
			expectedRequested:   true,
			expectedFullRefresh: true,
		},
		{
			name: "false asset parameter does not disable the run flag",
			asset: &pipeline.Asset{Parameters: pipeline.ParameterMap{
				"full_refresh": false,
			}},
			runFullRefresh:      true,
			expectedRequested:   true,
			expectedFullRefresh: true,
		},
		{
			name: "invalid asset parameter is ignored",
			asset: &pipeline.Asset{Parameters: pipeline.ParameterMap{
				"full_refresh": "sometimes",
			}},
			expectedRequested:   false,
			expectedFullRefresh: false,
		},
		{
			name: "restriction wins over an asset parameter",
			asset: &pipeline.Asset{
				Parameters:        pipeline.ParameterMap{"full_refresh": true},
				RefreshRestricted: &trueValue,
			},
			expectedRequested:   true,
			expectedFullRefresh: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.expectedRequested, tt.asset.FullRefreshRequested(tt.runFullRefresh))
			assert.Equal(t, tt.expectedFullRefresh, tt.asset.FullRefreshEnabled(tt.runFullRefresh))
		})
	}
}

func TestAssetParametersYAMLSupportStructuredValues(t *testing.T) {
	t.Parallel()

	var asset pipeline.Asset
	err := yaml.Unmarshal([]byte(`
name: structured-params
type: duckdb.sql
parameters:
  string: value
  count: 3
  enabled: true
  nested:
    key: value
  list:
    - one
    - 2
`), &asset)
	require.NoError(t, err)

	assert.Equal(t, "value", asset.Parameters["string"])
	assert.Equal(t, 3, asset.Parameters["count"])
	assert.Equal(t, true, asset.Parameters["enabled"])
	nested, ok := asset.Parameters["nested"].(pipeline.ParameterMap)
	require.True(t, ok)
	assert.Equal(t, map[string]interface{}{"key": "value"}, map[string]interface{}(nested))
	assert.Equal(t, []interface{}{"one", 2}, asset.Parameters["list"])
}

func Test_pipelineBuilder_CreatePipelineFromPath(t *testing.T) {
	t.Parallel()

	type fields struct {
		tasksDirectoryName string
		yamlTaskCreator    pipeline.TaskCreator
		commentTaskCreator pipeline.TaskCreator
	}
	type args struct {
		pathToPipeline string
	}

	asset1 := &pipeline.Asset{
		ID:          "943be81e20336c53de2c8ab40991839ca3b88bcb4f854f03cdbd69825eb369b6",
		URI:         "postgres://host:port/db",
		Name:        "task1",
		Description: "This is a hello world task",
		Type:        "bash",
		ExecutableFile: pipeline.ExecutableFile{
			Name:    "task.yml",
			Path:    path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/task1/task.yml"),
			Content: mustReadRaw(t, "testdata/pipeline/first-pipeline/tasks/task1/task.yml"),
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Name: "task.yml",
			Path: path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/task1/task.yml"),
			Type: pipeline.YamlTask,
		},
		Parameters: pipeline.ParameterMap{
			"param1": "value1",
			"param2": "value2",
		},
		Connection: "conn1",
		Secrets: []pipeline.SecretMapping{
			{SecretKey: "conn1", InjectedKey: "conn1"},
		},
		Upstreams: []pipeline.Upstream{
			{
				Type:    "asset",
				Value:   "gcs-to-bq",
				Columns: make([]pipeline.DependsColumn, 0),
				Mode:    pipeline.UpstreamModeFull,
			},
		},
		Columns:      make([]pipeline.Column, 0),
		CustomChecks: make([]pipeline.CustomCheck, 0),
	}

	asset2 := &pipeline.Asset{
		ID:   "c69409a1840ddb3639a4acbaaec46c238c63b6431cc74ee5254b6dcef7b88c4b",
		Name: "second-task",
		Type: "bq.transfer",
		Parameters: pipeline.ParameterMap{
			"transfer_config_id": "some-uuid",
			"project_id":         "a-new-project-id",
			"location":           "europe-west1",
		},
		ExecutableFile: pipeline.ExecutableFile{
			Name:    "task.yaml",
			Path:    path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/task2/task.yaml"),
			Content: mustReadWithoutReplacement(t, "testdata/pipeline/first-pipeline/tasks/task2/task.yaml"),
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Name: "task.yaml",
			Path: path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/task2/task.yaml"),
			Type: pipeline.YamlTask,
		},
		Upstreams:    []pipeline.Upstream{},
		Columns:      make([]pipeline.Column, 0),
		Secrets:      []pipeline.SecretMapping{},
		CustomChecks: make([]pipeline.CustomCheck, 0),
	}

	asset3 := &pipeline.Asset{
		ID:          "21f2fa1b09d584a6b4fe30cd82b4540b769fd777da7c547353386e2930291ef9",
		Name:        "some-python-task",
		Description: "some description goes here",
		Type:        "python",
		ExecutableFile: pipeline.ExecutableFile{
			Name:    "test.py",
			Path:    path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/test.py"),
			Content: "print('hello world')",
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Name: "test.py",
			Path: path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/test.py"),
			Type: pipeline.CommentTask,
		},
		Parameters: pipeline.ParameterMap{
			"param1": "first-parameter",
			"param2": "second-parameter",
			"param3": "third-parameter",
		},
		Connection: "first-connection",
		Secrets: []pipeline.SecretMapping{
			{SecretKey: "first-connection", InjectedKey: "first-connection"},
		},
		Upstreams: []pipeline.Upstream{
			{Type: "asset", Value: "task1", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task2", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task3", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task4", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task5", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task3", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
		},
		Columns:      make([]pipeline.Column, 0),
		CustomChecks: make([]pipeline.CustomCheck, 0),
	}
	asset3.AddUpstream(asset1)
	asset1.AddDownstream(asset3)

	asset4 := &pipeline.Asset{
		ID:          "5812ba61bb0f08ce192bf074c9de21c19355e08cd52e75d008bbff59e5729e5b",
		Name:        "some-sql-task",
		Description: "some description goes here",
		Type:        "bq.sql",
		ExecutableFile: pipeline.ExecutableFile{
			Name:    "test.sql",
			Path:    path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/test.sql"),
			Content: "select *\nfrom foo;",
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Name: "test.sql",
			Path: path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/tasks/test.sql"),
			Type: pipeline.CommentTask,
		},
		Parameters: pipeline.ParameterMap{
			"param1": "first-parameter",
			"param2": "second-parameter",
		},
		Connection: "conn2",
		Secrets: []pipeline.SecretMapping{
			{SecretKey: "conn2", InjectedKey: "conn2"},
		},
		Upstreams: []pipeline.Upstream{
			{Type: "asset", Value: "task1", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task2", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task3", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task4", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task5", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
			{Type: "asset", Value: "task3", Columns: make([]pipeline.DependsColumn, 0), Mode: pipeline.UpstreamModeFull},
		},
		Columns:      make([]pipeline.Column, 0),
		CustomChecks: make([]pipeline.CustomCheck, 0),
	}
	asset4.AddUpstream(asset1)
	asset1.AddDownstream(asset4)

	expectedPipeline := &pipeline.Pipeline{
		Name:     "first-pipeline",
		LegacyID: "first-pipeline",
		Schedule: "",
		DefinitionFile: pipeline.DefinitionFile{
			Name: "pipeline.yml",
			Path: path.AbsPathForTests(t, "testdata/pipeline/first-pipeline/pipeline.yml"),
		},

		DefaultConnections: map[string]string{
			"slack":           "slack-connection",
			"gcpConnectionId": "gcp-connection-id-here",
		},
		Retries: ptrInt(3),
		Assets:  []*pipeline.Asset{asset1, asset2, asset3, asset4},
	}
	fs := afero.NewOsFs()
	tests := []struct {
		name    string
		fields  fields
		args    args
		want    *pipeline.Pipeline
		wantErr bool
	}{
		{
			name: "missing path should error",
			fields: fields{
				tasksDirectoryName: "tasks",
			},
			args: args{
				pathToPipeline: "testdata/some/path/that/doesnt/exist",
			},
			wantErr: true,
		},
		{
			name: "should create pipeline from path",
			fields: fields{
				tasksDirectoryName: "tasks",
				commentTaskCreator: pipeline.CreateTaskFromFileComments(fs),
				yamlTaskCreator:    pipeline.CreateTaskFromYamlDefinition(fs),
			},
			args: args{
				pathToPipeline: "testdata/pipeline/first-pipeline",
			},
			want:    expectedPipeline,
			wantErr: false,
		},
		{
			name: "should create pipeline from path even if pipeline.yml is given as a path",
			fields: fields{
				tasksDirectoryName: "tasks",
				commentTaskCreator: pipeline.CreateTaskFromFileComments(fs),
				yamlTaskCreator:    pipeline.CreateTaskFromYamlDefinition(fs),
			},
			args: args{
				pathToPipeline: "testdata/pipeline/first-pipeline/pipeline.yml",
			},
			want:    expectedPipeline,
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builderConfig := pipeline.BuilderConfig{
				PipelineFileName:    []string{"pipeline.yml"},
				TasksDirectoryNames: []string{tt.fields.tasksDirectoryName},
				TasksFileSuffixes:   []string{"task.yml", "task.yaml"},
			}

			p := pipeline.NewBuilder(builderConfig, tt.fields.yamlTaskCreator, tt.fields.commentTaskCreator, fs, nil, nil)

			got, err := p.CreatePipelineFromPath(t.Context(), tt.args.pathToPipeline, pipeline.WithMutate())
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			if tt.want == nil {
				return
			}

			assert.Equal(t, tt.want.Name, got.Name)
			assert.Equal(t, tt.want.LegacyID, got.LegacyID)
			assert.Equal(t, tt.want.Schedule, got.Schedule)
			assert.Equal(t, tt.want.DefinitionFile, got.DefinitionFile)
			assert.Equal(t, tt.want.DefaultConnections, got.DefaultConnections)
			assert.Equal(t, tt.want.Retries, got.Retries)

			for i, asset := range tt.want.Assets {
				gotAsset := got.Assets[i]
				assert.EqualExportedValues(t, *asset, *gotAsset)

				gotAssetUpstreams := gotAsset.GetUpstream()
				assert.Len(t, gotAssetUpstreams, len(asset.GetUpstream()))
				for upstreamIdx, u := range asset.GetUpstream() {
					assert.EqualExportedValues(t, *u, *gotAssetUpstreams[upstreamIdx])
				}

				gotAssetDownstreams := gotAsset.GetDownstream()
				assert.Len(t, gotAssetDownstreams, len(asset.GetDownstream()))
				for idx, d := range asset.GetDownstream() {
					assert.EqualExportedValues(t, *d, *gotAssetDownstreams[idx])
				}
			}
		})
	}
}

func Test_pipelineBuilder_RegistersInferenceInputAssetDependency(t *testing.T) {
	t.Parallel()

	build := func(t *testing.T, assets map[string]string) (*pipeline.Pipeline, error) {
		t.Helper()
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte("name: inference-dependencies\n"), 0o644))
		assetsDir := filepath.Join(dir, "assets")
		require.NoError(t, os.Mkdir(assetsDir, 0o755))
		for filename, definition := range assets {
			require.NoError(t, os.WriteFile(filepath.Join(assetsDir, filename), []byte(definition), 0o644))
		}

		fs := afero.NewOsFs()
		builder := pipeline.NewBuilder(pipeline.BuilderConfig{
			PipelineFileName:    []string{"pipeline.yml"},
			TasksDirectoryNames: []string{"assets"},
			TasksFileSuffixes:   []string{"asset.yml"},
		}, pipeline.CreateTaskFromYamlDefinition(fs), nil, fs, nil, nil)
		return builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	}

	t.Run("missing dependency", func(t *testing.T) {
		t.Parallel()
		_, err := build(t, map[string]string{
			"inference.asset.yml": "name: prediction\ntype: inference\nparameters:\n  input_asset: missing\n",
		})
		require.EqualError(t, err, `inference input_asset "missing" does not exist in pipeline`)
	})

	t.Run("self dependency", func(t *testing.T) {
		t.Parallel()
		_, err := build(t, map[string]string{
			"inference.asset.yml": "name: prediction\ntype: inference\nparameters:\n  input_asset: prediction\n",
		})
		require.EqualError(t, err, `inference input_asset "prediction" cannot reference itself`)
	})

	t.Run("does not duplicate an explicit dependency", func(t *testing.T) {
		t.Parallel()
		got, err := build(t, map[string]string{
			"source.asset.yml":    "name: source\ntype: python\n",
			"inference.asset.yml": "name: prediction\ntype: inference\ndepends:\n  - source\nparameters:\n  input_asset: source\n",
		})
		require.NoError(t, err)
		prediction := got.GetAssetByName("prediction")
		require.Len(t, prediction.Upstreams, 1)
		require.Len(t, prediction.GetUpstream(), 1)
		assert.Equal(t, "source", prediction.GetUpstream()[0].Name)
	})

	t.Run("adds inferred dependency to asset ordering graph", func(t *testing.T) {
		t.Parallel()
		got, err := build(t, map[string]string{
			"source.asset.yml":    "name: source\ntype: python\n",
			"inference.asset.yml": "name: prediction\ntype: inference\nparameters:\n  input_asset: source\n",
			"consumer.asset.yml":  "name: consumer\ntype: python\ndepends:\n  - prediction\n",
		})
		require.NoError(t, err)
		source := got.GetAssetByName("source")
		prediction := got.GetAssetByName("prediction")
		consumer := got.GetAssetByName("consumer")
		require.Equal(t, []*pipeline.Asset{source}, prediction.GetUpstream())
		assert.Contains(t, source.GetDownstream(), prediction)
		require.Equal(t, []*pipeline.Asset{prediction}, consumer.GetUpstream())
		assert.Equal(t, []*pipeline.Asset{prediction, source}, consumer.GetFullUpstream())
	})
}

func Test_Builder_ParseGitMetadata(t *testing.T) {
	t.Parallel()
	commit, err := git.CurrentCommit("testdata/git-metadata/")
	if err != nil {
		t.Errorf("error getting commit: %v", err)
		return
	}
	builder := pipeline.NewBuilder(pipeline.BuilderConfig{
		PipelineFileName: []string{"pipeline.yaml"},
	}, nil, nil, afero.NewOsFs(), nil, nil)

	pipeline, err := builder.CreatePipelineFromPath(
		t.Context(),
		"testdata/git-metadata",
		pipeline.WithMutate(),
		pipeline.WithGitMetadata(),
	)
	if err != nil {
		t.Errorf("error creating pipeline: %v", err)
		return
	}
	assert.Equal(t, "git-metadata", pipeline.LegacyID)
	assert.Equal(t, commit, pipeline.Commit)
}

func Test_Builder_GitMetadataIsSetBeforeAssetMutators(t *testing.T) {
	t.Parallel()

	repoRoot := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(repoRoot, "pipeline.yml"), []byte("name: commit-mutator\n"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(repoRoot, "assets"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(repoRoot, "assets", "probe.sql"), []byte("/* @bruin\nname: probe\ntype: duckdb.sql\n@bruin */\nselect 1\n"), 0o644))

	runGit := func(args ...string) string {
		t.Helper()
		gitCmd := exec.CommandContext(t.Context(), "git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"}, args...)...)
		gitCmd.Dir = repoRoot
		out, err := gitCmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-q")

	newBuilder := func(seen *string) *pipeline.Builder {
		b := pipeline.NewBuilder(pipeline.BuilderConfig{
			PipelineFileName:    []string{"pipeline.yml"},
			TasksDirectoryNames: []string{"assets"},
		}, pipeline.CreateTaskFromYamlDefinition(afero.NewOsFs()), pipeline.CreateTaskFromFileComments(afero.NewOsFs()), afero.NewOsFs(), nil, nil)
		b.AddAssetMutator(func(_ context.Context, a *pipeline.Asset, p *pipeline.Pipeline) (*pipeline.Asset, error) {
			*seen = p.Commit
			return a, nil
		})
		return b
	}

	// No commits yet: HEAD cannot be resolved, which must not fail the build.
	var seen string
	p, err := newBuilder(&seen).CreatePipelineFromPath(t.Context(), repoRoot, pipeline.WithMutate(), pipeline.WithGitMetadata())
	require.NoError(t, err)
	assert.Empty(t, p.Commit)

	runGit("add", ".")
	runGit("commit", "-q", "-m", "init")
	head := runGit("rev-parse", "HEAD")

	p, err = newBuilder(&seen).CreatePipelineFromPath(t.Context(), repoRoot, pipeline.WithMutate(), pipeline.WithGitMetadata())
	require.NoError(t, err)
	require.Len(t, p.Assets, 1)
	assert.Equal(t, head, p.Commit)
	assert.Equal(t, head, seen, "asset mutators must see the commit")
}

func Test_pipelineBuilder_DoesNotLoadPipelineSemanticModels(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte("name: semantic-pipeline\n"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "semantic", "sales.yml"), []byte(`schema: v1
name: sales
label: Sales
description: Sales analytics model
source:
  table: analytics.orders
dimensions:
  - name: order_date
    type: time
    granularities:
      day: date_trunc('day', order_date)
  - name: country
    type: string
metrics:
  - name: revenue
    expression: sum(amount)
  - name: order_count
    expression: count(distinct order_id)
segments:
  - name: completed
    filter: "status = 'completed'"
`), 0o644))

	fs := afero.NewOsFs()
	builder := pipeline.NewBuilder(pipeline.BuilderConfig{
		PipelineFileName:    []string{"pipeline.yml"},
		TasksDirectoryNames: []string{"assets"},
		TasksFileSuffixes:   []string{"asset.yml", "asset.yaml"},
	}, pipeline.CreateTaskFromYamlDefinition(fs), pipeline.CreateTaskFromFileComments(fs), fs, nil, nil)

	got, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)

	assert.Equal(t, "semantic-pipeline", got.Name)
}

func Test_pipelineBuilder_IgnoresInvalidPipelineSemanticModels(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte("name: semantic-pipeline\n"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "semantic", "broken.yml"), []byte(`name: broken
source: {}
`), 0o644))

	fs := afero.NewOsFs()
	builder := pipeline.NewBuilder(pipeline.BuilderConfig{
		PipelineFileName:    []string{"pipeline.yml"},
		TasksDirectoryNames: []string{"assets"},
		TasksFileSuffixes:   []string{"asset.yml", "asset.yaml"},
	}, pipeline.CreateTaskFromYamlDefinition(fs), pipeline.CreateTaskFromFileComments(fs), fs, nil, nil)

	got, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	assert.Equal(t, "semantic-pipeline", got.Name)
}

func TestTask_RelativePathToPipelineRoot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pipeline *pipeline.Pipeline
		task     *pipeline.Asset
		want     string
	}{
		{
			name: "simple relative path returned",
			pipeline: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: filepath.Join(string(filepath.Separator), "users", "user1", "pipelines", "pipeline1", "pipeline.yml"),
				},
			},
			task: &pipeline.Asset{
				Name: "test-task",
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: filepath.Join(string(filepath.Separator), "users", "user1", "pipelines", "pipeline1", "tasks", "task-folder", "task1.sql"),
				},
			},
			want: filepath.Join("tasks", "task-folder", "task1.sql"),
		},
		{
			name: "relative path is calculated even if the tasks are on a parent folder",
			pipeline: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: filepath.Join(string(filepath.Separator), "users", "user1", "pipelines", "pipeline1", "pipeline.yml"),
				},
			},
			task: &pipeline.Asset{
				Name: "test-task",
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: filepath.Join(string(filepath.Separator), "users", "user1", "pipelines", "task-folder", "task1.sql"),
				},
			},
			want: filepath.Join("..", "task-folder", "task1.sql"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.pipeline.RelativeAssetPath(tt.task))
		})
	}
}

func TestPipeline_JsonMarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		pipelinePath    string
		unixJSONPath    string
		windowsJSONPath string
	}{
		{
			name:            "first-pipeline",
			pipelinePath:    "./testdata/pipeline/first-pipeline",
			unixJSONPath:    "./testdata/pipeline/first-pipeline_unix.json",
			windowsJSONPath: "./testdata/pipeline/first-pipeline_windows.json",
		},
		{
			name:            "second-pipeline",
			pipelinePath:    "./testdata/pipeline/second-pipeline",
			unixJSONPath:    "./testdata/pipeline/second-pipeline_unix.json",
			windowsJSONPath: "./testdata/pipeline/second-pipeline_windows.json",
		},
		{
			name:            "pipeline-with-no-assets",
			pipelinePath:    "./testdata/pipeline/pipeline-with-no-assets",
			unixJSONPath:    "./testdata/pipeline/pipeline-with-no-assets_unix.json",
			windowsJSONPath: "./testdata/pipeline/pipeline-with-no-assets_windows.json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := cmd.DefaultPipelineBuilder.CreatePipelineFromPath(t.Context(), tt.pipelinePath, pipeline.WithMutate())
			require.NoError(t, err)

			got, err := json.Marshal(p)
			require.NoError(t, err)

			dir, err := os.Getwd()
			if err != nil {
				log.Fatal(err)
			}

			path := tt.unixJSONPath
			if runtime.GOOS == "windows" {
				path = tt.windowsJSONPath

				// we do this because of JSON marshalling
				dir = strings.ReplaceAll(dir, "\\", "\\\\")
			}

			// uncomment the line below and run the test once to refresh the data
			// don't forget to comment it out again
			// err = afero.WriteFile(afero.NewOsFs(), path, bytes.ReplaceAll(got, []byte(dir), []byte("__BASEDIR__")), 0o644)

			expected := strings.NewReplacer("__BASEDIR__", dir).Replace(mustRead(t, path))

			assert.JSONEq(t, expected, string(got))

			var rebuiltPipeline pipeline.Pipeline
			err = json.Unmarshal(got, &rebuiltPipeline)
			require.NoError(t, err)
		})
	}
}

func TestPipeline_HasTaskType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pipeline *pipeline.Pipeline
		taskType string
		want     bool
	}{
		{
			name: "existing task type is found",
			pipeline: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: "/users/user1/pipelines/pipeline1/pipeline.yml",
				},
				TasksByType: map[pipeline.AssetType][]*pipeline.Asset{
					"type1": {},
					"type2": {},
					"type3": {},
				},
			},
			taskType: "type1",
			want:     true,
		},
		{
			name: "missing task type is returned as false",
			pipeline: &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: "/users/user1/pipelines/pipeline1/pipeline.yml",
				},
				TasksByType: map[pipeline.AssetType][]*pipeline.Asset{
					"type1": {},
					"type2": {},
					"type3": {},
				},
			},
			taskType: "some-other-type",
			want:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.pipeline.HasAssetType(pipeline.AssetType(tt.taskType)))
		})
	}
}

func TestAsset_AddUpstream(t *testing.T) {
	t.Parallel()

	asset1 := &pipeline.Asset{Name: "asset1"}
	asset2 := &pipeline.Asset{Name: "asset2"}
	asset3 := &pipeline.Asset{Name: "asset3"}
	asset4 := &pipeline.Asset{Name: "asset4"}

	connect := func(upstream *pipeline.Asset, downstream *pipeline.Asset) {
		t.Helper()
		upstream.AddDownstream(downstream)
		downstream.AddUpstream(upstream)
	}

	connect(asset1, asset2)
	connect(asset2, asset3)
	connect(asset1, asset3)
	connect(asset3, asset4)

	assert.ElementsMatch(t, []*pipeline.Asset{asset2, asset1}, asset3.GetUpstream())
	assert.ElementsMatch(t, []*pipeline.Asset{asset4}, asset3.GetDownstream())

	assert.ElementsMatch(t, []*pipeline.Asset{asset1}, asset2.GetUpstream())
	assert.ElementsMatch(t, []*pipeline.Asset{asset3}, asset2.GetDownstream())

	assert.ElementsMatch(t, []*pipeline.Asset{}, asset1.GetUpstream())
	assert.ElementsMatch(t, []*pipeline.Asset{asset2, asset3}, asset1.GetDownstream())
	assert.ElementsMatch(t, []*pipeline.Asset{asset2, asset3, asset4}, asset1.GetFullDownstream())

	assert.ElementsMatch(t, []*pipeline.Asset{asset3}, asset4.GetUpstream())
	assert.ElementsMatch(t, []*pipeline.Asset{asset1, asset2, asset3}, asset4.GetFullUpstream())
	assert.ElementsMatch(t, []*pipeline.Asset{}, asset4.GetDownstream())
	assert.ElementsMatch(t, []*pipeline.Asset{}, asset4.GetFullDownstream())
}

func TestPipeline_GetAssetByPath(t *testing.T) {
	t.Parallel()

	fs := afero.NewCacheOnReadFs(afero.NewOsFs(), afero.NewMemMapFs(), 0)
	config := pipeline.BuilderConfig{
		PipelineFileName:    []string{"pipeline.yml"},
		TasksDirectoryNames: []string{"tasks", "assets"},
		TasksFileSuffixes:   []string{"task.yml", "task.yaml"},
	}
	builder := pipeline.NewBuilder(config, pipeline.CreateTaskFromYamlDefinition(fs), pipeline.CreateTaskFromFileComments(fs), fs, nil, nil)
	p, err := builder.CreatePipelineFromPath(t.Context(), "./testdata/pipeline/first-pipeline", pipeline.WithMutate())
	require.NoError(t, err)

	asset := p.GetAssetByPath("testdata/pipeline/first-pipeline/tasks/task1/task.yml")
	assert.NotNil(t, asset)
	assert.Equal(t, "task1", asset.Name)

	asset = p.GetAssetByPath("./testdata/pipeline/first-pipeline/tasks/task1/task.yml")
	assert.NotNil(t, asset)
	assert.Equal(t, "task1", asset.Name)

	asset = p.GetAssetByPath(path.AbsPathForTests(t, "./testdata/pipeline/first-pipeline/tasks/task1/task.yml"))
	assert.NotNil(t, asset)
	assert.Equal(t, "task1", asset.Name)

	asset = p.GetAssetByPath(path.AbsPathForTests(t, "../pipeline/testdata/../testdata/pipeline/first-pipeline/tasks/task1/task.yml"))
	assert.NotNil(t, asset)
	assert.Equal(t, "task1", asset.Name)
}

func TestPipeline_GetConnectionNameForAsset(t *testing.T) {
	t.Parallel()

	pipeline1 := &pipeline.Pipeline{
		Name: "pipeline1",
		DefaultConnections: map[string]string{
			"google_cloud_platform": "default-gcp-connection",
			"snowflake":             "default-snowflake-connection",
		},
	}

	t.Run("should return the connection on the asset if exists", func(t *testing.T) {
		t.Parallel()
		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Type:       "sf.sql",
			Connection: "custom-connection",
		})
		require.NoError(t, err)
		assert.Equal(t, "custom-connection", found)
	})

	t.Run("should return the connection on the asset if exists for ingestr", func(t *testing.T) {
		t.Parallel()

		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Type:       "ingestr",
			Connection: "connection2",
		})
		require.NoError(t, err)
		assert.Equal(t, "connection2", found)
	})

	t.Run("if ingestr asset doesn't have the connection overridden, should take it from the destination type", func(t *testing.T) {
		t.Parallel()
		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Type:       "ingestr",
			Parameters: pipeline.ParameterMap{"destination": "bigquery"},
		})
		require.NoError(t, err)
		assert.Equal(t, "default-gcp-connection", found)
	})

	t.Run("ingestr destination_connection parameter overrides destination type default", func(t *testing.T) {
		t.Parallel()
		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Type: "ingestr",
			Parameters: pipeline.ParameterMap{
				"destination":            "bigquery",
				"destination_connection": "custom-destination",
			},
		})
		require.NoError(t, err)
		assert.Equal(t, "custom-destination", found)
	})

	t.Run("should return the right connection if the asset type is known", func(t *testing.T) {
		t.Parallel()
		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Type: "sf.sql",
		})
		require.NoError(t, err)
		assert.Equal(t, "default-snowflake-connection", found)
	})

	t.Run("should return the default name if the platform is known", func(t *testing.T) {
		t.Parallel()
		found, err := pipeline1.GetConnectionNameForAsset(&pipeline.Asset{
			Name: "asset4",
			Type: "pg.sql",
		})
		require.NoError(t, err)
		assert.Equal(t, "postgres-default", found)
	})

	t.Run("Fabric Spark assets reuse the Fabric default connection", func(t *testing.T) {
		t.Parallel()
		fabricPipeline := &pipeline.Pipeline{
			Name:               "fabric-pipeline",
			DefaultConnections: map[string]string{"fabric": "shared-fabric"},
		}
		found, err := fabricPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeFabricSparkQuery,
		})
		require.NoError(t, err)
		assert.Equal(t, "shared-fabric", found)
	})

	t.Run("motherduck SQL assets resolve motherduck default connections", func(t *testing.T) {
		t.Parallel()
		motherduckPipeline := &pipeline.Pipeline{
			Name:               "motherduck-pipeline",
			DefaultConnections: map[string]string{"motherduck": "my-motherduck"},
		}
		found, err := motherduckPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeMotherduckQuery,
		})
		require.NoError(t, err)
		assert.Equal(t, "my-motherduck", found)
	})

	t.Run("mongo.source resolves a mongo default connection", func(t *testing.T) {
		t.Parallel()
		mongoPipeline := &pipeline.Pipeline{
			Name:               "mongo-pipeline",
			DefaultConnections: map[string]string{"mongo": "my-mongo"},
		}
		found, err := mongoPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeMongoSource,
		})
		require.NoError(t, err)
		assert.Equal(t, "my-mongo", found)
	})

	t.Run("mongo.source falls back to a mongo_atlas default connection", func(t *testing.T) {
		t.Parallel()
		atlasPipeline := &pipeline.Pipeline{
			Name:               "atlas-pipeline",
			DefaultConnections: map[string]string{"mongo_atlas": "my-atlas"},
		}
		found, err := atlasPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeMongoSource,
		})
		require.NoError(t, err)
		assert.Equal(t, "my-atlas", found)
	})

	t.Run("GCS sensors resolve a GCS default connection", func(t *testing.T) {
		t.Parallel()
		gcsPipeline := &pipeline.Pipeline{
			Name:               "gcs-pipeline",
			DefaultConnections: map[string]string{"gcs": "my-gcs"},
		}
		found, err := gcsPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeGCSObjectSensor,
		})
		require.NoError(t, err)
		assert.Equal(t, "my-gcs", found)
	})

	t.Run("GCS sensors fall back to a Google Cloud Platform connection", func(t *testing.T) {
		t.Parallel()
		gcpPipeline := &pipeline.Pipeline{
			Name:               "gcs-pipeline",
			DefaultConnections: map[string]string{"google_cloud_platform": "my-gcp"},
		}
		found, err := gcpPipeline.GetConnectionNameForAsset(&pipeline.Asset{
			Type: pipeline.AssetTypeGCSObjectSensor,
		})
		require.NoError(t, err)
		assert.Equal(t, "my-gcp", found)
	})
}

func TestPipeline_GetConnectionNameForAsset_SQLSources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		assetType pipeline.AssetType
		platform  string
	}{
		{assetType: pipeline.AssetTypeDremioSource, platform: "dremio"},
		{assetType: pipeline.AssetTypeFabricSource, platform: "fabric"},
		{assetType: pipeline.AssetTypeMsSQLSource, platform: "mssql"},
	}

	for _, tt := range tests {
		t.Run(string(tt.assetType), func(t *testing.T) {
			t.Parallel()

			p := &pipeline.Pipeline{DefaultConnections: map[string]string{tt.platform: "source-default"}}
			found, err := p.GetConnectionNameForAsset(&pipeline.Asset{Type: tt.assetType})
			require.NoError(t, err)
			assert.Equal(t, "source-default", found)
		})
	}
}

func intPointer(i int) *int {
	return &i
}

func floatPointer(f float64) *float64 {
	return &f
}

func stringPointer(s string) *string {
	return &s
}

func boolPointer(b bool) *bool {
	return &b
}

func TestColumnCheckValue_UnmarshalJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		jsonFields interface{}
		want       *pipeline.ColumnCheckValue
		wantErr    assert.ErrorAssertionFunc
	}{
		{
			name:       "should unmarshal int array",
			jsonFields: []int{1, 2, 3},
			want: &pipeline.ColumnCheckValue{
				IntArray: &[]int{1, 2, 3},
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal string array",
			jsonFields: []string{"1", "2", "3"},
			want: &pipeline.ColumnCheckValue{
				StringArray: &[]string{"1", "2", "3"},
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal single int",
			jsonFields: 123,
			want: &pipeline.ColumnCheckValue{
				Int: intPointer(123),
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal single float",
			jsonFields: 123.45,
			want: &pipeline.ColumnCheckValue{
				Float: floatPointer(123.45),
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal single string",
			jsonFields: "test",
			want: &pipeline.ColumnCheckValue{
				String: stringPointer("test"),
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal bool true",
			jsonFields: true,
			want: &pipeline.ColumnCheckValue{
				Bool: boolPointer(true),
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal bool false",
			jsonFields: false,
			want: &pipeline.ColumnCheckValue{
				Bool: boolPointer(false),
			},
			wantErr: assert.NoError,
		},
		{
			name:       "should unmarshal nil to nil",
			jsonFields: nil,
			want:       &pipeline.ColumnCheckValue{},
			wantErr:    assert.NoError,
		},
		{
			name:       "should return error for invalid type",
			jsonFields: map[string]interface{}{"invalid": "data"},
			want:       &pipeline.ColumnCheckValue{},
			wantErr:    assert.Error,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			jsonstr, err := json.Marshal(tt.jsonFields)
			require.NoError(t, err)

			var got pipeline.ColumnCheckValue
			err = json.Unmarshal(jsonstr, &got)
			tt.wantErr(t, err)

			assert.Equal(t, tt.want, &got)
		})
	}
}

func TestMaterialization_MarshalJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		materialization pipeline.Materialization
		want            string
	}{
		{
			name: "empty materialization marshals to null",
			want: "null",
		},
		{
			name: "time granularity only materialization is preserved",
			materialization: pipeline.Materialization{
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			want: `{"type":"","strategy":"","partition_by":"","cluster_by":null,"incremental_key":"","incremental_predicate":"","time_granularity":"date"}`,
		},
		{
			name: "incremental predicate only materialization is preserved",
			materialization: pipeline.Materialization{
				IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
			},
			want: `{"type":"","strategy":"","partition_by":"","cluster_by":null,"incremental_key":"","incremental_predicate":"target.dt >= DATE '2026-07-01'","time_granularity":""}`,
		},
		{
			name: "table format only materialization is preserved",
			materialization: pipeline.Materialization{
				TableFormat: pipeline.MaterializationTableFormatIceberg,
			},
			want: `{"type":"","strategy":"","partition_by":"","cluster_by":null,"incremental_key":"","incremental_predicate":"","time_granularity":"","table_format":"iceberg"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.materialization.MarshalJSON()
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}
}

func TestBigQueryConfig_MarshalJSON(t *testing.T) {
	t.Parallel()

	requirePartitionFilter := true
	partitionExpirationDays := 7.5
	partitionKeyImmutable := true

	tests := []struct {
		name   string
		config pipeline.BigQueryConfig
		want   string
	}{
		{
			name: "empty config marshals to null",
			want: "null",
		},
		{
			name: "configured options are preserved",
			config: pipeline.BigQueryConfig{
				RequirePartitionFilter:  &requirePartitionFilter,
				PartitionExpirationDays: &partitionExpirationDays,
				PartitionKeyImmutable:   &partitionKeyImmutable,
			},
			want: `{"require_partition_filter":true,"partition_expiration_days":7.5,"partition_key_immutable":true}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.config.MarshalJSON()
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}
}

func TestColumnCheckValue_MarshalJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ccv     *pipeline.ColumnCheckValue
		want    string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "marshal int array",
			ccv: &pipeline.ColumnCheckValue{
				IntArray: &[]int{1, 2, 3},
			},
			want:    "[1,2,3]",
			wantErr: assert.NoError,
		},
		{
			name: "marshal single int",
			ccv: &pipeline.ColumnCheckValue{
				Int: intPointer(123),
			},
			want:    "123",
			wantErr: assert.NoError,
		},
		{
			name: "marshal single float",
			ccv: &pipeline.ColumnCheckValue{
				Float: floatPointer(123.45),
			},
			want:    "123.45",
			wantErr: assert.NoError,
		},
		{
			name: "marshal string array",
			ccv: &pipeline.ColumnCheckValue{
				StringArray: &[]string{"one", "two", "three"},
			},
			want:    "[\"one\",\"two\",\"three\"]",
			wantErr: assert.NoError,
		},
		{
			name: "marshal single string",
			ccv: &pipeline.ColumnCheckValue{
				String: stringPointer("test"),
			},
			want:    "\"test\"",
			wantErr: assert.NoError,
		},
		{
			name: "marshal bool true",
			ccv: &pipeline.ColumnCheckValue{
				Bool: boolPointer(true),
			},
			want:    "true",
			wantErr: assert.NoError,
		},
		{
			name: "marshal bool false",
			ccv: &pipeline.ColumnCheckValue{
				Bool: boolPointer(false),
			},
			want:    "false",
			wantErr: assert.NoError,
		},
		{
			name:    "marshal nil",
			ccv:     &pipeline.ColumnCheckValue{},
			want:    "null",
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ccv := &pipeline.ColumnCheckValue{
				IntArray:    tt.ccv.IntArray,
				Int:         tt.ccv.Int,
				Float:       tt.ccv.Float,
				StringArray: tt.ccv.StringArray,
				String:      tt.ccv.String,
				Bool:        tt.ccv.Bool,
			}
			got, err := ccv.MarshalJSON()
			if !tt.wantErr(t, err) {
				return
			}

			assert.Equal(t, tt.want, string(got))
		})
	}
}

func TestPipeline_GetAssetByName(t *testing.T) {
	t.Parallel()

	asset1 := &pipeline.Asset{Name: "asset1"}
	asset2 := &pipeline.Asset{Name: "asset2"}
	p := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{asset1, asset2},
	}

	assert.Equal(t, asset1, p.GetAssetByName("asset1"))
	assert.Equal(t, asset2, p.GetAssetByName("asset2"))
	assert.Nil(t, p.GetAssetByName("somerandomasset"))
}

func BenchmarkAssetMarshalJSON(b *testing.B) {
	got, err := cmd.DefaultPipelineBuilder.CreatePipelineFromPath(b.Context(), "./testdata/pipeline/first-pipeline", pipeline.WithMutate())
	require.NoError(b, err)

	b.ResetTimer()
	for range make([]struct{}, b.N) {
		_, err := json.Marshal(got)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestAsset_Persist(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		assetPath    string
		expectedPath string
	}{
		{
			name:         "yaml sql is saved the same",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/embedded_yaml.sql"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/embedded_yaml.expected.sql"),
		},
		{
			name:         "simple sql is saved the same",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/simple.sql"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/simple.expected.sql"),
		},
		{
			name:         "python assets are handled",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/basic.py"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/basic.expected.py"),
		},
		{
			name:         "YAML assets are handled",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/ingestr.asset.yml"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/ingestr.expected.yml"),
		},
		{
			name:         "multiline strings are handled in YAML",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/big.sql"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/big.expected.sql"),
		},
		{
			name:         "symbolic upstreams are not lost",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/symbolic_upstream.sql"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/symbolic_upstream.expected.sql"),
		},
		{
			name:         "upstream evaluation modes are not lost",
			assetPath:    path.AbsPathForTests(t, "testdata/persist/evaluation_mode_upstream.sql"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/evaluation_mode_upstream.expected.sql"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			a, err := cmd.DefaultPipelineBuilder.CreateAssetFromFile(tt.assetPath, nil)
			require.NoError(t, err)

			// a.ExecutableFile.Path = tt.expectedPath
			// a.DefinitionFile.Path = tt.expectedPath

			fs := afero.NewMemMapFs()
			err = a.Persist(fs)
			require.NoError(t, err)

			actual, err := afero.ReadFile(fs, a.DefinitionFile.Path)
			require.NoError(t, err)

			expected, err := afero.ReadFile(afero.NewOsFs(), tt.expectedPath)
			require.NoError(t, err)

			expectedStr := strings.ReplaceAll(string(expected), "\r\n", "\n")
			actualStr := strings.ReplaceAll(string(actual), "\r\n", "\n")

			assert.Equal(t, expectedStr, actualStr)
		})
	}
}

func TestAsset_Persist_TagsRemoval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		tagsValue   pipeline.EmptyStringArray
		shouldOmit  bool
		description string
	}{
		{
			name:        "nil tags should be omitted",
			tagsValue:   nil,
			shouldOmit:  true,
			description: "Assets with nil tags should not include tags field in persisted YAML",
		},
		{
			name:        "empty tags array should be omitted",
			tagsValue:   pipeline.EmptyStringArray{},
			shouldOmit:  true,
			description: "Assets with empty tags array should not include tags field in persisted YAML",
		},
		{
			name:        "populated tags should be included",
			tagsValue:   pipeline.EmptyStringArray{"production", "critical"},
			shouldOmit:  false,
			description: "Assets with populated tags should include tags field in persisted YAML",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "some-sql-task",
				Type: pipeline.AssetTypeDuckDBQuery,
				Tags: tt.tagsValue,
				ExecutableFile: pipeline.ExecutableFile{
					Path:    path.AbsPathForTests(t, "testdata/persist/simple.sql"),
					Content: "SELECT 1 as id",
				},
			}

			if tt.tagsValue == nil {
				err := json.Unmarshal([]byte(`{"tags": []}`), asset)
				require.NoError(t, err)
			}

			fs := afero.NewMemMapFs()
			err := asset.Persist(fs)
			require.NoError(t, err)

			content, err := afero.ReadFile(fs, path.AbsPathForTests(t, "testdata/persist/simple.sql"))
			require.NoError(t, err)

			contentStr := string(content)
			containsTags := strings.Contains(contentStr, "tags:")

			if tt.shouldOmit {
				assert.False(t, containsTags, "%s\nContent:\n%s", tt.description, contentStr)
			} else {
				assert.True(t, containsTags, "%s\nContent:\n%s", tt.description, contentStr)
			}
		})
	}
}

func TestAsset_Persist_BigQueryDefaults(t *testing.T) {
	t.Parallel()

	trueValue := true
	falseValue := false
	defaultExpiration := 30.0
	overrideExpiration := 7.5
	disabledExpiration := 0.0

	tests := []struct {
		name              string
		assetBigQuery     pipeline.BigQueryConfig
		wantBigQuery      bool
		wantRequire       string
		wantExpiration    string
		wantImmutable     string
		unwantedRequire   string
		unwantedExpire    string
		unwantedImmutable string
	}{
		{
			name:         "fully inherited config is omitted",
			wantBigQuery: false,
		},
		{
			name: "explicit false override is retained",
			assetBigQuery: pipeline.BigQueryConfig{
				RequirePartitionFilter: &falseValue,
			},
			wantBigQuery:      true,
			wantRequire:       "require_partition_filter: false",
			unwantedExpire:    "partition_expiration_days:",
			unwantedImmutable: "partition_key_immutable:",
		},
		{
			name: "expiration override is retained without inherited filter",
			assetBigQuery: pipeline.BigQueryConfig{
				PartitionExpirationDays: &overrideExpiration,
			},
			wantBigQuery:      true,
			wantExpiration:    "partition_expiration_days: 7.5",
			unwantedRequire:   "require_partition_filter:",
			unwantedImmutable: "partition_key_immutable:",
		},
		{
			name: "zero expiration disables the inherited value",
			assetBigQuery: pipeline.BigQueryConfig{
				PartitionExpirationDays: &disabledExpiration,
			},
			wantBigQuery:      true,
			wantExpiration:    "partition_expiration_days: 0",
			unwantedRequire:   "require_partition_filter:",
			unwantedImmutable: "partition_key_immutable:",
		},
		{
			name: "mutable partition override is retained",
			assetBigQuery: pipeline.BigQueryConfig{
				PartitionKeyImmutable: &falseValue,
			},
			wantBigQuery:    true,
			wantImmutable:   "partition_key_immutable: false",
			unwantedRequire: "require_partition_filter:",
			unwantedExpire:  "partition_expiration_days:",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			foundPipeline := &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					BigQuery: pipeline.BigQueryConfig{
						RequirePartitionFilter:  &trueValue,
						PartitionExpirationDays: &defaultExpiration,
						PartitionKeyImmutable:   &trueValue,
					},
				},
			}
			asset := &pipeline.Asset{
				Name:     "analytics.events",
				Type:     pipeline.AssetTypeBigqueryQuery,
				BigQuery: tt.assetBigQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "events.sql",
					Content: "SELECT 1",
				},
			}

			asset, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, foundPipeline)
			require.NoError(t, err)

			fs := afero.NewMemMapFs()
			require.NoError(t, asset.Persist(fs, foundPipeline))

			content, err := afero.ReadFile(fs, asset.ExecutableFile.Path)
			require.NoError(t, err)
			persisted := string(content)

			assert.Equal(t, tt.wantBigQuery, strings.Contains(persisted, "\nbigquery:"))
			if tt.wantRequire != "" {
				assert.Contains(t, persisted, tt.wantRequire)
			}
			if tt.wantExpiration != "" {
				assert.Contains(t, persisted, tt.wantExpiration)
			}
			if tt.wantImmutable != "" {
				assert.Contains(t, persisted, tt.wantImmutable)
			}
			if tt.unwantedRequire != "" {
				assert.NotContains(t, persisted, tt.unwantedRequire)
			}
			if tt.unwantedExpire != "" {
				assert.NotContains(t, persisted, tt.unwantedExpire)
			}
			if tt.unwantedImmutable != "" {
				assert.NotContains(t, persisted, tt.unwantedImmutable)
			}

			reloaded, err := pipeline.CreateTaskFromFileComments(fs)(asset.ExecutableFile.Path)
			require.NoError(t, err)
			reloaded, err = (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), reloaded, foundPipeline)
			require.NoError(t, err)
			assert.Equal(t, asset.BigQuery, reloaded.BigQuery)
		})
	}
}

func TestPipeline_Persist(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		pipelinePath string
		expectedPath string
	}{
		{
			name:         "simple pipeline is saved correctly",
			pipelinePath: path.AbsPathForTests(t, "testdata/persist/simple-pipeline.yml"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/simple-pipeline.expected.yml"),
		},
		{
			name:         "complex pipeline is saved correctly",
			pipelinePath: path.AbsPathForTests(t, "testdata/persist/complex-pipeline.yml"),
			expectedPath: path.AbsPathForTests(t, "testdata/persist/complex-pipeline.expected.yml"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Load the pipeline from file
			p, err := cmd.DefaultPipelineBuilder.CreatePipelineFromPath(t.Context(), tt.pipelinePath, pipeline.WithMutate())
			require.NoError(t, err)

			// Set the definition file path for persistence
			p.DefinitionFile.Path = tt.pipelinePath

			fs := afero.NewMemMapFs()
			err = p.Persist(fs)
			require.NoError(t, err)

			actual, err := afero.ReadFile(fs, p.DefinitionFile.Path)
			require.NoError(t, err)

			expected, err := afero.ReadFile(afero.NewOsFs(), tt.expectedPath)
			require.NoError(t, err)

			expectedStr := strings.ReplaceAll(string(expected), "\r\n", "\n")
			actualStr := strings.ReplaceAll(string(actual), "\r\n", "\n")

			assert.Equal(t, expectedStr, actualStr)
		})
	}
}

func TestPipeline_Persist_ErrorHandling(t *testing.T) {
	t.Parallel()

	t.Run("persist succeeds with valid path", func(t *testing.T) {
		t.Parallel()

		p := &pipeline.Pipeline{
			Name: "test-pipeline",
			DefinitionFile: pipeline.DefinitionFile{
				Path: "/valid/pipeline.yml",
			},
		}

		fs := afero.NewMemMapFs()
		err := p.Persist(fs)
		require.NoError(t, err)

		// Verify the file was created
		exists, err := afero.Exists(fs, "/valid/pipeline.yml")
		require.NoError(t, err)
		assert.True(t, exists)
	})

	t.Run("persist fails with YAML encoding error", func(t *testing.T) {
		t.Parallel()

		p := &pipeline.Pipeline{
			Name: "test-pipeline",
			DefinitionFile: pipeline.DefinitionFile{
				Path: "/test/pipeline.yml",
			},
		}

		variables := make(pipeline.Variables)
		variables["invalid"] = map[string]any{
			"channel": make(chan int),
		}
		p.Variables = variables

		fs := afero.NewMemMapFs()

		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Logf("Expected panic caught: %v", r)
				}
			}()

			err := p.Persist(fs)
			t.Errorf("Expected panic but got error: %v", err)
		}()
	})

	t.Run("persist fails with nil pipeline", func(t *testing.T) {
		t.Parallel()

		var p *pipeline.Pipeline
		fs := afero.NewMemMapFs()

		err := p.Persist(fs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to generate content for persistence")
	})

	t.Run("persist propagates FormatContent error", func(t *testing.T) {
		t.Parallel()

		var p *pipeline.Pipeline

		fs := afero.NewMemMapFs()
		err := p.Persist(fs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to generate content for persistence")
	})
}

func TestPipeline_FormatContent_ErrorHandling(t *testing.T) {
	t.Parallel()

	t.Run("FormatContent fails with nil pipeline", func(t *testing.T) {
		t.Parallel()

		var p *pipeline.Pipeline // nil pipeline
		content, err := p.FormatContent()

		require.Error(t, err)
		assert.Nil(t, content)
		assert.Contains(t, err.Error(), "failed to build a pipeline, therefore cannot persist it")
	})

	t.Run("FormatContent handles empty DefinitionFile.Path", func(t *testing.T) {
		t.Parallel()

		p := &pipeline.Pipeline{
			Name: "test-pipeline",
			DefinitionFile: pipeline.DefinitionFile{
				Path: "", // Empty path
			},
		}

		content, err := p.FormatContent()

		require.NoError(t, err)
		assert.NotNil(t, content)
		assert.Contains(t, string(content), "name: test-pipeline")
	})

	t.Run("FormatContent handles complex pipeline correctly", func(t *testing.T) {
		t.Parallel()

		p := &pipeline.Pipeline{
			Name:               "complex-test",
			Schedule:           "daily",
			StartDate:          "2024-01-01",
			Retries:            ptrInt(3),
			Concurrency:        5,
			Catchup:            pipeline.CatchupActive,
			Agent:              true,
			Tags:               pipeline.EmptyStringArray{"production", "critical"},
			Domains:            pipeline.EmptyStringArray{"analytics"},
			Meta:               pipeline.EmptyStringMap{"owner": "data-team"},
			DefaultConnections: pipeline.EmptyStringMap{"gcp": "prod-connection"},
			Variables: pipeline.Variables{
				"env": map[string]any{
					"type":    "string",
					"default": "production",
				},
			},
			DefinitionFile: pipeline.DefinitionFile{
				Path: "/test/pipeline.yml",
			},
		}

		content, err := p.FormatContent()

		require.NoError(t, err)
		assert.NotNil(t, content)

		contentStr := string(content)
		assert.Contains(t, contentStr, "name: complex-test")
		assert.Contains(t, contentStr, "schedule: daily")
		assert.Contains(t, contentStr, "retries: 3")
		assert.Contains(t, contentStr, "concurrency: 5")
		assert.Contains(t, contentStr, "catchup: active")
		assert.Contains(t, contentStr, "agent: true")
		assert.Contains(t, contentStr, "tags:")
		assert.Contains(t, contentStr, "- production")
		assert.Contains(t, contentStr, "variables:")
		assert.Contains(t, contentStr, "env:")
	})
}

func TestPipeline_SmartRetries(t *testing.T) {
	t.Parallel()

	// Set for the pipeline's assets under default only; there is no top-level setting.
	var p pipeline.Pipeline
	require.NoError(t, yaml.Unmarshal([]byte("name: test\ndefault:\n  smart_retries:\n    enabled: true\n"), &p))
	require.NotNil(t, p.DefaultValues)
	require.NotNil(t, p.DefaultValues.SmartRetries)
	require.NotNil(t, p.DefaultValues.SmartRetries.Enabled)
	assert.True(t, *p.DefaultValues.SmartRetries.Enabled)

	var unset pipeline.Pipeline
	require.NoError(t, yaml.Unmarshal([]byte("name: test\n"), &unset))
	assert.Nil(t, unset.DefaultValues)

	var bare pipeline.Pipeline
	require.ErrorContains(t, yaml.Unmarshal([]byte("name: test\ndefault:\n  smart_retries: true\n"), &bare), "cannot unmarshal !!bool `true` into pipeline.SmartRetriesConfig")

	// The assets carry it in the JSON the orchestrator reads, only when set; the pipeline doesn't.
	encoded, err := json.Marshal(&pipeline.Pipeline{Name: "test", Assets: []*pipeline.Asset{
		{Name: "on", SmartRetries: p.DefaultValues.SmartRetries},
		{Name: "unset"},
	}})
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	assert.NotContains(t, decoded, "smart_retries")
	assets := decoded["assets"].([]any)
	assert.Equal(t, map[string]any{"enabled": true}, assets[0].(map[string]any)["smart_retries"])
	assert.NotContains(t, assets[1], "smart_retries")
}

func TestBuilder_SetupDefaultsFromPipelineMergesSmartRetries(t *testing.T) {
	t.Parallel()

	on, off := true, false
	builder := pipeline.NewBuilder(pipeline.BuilderConfig{}, nil, nil, afero.NewMemMapFs(), nil, nil)
	defaults := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{SmartRetries: &pipeline.SmartRetriesConfig{Enabled: &on}}}

	unset, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "unset"}, defaults)
	require.NoError(t, err)
	assert.Equal(t, &pipeline.SmartRetriesConfig{Enabled: &on}, unset.SmartRetries)

	empty, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "empty", SmartRetries: &pipeline.SmartRetriesConfig{}}, defaults)
	require.NoError(t, err)
	assert.Equal(t, &pipeline.SmartRetriesConfig{Enabled: &on}, empty.SmartRetries, "settings the asset leaves out come from the defaults")

	own, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Name: "own", SmartRetries: &pipeline.SmartRetriesConfig{Enabled: &off}}, defaults)
	require.NoError(t, err)
	assert.Equal(t, &pipeline.SmartRetriesConfig{Enabled: &off}, own.SmartRetries)
	assert.True(t, *defaults.DefaultValues.SmartRetries.Enabled, "the defaults aren't changed")
}

func TestPipeline_MaxActiveSteps(t *testing.T) {
	t.Parallel()

	t.Run("YAML parsing sets value when provided", func(t *testing.T) {
		t.Parallel()
		var p pipeline.Pipeline
		err := yaml.Unmarshal([]byte("name: test\nmax_active_steps: 10\n"), &p)
		require.NoError(t, err)
		require.NotNil(t, p.MaxActiveSteps)
		assert.Equal(t, 10, *p.MaxActiveSteps)
	})

	t.Run("YAML parsing leaves nil when not provided", func(t *testing.T) {
		t.Parallel()
		var p pipeline.Pipeline
		err := yaml.Unmarshal([]byte("name: test\n"), &p)
		require.NoError(t, err)
		assert.Nil(t, p.MaxActiveSteps)
	})

	t.Run("JSON parsing sets value when provided", func(t *testing.T) {
		t.Parallel()
		var p pipeline.Pipeline
		err := json.Unmarshal([]byte(`{"name":"test","max_active_steps":20}`), &p)
		require.NoError(t, err)
		require.NotNil(t, p.MaxActiveSteps)
		assert.Equal(t, 20, *p.MaxActiveSteps)
	})

	t.Run("JSON parsing leaves nil when not provided", func(t *testing.T) {
		t.Parallel()
		var p pipeline.Pipeline
		err := json.Unmarshal([]byte(`{"name":"test"}`), &p)
		require.NoError(t, err)
		assert.Nil(t, p.MaxActiveSteps)
	})

	t.Run("JSON includes null when nil", func(t *testing.T) {
		t.Parallel()
		p := pipeline.Pipeline{Name: "test"}
		data, err := json.Marshal(p)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"max_active_steps":null`)
	})

	t.Run("JSON includes field when set", func(t *testing.T) {
		t.Parallel()
		val := 8
		p := pipeline.Pipeline{Name: "test", MaxActiveSteps: &val}
		data, err := json.Marshal(p)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"max_active_steps":8`)
	})

	t.Run("FormatContent includes max_active_steps when set", func(t *testing.T) {
		t.Parallel()
		val := 12
		p := &pipeline.Pipeline{
			Name:           "test-pipeline",
			MaxActiveSteps: &val,
			DefinitionFile: pipeline.DefinitionFile{Path: "/test/pipeline.yml"},
		}
		content, err := p.FormatContent()
		require.NoError(t, err)
		assert.Contains(t, string(content), "max_active_steps: 12")
	})

	t.Run("FormatContent omits max_active_steps when nil", func(t *testing.T) {
		t.Parallel()
		p := &pipeline.Pipeline{
			Name:           "test-pipeline",
			DefinitionFile: pipeline.DefinitionFile{Path: "/test/pipeline.yml"},
		}
		content, err := p.FormatContent()
		require.NoError(t, err)
		assert.NotContains(t, string(content), "max_active_steps")
	})
}

func TestClearSpacesAtLineEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		content string
		want    string
	}{
		{
			content: "some extra space   ",
			want:    "some extra space",
		},
	}
	for _, tt := range tests {
		t.Run(tt.content, func(t *testing.T) {
			t.Parallel()
			assert.Equalf(t, tt.want, pipeline.ClearSpacesAtLineEndings(tt.content), "ClearSpacesAtLineEndings(%v)", tt.content)
		})
	}
}

func BenchmarkClearSpacesAtLineEndings(b *testing.B) {
	content := `
  This asset contains one line per booking, along with the booking's details. It is meant to serve as the single-source-of-truth for the booking entity.  

  ## Primary Terms
  - Booking: the representation of the real-life booking the user had with their coach
  - Booking Status: an enum representing the state of the booking at the time
  - Cancellation Reason: The reason used to cancel the booking, available only for cancelled bookings.

  ## Sample Query
  
	SELECT Organization, count(*)
	FROM dashboard.bookings
	GROUP BY 1
	ORDER BY 2 DESC
`
	for range make([]struct{}, b.N) {
		pipeline.ClearSpacesAtLineEndings(content)
	}
}

func TestDefaultTrueBool_MarshalYAML(t *testing.T) {
	t.Parallel()

	type testStruct struct {
		Field1 string                   `yaml:"field1"`
		Bool   pipeline.DefaultTrueBool `yaml:"bool,omitempty"`
	}

	trueVal := true
	falseVal := false

	tests := []struct {
		name  string
		input testStruct
		want  string
	}{
		{
			name: "true values should be omitted",
			input: testStruct{
				Field1: "field1",
				Bool:   pipeline.DefaultTrueBool{Value: &trueVal},
			},
			want: "field1: field1\n",
		},
		{
			name: "false values should be marshalled",
			input: testStruct{
				Field1: "field1",
				Bool:   pipeline.DefaultTrueBool{Value: &falseVal},
			},
			want: "field1: field1\nbool: false\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			buf := bytes.NewBuffer(nil)
			enc := yaml.NewEncoder(buf)
			enc.SetIndent(2)

			err := enc.Encode(tt.input)
			require.NoError(t, err)

			yamlConfig := buf.Bytes()
			assert.YAMLEq(t, tt.want, string(yamlConfig))
		})
	}
}

func TestTemplatedBool_ZeroValueMarshalConsistency(t *testing.T) {
	t.Parallel()

	var value pipeline.TemplatedBool

	jsonValue, err := json.Marshal(value)
	require.NoError(t, err)
	assert.JSONEq(t, "true", string(jsonValue))

	yamlValue, err := yaml.Marshal(value)
	require.NoError(t, err)
	assert.YAMLEq(t, "true\n", string(yamlValue))
}

func TestAsset_IsEnabledPanicsOnUnresolvedTemplate(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name:    "templated",
		Enabled: &pipeline.TemplatedBool{Template: "{{ var.asset_enabled }}"},
	}

	require.PanicsWithError(t, `enabled contains unresolved template "{{ var.asset_enabled }}"`, func() {
		asset.IsEnabled()
	})

	enabled, err := asset.EnabledValue()
	require.Error(t, err)
	assert.True(t, enabled)
}

func TestPipeline_GetCompatibilityHash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pipeline *pipeline.Pipeline
		expected string
	}{
		{
			name: "single asset with one upstream",
			pipeline: &pipeline.Pipeline{
				Name: "test-pipeline",
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Upstreams: []pipeline.Upstream{
							{Type: "type1", Value: "upstream1"},
						},
					},
				},
			},
			expected: func() string {
				parts := make([]string, 0, 5)
				parts = append(parts, "test-pipeline")
				parts = append(parts, ":asset1{")
				parts = append(parts, ":upstream1:type1:")
				parts = append(parts, "}")
				parts = append(parts, ":")
				hash := sha256.New()
				hash.Write([]byte(strings.Join(parts, "")))
				return hex.EncodeToString(hash.Sum(nil))
			}(),
		},
		{
			name: "disabled asset",
			pipeline: &pipeline.Pipeline{
				Name: "test-pipeline",
				Assets: []*pipeline.Asset{
					{
						Name:    "asset1",
						Enabled: pipeline.NewTemplatedBool(false),
					},
				},
			},
			expected: func() string {
				parts := make([]string, 0, 5)
				parts = append(parts, "test-pipeline")
				parts = append(parts, ":asset1{")
				parts = append(parts, ":enabled:false")
				parts = append(parts, "}")
				parts = append(parts, ":")
				hash := sha256.New()
				hash.Write([]byte(strings.Join(parts, "")))
				return hex.EncodeToString(hash.Sum(nil))
			}(),
		},
		{
			name: "multiple assets with multiple upstreams",
			pipeline: &pipeline.Pipeline{
				Name: "complex-pipeline",
				Assets: []*pipeline.Asset{
					{
						Name: "asset1",
						Upstreams: []pipeline.Upstream{
							{Type: "type1", Value: "upstream1"},
							{Type: "type2", Value: "upstream2"},
						},
					},
					{
						Name: "asset2",
						Upstreams: []pipeline.Upstream{
							{Type: "type3", Value: "upstream3"},
						},
					},
				},
			},
			expected: func() string {
				parts := make([]string, 0, 9)
				parts = append(parts, "complex-pipeline")
				parts = append(parts, ":asset1{")
				parts = append(parts, ":upstream1:type1:")
				parts = append(parts, ":upstream2:type2:")
				parts = append(parts, "}")
				parts = append(parts, ":asset2{")
				parts = append(parts, ":upstream3:type3:")
				parts = append(parts, "}")
				parts = append(parts, ":")
				hash := sha256.New()
				hash.Write([]byte(strings.Join(parts, "")))
				return hex.EncodeToString(hash.Sum(nil))
			}(),
		},
		{
			name: "no assets",
			pipeline: &pipeline.Pipeline{
				Name:   "empty-pipeline",
				Assets: []*pipeline.Asset{},
			},
			expected: func() string {
				parts := make([]string, 0, 2)
				parts = append(parts, "empty-pipeline")
				parts = append(parts, ":")
				hash := sha256.New()
				hash.Write([]byte(strings.Join(parts, "")))
				return hex.EncodeToString(hash.Sum(nil))
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			actualHash := tt.pipeline.GetCompatibilityHash()
			assert.Equal(t, tt.expected, actualHash)
		})
	}
}

func TestBuilder_SetAssetColumnFromGlossary(t *testing.T) {
	t.Parallel()
	t.Run("SetAssetColumnFromGlossary", func(t *testing.T) {
		tests := []struct {
			name          string
			asset         *pipeline.Asset
			glossarySetup func() glossaryReader
			wantErr       bool
			expectedCols  []pipeline.Column
		}{
			{
				name: "successfully enriches columns from glossary",
				asset: &pipeline.Asset{
					Name: "test_asset",
					Columns: []pipeline.Column{
						{
							EntityAttribute: &pipeline.EntityAttribute{
								Entity:    "user",
								Attribute: "id",
							},
						},
					},
				},
				glossarySetup: func() glossaryReader {
					return &mockGlossaryReader{
						entities: []*glossary.Entity{
							{
								Name: "user",
								Attributes: map[string]*glossary.Attribute{
									"id": {
										Name:        "user_id",
										Type:        "int",
										Description: "The user identifier",
									},
								},
							},
						},
					}
				},
				wantErr: false,
				expectedCols: []pipeline.Column{
					{
						EntityAttribute: &pipeline.EntityAttribute{
							Entity:    "user",
							Attribute: "id",
						},
						Name:        "user_id",
						Type:        "int",
						Description: "The user identifier",
					},
				},
			},
			{
				name: "returns error when glossary reader fails",
				asset: &pipeline.Asset{
					Name: "test_asset",
					Columns: []pipeline.Column{
						{
							EntityAttribute: &pipeline.EntityAttribute{
								Entity:    "user",
								Attribute: "id",
							},
						},
					},
				},
				glossarySetup: func() glossaryReader {
					return &mockGlossaryReader{
						err: errors.New("failed to read glossary"),
					}
				},
				wantErr: true,
			},
			{
				name: "returns error when entity not found",
				asset: &pipeline.Asset{
					Name: "test_asset",
					Columns: []pipeline.Column{
						{
							EntityAttribute: &pipeline.EntityAttribute{
								Entity:    "nonexistent",
								Attribute: "id",
							},
						},
					},
				},
				glossarySetup: func() glossaryReader {
					return &mockGlossaryReader{
						entities: []*glossary.Entity{
							{
								Name: "user",
								Attributes: map[string]*glossary.Attribute{
									"id": {
										Name:        "user_id",
										Type:        "int",
										Description: "The user identifier",
									},
								},
							},
						},
					}
				},
				wantErr: true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				b := &pipeline.Builder{
					GlossaryReader: tt.glossarySetup(),
				}

				err := b.SetAssetColumnFromGlossary(tt.asset, "dummy/path")

				if tt.wantErr {
					assert.Error(t, err)
					return
				}

				require.NoError(t, err)
				assert.Equal(t, tt.expectedCols, tt.asset.Columns)
			})
		}
	})
}

func TestBuilder_AssetLevelGlossaryExtendsInitializesEmptyColumnSlices(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipeline.yml"), []byte("name: glossary-pipeline\n"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "assets"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "assets", "users.sql"), []byte(`/* @bruin
name: users
type: duckdb.sql
extends:
  - User
@bruin */

select 1
`), 0o644))

	fs := afero.NewOsFs()
	builder := pipeline.NewBuilder(
		pipeline.BuilderConfig{
			PipelineFileName:    []string{"pipeline.yml"},
			TasksDirectoryNames: []string{"assets"},
			TasksFileSuffixes:   []string{"asset.yml", "asset.yaml"},
		},
		pipeline.CreateTaskFromYamlDefinition(fs),
		pipeline.CreateTaskFromFileComments(fs),
		fs,
		&mockGlossaryReader{
			entities: []*glossary.Entity{
				{
					Name: "User",
					Attributes: map[string]*glossary.Attribute{
						"id": {
							Name:        "id",
							Type:        "integer",
							Description: "User identifier",
						},
					},
				},
			},
		},
		nil,
	)

	got, err := builder.CreatePipelineFromPath(t.Context(), dir, pipeline.WithMutate())
	require.NoError(t, err)
	require.Len(t, got.Assets, 1)
	require.Len(t, got.Assets[0].Columns, 1)

	column := got.Assets[0].Columns[0]
	assert.Equal(t, "id", column.Name)
	assert.NotNil(t, column.Checks)
	assert.Empty(t, column.Checks)
	assert.NotNil(t, column.Upstreams)
	assert.Empty(t, column.Upstreams)
}

func TestIntervalModifiers_ModifyDate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		modifier pipeline.TimeModifier
		baseTime string
		wantTime time.Time
	}{
		{
			name: "microseconds timezone - add hours",
			modifier: pipeline.TimeModifier{
				Hours: 5,
			},
			baseTime: "2023-07-01T10:30:45.123456Z",
			wantTime: time.Date(2023, 7, 1, 15, 30, 45, 123456000, time.UTC),
		},
		{
			name: "milliseconds - add minutes",
			modifier: pipeline.TimeModifier{
				Minutes: 45,
			},
			baseTime: "2023-07-01 10:30:45.123",
			wantTime: time.Date(2023, 7, 1, 11, 15, 45, 123000000, time.UTC),
		},
		{
			name: "date only - add months",
			modifier: pipeline.TimeModifier{
				Months: 3,
			},
			baseTime: "2023-07-01",
			wantTime: time.Date(2023, 10, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "british format - add days",
			modifier: pipeline.TimeModifier{
				Days: 15,
			},
			baseTime: "02 Jan 2006",
			wantTime: time.Date(2006, 1, 17, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "no seconds - add hours",
			modifier: pipeline.TimeModifier{
				Hours: 12,
			},
			baseTime: "2023-07-01T10:30",
			wantTime: time.Date(2023, 7, 1, 22, 30, 0, 0, time.UTC),
		},
		{
			name: "year end - add seconds",
			modifier: pipeline.TimeModifier{
				Seconds: 1,
			},
			baseTime: "2023-12-31 23:59:59",
			wantTime: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "DST transition - add hours",
			modifier: pipeline.TimeModifier{
				Hours: 2,
			},
			baseTime: "2023-03-12 01:30:00",
			wantTime: time.Date(2023, 3, 12, 3, 30, 0, 0, time.UTC),
		},
		{
			name: "quarter end - add days",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2023-03-31T23:59:59.999999",
			wantTime: time.Date(2023, 4, 1, 23, 59, 59, 999999000, time.UTC),
		},
		{
			name: "formatted date with timezone - UTC timezone",
			modifier: pipeline.TimeModifier{
				Hours: 24,
			},
			baseTime: "31 Dec 2023 23:59:59.999Z",
			wantTime: time.Date(2024, 1, 1, 23, 59, 59, 999000000, time.UTC),
		},
		{
			name: "date time without seconds - add minutes",
			modifier: pipeline.TimeModifier{
				Minutes: 45,
			},
			baseTime: "2023-07-01T10:30",
			wantTime: time.Date(2023, 7, 1, 11, 15, 0, 0, time.UTC),
		},
		{
			name: "date time without seconds - subtract across hour",
			modifier: pipeline.TimeModifier{
				Minutes: -75,
			},
			baseTime: "2023-07-01T01:00",
			wantTime: time.Date(2023, 6, 30, 23, 45, 0, 0, time.UTC),
		},
		{
			name: "date time without seconds - add across day",
			modifier: pipeline.TimeModifier{
				Minutes: 180,
			},
			baseTime: "2023-07-01T23:00",
			wantTime: time.Date(2023, 7, 2, 2, 0, 0, 0, time.UTC),
		},
		{
			name: "ISO format with timezone - UTC timezone",
			modifier: pipeline.TimeModifier{
				Hours: 12,
			},
			baseTime: "2023-07-01T22:30:45.500Z",
			wantTime: time.Date(2023, 7, 2, 10, 30, 45, 500000000, time.UTC),
		},
		{
			name: "milliseconds without timezone - add minutes",
			modifier: pipeline.TimeModifier{
				Minutes: 90,
			},
			baseTime: "2023-07-01 10:30:45.123",
			wantTime: time.Date(2023, 7, 1, 12, 0, 45, 123000000, time.UTC),
		},
		{
			name: "milliseconds without timezone - subtract across midnight",
			modifier: pipeline.TimeModifier{
				Hours: -3,
			},
			baseTime: "2023-07-01 01:30:45.999",
			wantTime: time.Date(2023, 6, 30, 22, 30, 45, 999000000, time.UTC),
		},
		{
			name: "milliseconds without timezone - month boundary",
			modifier: pipeline.TimeModifier{
				Hours: 48,
			},
			baseTime: "2023-07-31 23:30:45.500",
			wantTime: time.Date(2023, 8, 2, 23, 30, 45, 500000000, time.UTC),
		},
		{
			name: "date only format - leap year",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2024-02-28",
			wantTime: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "date only format - non-leap year",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2023-02-28",
			wantTime: time.Date(2023, 3, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "date only format - month with 31 days",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2023-08-31",
			wantTime: time.Date(2023, 9, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "date only format - month with 30 days",
			modifier: pipeline.TimeModifier{
				Days: -1,
			},
			baseTime: "2023-10-01",
			wantTime: time.Date(2023, 9, 30, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "date only format - new year's eve",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2023-12-31",
			wantTime: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "date only format - quarter transition",
			modifier: pipeline.TimeModifier{
				Days: 1,
			},
			baseTime: "2023-09-30",
			wantTime: time.Date(2023, 10, 1, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			baseTime, err := date.ParseTime(tt.baseTime)
			require.NoError(t, err, "failed to parse base time")

			gotTime := pipeline.ModifyDate(baseTime, tt.modifier)
			assert.Equal(t, tt.wantTime, gotTime)
		})
	}
}

func TestBuilder_SetNameFromPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		pipelinePath  string
		assetPath     string
		initialName   string
		expectedName  string
		expectedError bool
	}{
		{
			name:         "simple assets path",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "myasset.yml"),
			initialName:  "",
			expectedName: "myschema.myasset",
		},
		{
			name:         "asset.yml extension",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "mytable.asset.yml"),
			initialName:  "",
			expectedName: "myschema.mytable",
		},
		{
			name:         "sql extension",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "mytable.sql"),
			initialName:  "",
			expectedName: "myschema.mytable",
		},
		{
			name:         "deep assets path",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "subfolder", "myasset.yaml"),
			initialName:  "",
			expectedName: "myschema.subfolder.myasset",
		},
		{
			name:         "existing name should not change",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "myasset.yml"),
			initialName:  "existing_name",
			expectedName: "existing_name",
		},
		{
			name:         "python extension",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join(os.TempDir(), "project", "assets", "myschema", "mytable.py"),
			initialName:  "",
			expectedName: "myschema.mytable",
		},
		{
			name:         "if asset path is not abs no need to calculate relative path",
			pipelinePath: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
			assetPath:    filepath.Join("myschema", "mytable.py"),
			initialName:  "",
			expectedName: "myschema.mytable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create a new builder
			builder := &pipeline.Builder{}

			// Create test pipeline and asset
			p := &pipeline.Pipeline{
				DefinitionFile: pipeline.DefinitionFile{
					Path: tt.pipelinePath,
				},
			}

			asset := &pipeline.Asset{
				Name: tt.initialName,
				DefinitionFile: pipeline.TaskDefinitionFile{
					Path: tt.assetPath,
				},
			}

			// Call the function being tested
			result, err := builder.SetNameFromPath(t.Context(), asset, p)

			if tt.expectedError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, result)

			if tt.initialName != "" {
				assert.Equal(t, tt.initialName, result.Name)
			} else {
				assert.Equal(t, tt.expectedName, result.Name)
				assert.Equal(t, hash(tt.expectedName), result.ID)
			}
		})
	}
}

func TestBuilder_SetNameFromPathDoesNotRecalculateCheckIDs(t *testing.T) {
	t.Parallel()

	builder := &pipeline.Builder{}
	p := &pipeline.Pipeline{
		DefinitionFile: pipeline.DefinitionFile{
			Path: filepath.Join(os.TempDir(), "project", "pipeline.yml"),
		},
	}

	columnCheckID := hash("-id-not_null")
	customCheckID := hash("-row_count")
	asset := &pipeline.Asset{
		DefinitionFile: pipeline.TaskDefinitionFile{
			Path: filepath.Join(os.TempDir(), "project", "assets", "orders.asset.yml"),
		},
		Columns: []pipeline.Column{
			{
				Name: "id",
				Checks: []pipeline.ColumnCheck{
					{ID: columnCheckID, Name: "not_null"},
				},
			},
		},
		CustomChecks: []pipeline.CustomCheck{
			{ID: customCheckID, Name: "row_count"},
		},
	}

	got, err := builder.SetNameFromPath(t.Context(), asset, p)
	require.NoError(t, err)

	assert.Equal(t, "orders", got.Name)
	assert.Equal(t, hash("orders"), got.ID)
	assert.Equal(t, columnCheckID, got.Columns[0].Checks[0].ID)
	assert.Equal(t, customCheckID, got.CustomChecks[0].ID)
}

func hash(s string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s)))[:64]
}

func TestBuilder_SetupDefaultsFromPipeline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		asset         *pipeline.Asset
		foundPipeline *pipeline.Pipeline
		want          *pipeline.Asset
	}{
		{
			name: "should set interval modifiers from pipeline defaults",
			asset: &pipeline.Asset{
				Name: "test-asset",
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					IntervalModifiers: pipeline.IntervalModifiers{
						Start: pipeline.TimeModifier{Days: 1},
						End:   pipeline.TimeModifier{Days: -1},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Days: 1},
					End:   pipeline.TimeModifier{Days: -1},
				},
			},
		},
		{
			name: "should not override existing interval modifiers",
			asset: &pipeline.Asset{
				Name: "test-asset",
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Hours: 2},
					End:   pipeline.TimeModifier{Hours: -2},
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					IntervalModifiers: pipeline.IntervalModifiers{
						Start: pipeline.TimeModifier{Days: 1},
						End:   pipeline.TimeModifier{Days: -1},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				IntervalModifiers: pipeline.IntervalModifiers{
					Start: pipeline.TimeModifier{Hours: 2},
					End:   pipeline.TimeModifier{Hours: -2},
				},
			},
		},
		{
			name:  "should set timeout from pipeline defaults",
			asset: &pipeline.Asset{Name: "test-asset"},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{Timeout: pipeline.DurationSeconds(2 * time.Hour)},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Timeout:    pipeline.DurationSeconds(2 * time.Hour),
			},
		},
		{
			name:  "should not override existing timeout",
			asset: &pipeline.Asset{Name: "test-asset", Timeout: pipeline.DurationSeconds(30 * time.Minute)},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{Timeout: pipeline.DurationSeconds(2 * time.Hour)},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Timeout:    pipeline.DurationSeconds(30 * time.Minute),
			},
		},
		{
			name:  "should set start delay from pipeline defaults",
			asset: &pipeline.Asset{Name: "test-asset"},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{StartDelay: pipeline.DurationSeconds(9 * time.Hour)},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				StartDelay: pipeline.DurationSeconds(9 * time.Hour),
			},
		},
		{
			name:  "should not override existing start delay",
			asset: &pipeline.Asset{Name: "test-asset", StartDelay: pipeline.DurationSeconds(2 * time.Hour)},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{StartDelay: pipeline.DurationSeconds(9 * time.Hour)},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				StartDelay: pipeline.DurationSeconds(2 * time.Hour),
			},
		},
		{
			name: "should apply default hooks when missing",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypeBigqueryQuery,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 1"}},
					Post: []pipeline.Hook{{Query: "select 2"}},
				},
			},
		},
		{
			name: "should not apply default hooks to Python assets",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypePython,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.py",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypePython,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.py",
				},
			},
		},
		{
			name: "should apply default hooks to SQL assets based on type",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.asset.yml",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypeBigqueryQuery,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.asset.yml",
				},
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 1"}},
					Post: []pipeline.Hook{{Query: "select 2"}},
				},
			},
		},
		{
			name: "should not apply default hooks to non SQL assets based on type",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeIngestr,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypeIngestr,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
		},
		{
			name: "should apply default hooks when asset type is in applicable_type",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						ApplicableTypes: []string{"duckdb.sql", "bq.sql"},
						Pre:             []pipeline.Hook{{Query: "select 1"}},
						Post:            []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypeBigqueryQuery,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 1"}},
					Post: []pipeline.Hook{{Query: "select 2"}},
				},
			},
		},
		{
			name: "should not apply default hooks when asset type is not in applicable_type",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						ApplicableTypes: []string{"duckdb.sql", "ms.sql"},
						Pre:             []pipeline.Hook{{Query: "select 1"}},
						Post:            []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Type:       pipeline.AssetTypeBigqueryQuery,
				Parameters: pipeline.ParameterMap{},
				ExecutableFile: pipeline.ExecutableFile{
					Path: "/tmp/test-asset.sql",
				},
			},
		},
		{
			name: "should not override existing hooks",
			asset: &pipeline.Asset{
				Name: "test-asset",
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 9"}},
					Post: []pipeline.Hook{{Query: "select 10"}},
				},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Hooks: pipeline.Hooks{
						Pre:  []pipeline.Hook{{Query: "select 1"}},
						Post: []pipeline.Hook{{Query: "select 2"}},
					},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Hooks: pipeline.Hooks{
					Pre:  []pipeline.Hook{{Query: "select 9"}},
					Post: []pipeline.Hook{{Query: "select 10"}},
				},
			},
		},
		{
			name: "should apply default routing when missing",
			asset: &pipeline.Asset{
				Name: "test-asset",
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Routing: &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Routing:    &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"},
			},
		},
		{
			name: "should not override asset routing",
			asset: &pipeline.Asset{
				Name:    "test-asset",
				Routing: &pipeline.RoutingConfig{EgressGateway: "wg-vendor-us"},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Routing: &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Routing:    &pipeline.RoutingConfig{EgressGateway: "wg-vendor-us"},
			},
		},
		{
			name: "should apply default egress gateway when asset routing is empty",
			asset: &pipeline.Asset{
				Name:    "test-asset",
				Routing: &pipeline.RoutingConfig{},
			},
			foundPipeline: &pipeline.Pipeline{
				DefaultValues: &pipeline.DefaultValues{
					Routing: &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Parameters: pipeline.ParameterMap{},
				Routing:    &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := &pipeline.Builder{}
			got, err := builder.SetupDefaultsFromPipeline(t.Context(), tt.asset, tt.foundPipeline)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDefaultValues_CoversAssetConfigFields(t *testing.T) {
	t.Parallel()

	assetType := reflect.TypeOf(pipeline.Asset{})
	defaultType := reflect.TypeOf(pipeline.DefaultValues{})
	defaultFields := make(map[string]bool, defaultType.NumField())
	for i := range defaultType.NumField() {
		defaultFields[defaultType.Field(i).Name] = true
	}

	nonDefaultable := map[string]bool{
		"ID":             true,
		"Name":           true,
		"URI":            true,
		"Enabled":        true,
		"ExecutableFile": true,
		"DefinitionFile": true,
		"RetriesDelay":   true,
		// Unit tests are inherently per-asset (they pin one asset's logic against
		// specific inputs), so they are not inherited from pipeline-level defaults.
		"UnitTests": true,
	}

	for i := range assetType.NumField() {
		field := assetType.Field(i)
		if !field.IsExported() || nonDefaultable[field.Name] {
			continue
		}

		assert.Truef(t, defaultFields[field.Name], "Asset.%s should be represented in DefaultValues or explicitly marked non-defaultable", field.Name)
	}
}

func TestDefaultValues_UnmarshalYAMLDoesNotSupportName(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: test-pipeline
default:
  name: should-not-default
  description: default description
`), &p)
	require.NoError(t, err)
	require.NotNil(t, p.DefaultValues)

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)

	assert.Empty(t, got.Name)
	assert.Empty(t, got.ID)
	assert.Equal(t, "default description", got.Description)
}

func TestBuilder_SetupDefaultsFromPipelineAppliesTableFormatToSnowflakeTables(t *testing.T) {
	t.Parallel()

	defaults := &pipeline.DefaultValues{
		Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			TableFormat: "Iceberg",
		},
	}

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Type: pipeline.AssetTypeSnowflakeQuery}, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTableFormatIceberg, got.Materialization.TableFormat)
}

func TestBuilder_SetupDefaultsFromPipelineAppliesSnowflakeIcebergDefaults(t *testing.T) {
	t.Parallel()

	defaults := &pipeline.DefaultValues{
		Snowflake: pipeline.SnowflakeConfig{ExternalVolume: "default_vol", BaseLocation: "default/location"},
	}

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		Type:      pipeline.AssetTypeSnowflakeQuery,
		Snowflake: pipeline.SnowflakeConfig{BaseLocation: "asset/location"},
	}, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)
	assert.Equal(t, "default_vol", got.Snowflake.ExternalVolume)
	assert.Equal(t, "asset/location", got.Snowflake.BaseLocation)
}

func TestBuilder_SetupDefaultsFromPipelineAppliesBigQueryIcebergDefaults(t *testing.T) {
	t.Parallel()

	defaults := &pipeline.DefaultValues{
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, TableFormat: "iceberg"},
		BigQuery: pipeline.BigQueryConfig{
			StorageURI:              "gs://bucket/shared",
			CloudResourceConnection: "my-project.eu.my_conn",
		},
	}

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{Type: pipeline.AssetTypeBigqueryQuery}, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTableFormatIceberg, got.Materialization.TableFormat)
	assert.Equal(t, "my-project.eu.my_conn", got.BigQuery.CloudResourceConnection)
	// A shared folder would make Iceberg tables overwrite each other's files.
	assert.Empty(t, got.BigQuery.StorageURI)
}

func TestBuilder_SetupDefaultsFromPipelineSkipsTableFormatForUnsupportedAssets(t *testing.T) {
	t.Parallel()

	defaults := &pipeline.DefaultValues{
		Materialization: pipeline.Materialization{
			Type:        pipeline.MaterializationTypeTable,
			TableFormat: pipeline.MaterializationTableFormatIceberg,
		},
	}

	tests := []struct {
		name  string
		asset *pipeline.Asset
	}{
		{
			name:  "sql table",
			asset: &pipeline.Asset{Type: pipeline.AssetTypePostgresQuery},
		},
		{
			name: "sql view",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeSnowflakeQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			},
		},
		{
			name:  "python asset",
			asset: &pipeline.Asset{Type: pipeline.AssetTypePython},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := &pipeline.Builder{}
			got, err := builder.SetupDefaultsFromPipeline(t.Context(), tt.asset, &pipeline.Pipeline{DefaultValues: defaults})
			require.NoError(t, err)
			assert.Equal(t, pipeline.MaterializationTableFormatDefault, got.Materialization.TableFormat)
		})
	}
}

func TestBuilder_SetupDefaultsFromPipelineAppliesAssetFieldDefaults(t *testing.T) {
	t.Parallel()

	falseValue := false
	trueValue := true
	requirePartitionFilter := true
	partitionExpirationDays := 30.0
	partitionKeyImmutable := true
	retries := 3
	rerunCooldown := 45
	customCount := int64(1)

	asset := &pipeline.Asset{
		ID:          hash("asset"),
		Name:        "asset",
		Type:        pipeline.AssetTypeBigqueryQuery,
		Description: "asset description",
		Tags:        []string{"asset-tag"},
		Domains:     []string{"asset-domain"},
		Meta:        pipeline.EmptyStringMap{"shared": "asset", "asset": "yes"},
		Materialization: pipeline.Materialization{
			Strategy: pipeline.MaterializationStrategyAppend,
		},
		Upstreams: []pipeline.Upstream{{Type: "asset", Value: "asset-upstream"}},
		Parameters: pipeline.ParameterMap{
			"shared": "asset",
		},
		Extends: []string{"asset.extend"},
		Columns: []pipeline.Column{
			{
				Name:        "id",
				Description: "asset column",
				Checks: []pipeline.ColumnCheck{
					{Name: "not_null"},
				},
			},
		},
		CustomChecks: []pipeline.CustomCheck{
			{Name: "row_count", Query: "select asset", Value: "1"},
		},
		Notifications: &pipeline.Notifications{
			Slack: []pipeline.SlackNotification{{Channel: "#asset"}},
		},
		Doris: pipeline.DorisConfig{
			Properties: map[string]string{"compression": "lz4"},
		},
	}

	defaults := &pipeline.DefaultValues{
		Type:        string(pipeline.AssetTypeSnowflakeQuery),
		Description: "default description",
		StartDate:   "2024-01-01",
		Connection:  "default-connection",
		Tags:        []string{"default-tag", "asset-tag"},
		Domains:     []string{"default-domain", "asset-domain"},
		Meta:        pipeline.EmptyStringMap{"shared": "default", "default": "yes"},
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyCreateReplace,
			PartitionBy:          "dt",
			ClusterBy:            []string{"tenant"},
			IncrementalKey:       "updated_at",
			IncrementalPredicate: "target.dt >= DATE '2026-07-01'",
		},
		Upstreams: []pipeline.Upstream{
			{Type: "asset", Value: "default-upstream"},
			{Type: "asset", Value: "asset-upstream"},
		},
		Image:      "python:3.12",
		Instance:   "b1.small",
		Owner:      "data",
		Tier:       2,
		Parameters: pipeline.ParameterMap{"shared": "default", "default": "yes"},
		Extends:    []string{"default.extend", "asset.extend"},
		Columns: []pipeline.Column{
			{
				Name:        "id",
				Type:        "integer",
				Description: "default column",
				Checks: []pipeline.ColumnCheck{
					{Name: "unique"},
					{Name: "not_null", Description: "default not null"},
				},
			},
			{
				Name: "loaded_at",
				Type: "timestamp",
			},
		},
		CustomChecks: []pipeline.CustomCheck{
			{Name: "row_count", Description: "default row count", Query: "select default", Value: "2"},
			{Name: "freshness", Query: "select 0", Count: &customCount},
		},
		Metadata: pipeline.EmptyStringMap{"catalog": "default"},
		Snowflake: pipeline.SnowflakeConfig{
			Warehouse: "default-wh",
		},
		Athena: pipeline.AthenaConfig{
			Location: "s3://default/results",
		},
		BigQuery: pipeline.BigQueryConfig{
			RequirePartitionFilter:  &requirePartitionFilter,
			PartitionExpirationDays: &partitionExpirationDays,
			PartitionKeyImmutable:   &partitionKeyImmutable,
		},
		Doris: pipeline.DorisConfig{
			TableModel:    "duplicate_key",
			DistributedBy: []string{"tenant_id"},
			Buckets:       8,
			Properties: map[string]string{
				"compression":     "zstd",
				"replication_num": "2",
			},
		},
		Routing: &pipeline.RoutingConfig{
			EgressGateway: "default-gateway",
		},
		IntervalModifiers: pipeline.IntervalModifiers{
			Start: pipeline.TimeModifier{Days: -1},
			End:   pipeline.TimeModifier{Days: 1},
		},
		RerunCooldown:     &rerunCooldown,
		Retries:           &retries,
		SmartRetries:      &pipeline.SmartRetriesConfig{Enabled: &trueValue},
		RefreshRestricted: &falseValue,
		Notifications: &pipeline.Notifications{
			Slack: []pipeline.SlackNotification{{Channel: "#default"}},
		},
	}

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)

	assert.Equal(t, "asset", got.Name)
	assert.Empty(t, got.URI)
	assert.Equal(t, pipeline.AssetTypeBigqueryQuery, got.Type)
	assert.Equal(t, "asset description", got.Description)
	assert.Equal(t, "2024-01-01", got.StartDate)
	assert.Equal(t, "default-connection", got.Connection)
	assert.Equal(t, []string{"asset-tag", "default-tag"}, []string(got.Tags))
	assert.Equal(t, []string{"asset-domain", "default-domain"}, []string(got.Domains))
	assert.Equal(t, pipeline.EmptyStringMap{"shared": "asset", "asset": "yes", "default": "yes"}, got.Meta)
	assert.Equal(t, pipeline.MaterializationTypeTable, got.Materialization.Type)
	assert.Equal(t, pipeline.MaterializationStrategyAppend, got.Materialization.Strategy)
	assert.Equal(t, "dt", got.Materialization.PartitionBy)
	assert.Equal(t, []string{"tenant"}, got.Materialization.ClusterBy)
	assert.Equal(t, "updated_at", got.Materialization.IncrementalKey)
	assert.Equal(t, "target.dt >= DATE '2026-07-01'", got.Materialization.IncrementalPredicate)
	assert.Equal(t, []pipeline.Upstream{
		{Type: "asset", Value: "asset-upstream"},
		{Type: "asset", Value: "default-upstream", Implicit: true},
	}, got.Upstreams)
	assert.Equal(t, "python:3.12", got.Image)
	assert.Equal(t, "b1.small", got.Instance)
	assert.Equal(t, "data", got.Owner)
	assert.Equal(t, 2, got.Tier)
	assert.Equal(t, pipeline.ParameterMap{"shared": "asset", "default": "yes"}, got.Parameters)
	assert.Equal(t, []string{"asset.extend", "default.extend"}, got.Extends)
	assert.Equal(t, pipeline.EmptyStringMap{"catalog": "default"}, got.Metadata)
	assert.Equal(t, "default-wh", got.Snowflake.Warehouse)
	assert.Equal(t, "s3://default/results", got.Athena.Location)
	require.NotNil(t, got.BigQuery.RequirePartitionFilter)
	assert.True(t, *got.BigQuery.RequirePartitionFilter)
	require.NotNil(t, got.BigQuery.PartitionExpirationDays)
	assert.InDelta(t, 30.0, *got.BigQuery.PartitionExpirationDays, 0)
	require.NotNil(t, got.BigQuery.PartitionKeyImmutable)
	assert.True(t, *got.BigQuery.PartitionKeyImmutable)
	assert.Equal(t, pipeline.DorisConfig{
		TableModel:    "duplicate_key",
		DistributedBy: []string{"tenant_id"},
		Buckets:       8,
		Properties: map[string]string{
			"compression":     "lz4",
			"replication_num": "2",
		},
	}, got.Doris)
	assert.Equal(t, &pipeline.RoutingConfig{EgressGateway: "default-gateway"}, got.Routing)
	assert.Equal(t, &rerunCooldown, got.RerunCooldown)
	assert.Equal(t, &retries, got.Retries)
	assert.Equal(t, &pipeline.SmartRetriesConfig{Enabled: &trueValue}, got.SmartRetries)
	assert.Equal(t, &falseValue, got.RefreshRestricted)
	assert.Len(t, got.Columns, 2)
	assert.Equal(t, "asset column", got.Columns[0].Description)
	assert.Equal(t, "integer", got.Columns[0].Type)
	assert.True(t, got.Columns[0].HasCheck("not_null"))
	assert.True(t, got.Columns[0].HasCheck("unique"))
	assert.Equal(t, "loaded_at", got.Columns[1].Name)
	assert.Len(t, got.CustomChecks, 2)
	assert.Equal(t, "select asset", got.CustomChecks[0].Query)
	assert.Equal(t, "default row count", got.CustomChecks[0].Description)
	assert.Equal(t, "freshness", got.CustomChecks[1].Name)
	assert.Len(t, got.Notifications.Slack, 2)
	assert.Equal(t, "#asset", got.Notifications.Slack[0].Channel)
	assert.Equal(t, "#default", got.Notifications.Slack[1].Channel)
}

func TestBuilder_SetupDefaultsFromPipelineKeepsExplicitBigQueryFalse(t *testing.T) {
	t.Parallel()

	defaultValue := true
	assetValue := false
	asset := &pipeline.Asset{
		BigQuery: pipeline.BigQueryConfig{
			RequirePartitionFilter: &assetValue,
		},
	}
	defaults := &pipeline.DefaultValues{
		BigQuery: pipeline.BigQueryConfig{
			RequirePartitionFilter: &defaultValue,
		},
	}

	got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)
	require.NotNil(t, got.BigQuery.RequirePartitionFilter)
	assert.False(t, *got.BigQuery.RequirePartitionFilter)
}

func TestBuilder_SetupDefaultsFromPipelineMergesEmailNotifications(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Notifications: &pipeline.Notifications{
			Email: []pipeline.EmailNotification{{Recipients: []string{"asset@example.com"}}},
		},
	}
	defaults := &pipeline.DefaultValues{
		Notifications: &pipeline.Notifications{
			Email: []pipeline.EmailNotification{
				{Recipients: []string{"default@example.com"}},
				{Recipients: []string{"asset@example.com"}},
			},
		},
	}

	got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)
	require.NotNil(t, got.Notifications)
	assert.Equal(t, []pipeline.EmailNotification{
		{Recipients: []string{"asset@example.com"}},
		{Recipients: []string{"default@example.com"}},
	}, got.Notifications.Email)
}

func TestBuilder_SetupDefaultsFromPipelineKeepsExplicitMSSQLAssetDefinitions(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "dbo.customer_dim",
		Type: pipeline.AssetTypeMsSQLQuery,
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyDDL,
		},
		Columns: []pipeline.Column{
			{Name: "customer_name", Type: "varchar", Length: ptrInt(50)},
		},
	}
	defaults := &pipeline.DefaultValues{
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyCreateReplace,
		},
		Columns: []pipeline.Column{
			{Name: "customer_name", Type: "nvarchar", Length: ptrInt(4000)},
			{Name: "loaded_at", Type: "datetime2"},
		},
	}

	builder := &pipeline.Builder{}
	got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &pipeline.Pipeline{DefaultValues: defaults})
	require.NoError(t, err)

	assert.Equal(t, pipeline.MaterializationTypeTable, got.Materialization.Type)
	assert.Equal(t, pipeline.MaterializationStrategyDDL, got.Materialization.Strategy)
	require.Len(t, got.Columns, 2)
	assert.Equal(t, "customer_name", got.Columns[0].Name)
	assert.Equal(t, "varchar", got.Columns[0].Type)
	require.NotNil(t, got.Columns[0].Length)
	assert.Equal(t, 50, *got.Columns[0].Length)
	assert.Equal(t, "loaded_at", got.Columns[1].Name)
	assert.Equal(t, "datetime2", got.Columns[1].Type)
}

func TestBuilder_InjectConnectionAsSecret(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		asset *pipeline.Asset
		want  *pipeline.Asset
	}{
		{
			name:  "nil asset returns nil",
			asset: nil,
			want:  nil,
		},
		{
			name: "no connection set, no change",
			asset: &pipeline.Asset{
				Name:    "test-asset",
				Secrets: []pipeline.SecretMapping{},
			},
			want: &pipeline.Asset{
				Name:    "test-asset",
				Secrets: []pipeline.SecretMapping{},
			},
		},
		{
			name: "connection set, nil secrets, adds secret",
			asset: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "my-conn", InjectedKey: "my-conn"},
				},
			},
		},
		{
			name: "connection set, empty secrets, adds secret",
			asset: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets:    []pipeline.SecretMapping{},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "my-conn", InjectedKey: "my-conn"},
				},
			},
		},
		{
			name: "connection already in secrets, no duplicate added",
			asset: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "my-conn", InjectedKey: "MY_CONN_OVERRIDE"},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "my-conn", InjectedKey: "MY_CONN_OVERRIDE"},
				},
			},
		},
		{
			name: "connection set with existing other secrets, appends",
			asset: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "other-key", InjectedKey: "OTHER"},
				},
			},
			want: &pipeline.Asset{
				Name:       "test-asset",
				Connection: "my-conn",
				Secrets: []pipeline.SecretMapping{
					{SecretKey: "other-key", InjectedKey: "OTHER"},
					{SecretKey: "my-conn", InjectedKey: "my-conn"},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := &pipeline.Builder{}
			got, err := builder.InjectConnectionAsSecret(t.Context(), tt.asset, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestTimeModifier_UnmarshalYAML_Template(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		yamlData string
		want     pipeline.TimeModifier
		wantErr  bool
	}{
		{
			name:     "simple template",
			yamlData: "'{% if true %}-30d{% else %}-2h{% endif %}'",
			want: pipeline.TimeModifier{
				Template: "{% if true %}-30d{% else %}-2h{% endif %}",
			},
		},
		{
			name:     "template with variable",
			yamlData: "'{{ end_date | truncate_day }}'",
			want: pipeline.TimeModifier{
				Template: "{{ end_date | truncate_day }}",
			},
		},
		{
			name:     "regular time modifier",
			yamlData: "-30d",
			want: pipeline.TimeModifier{
				Days: -30,
			},
		},
		{
			name:     "hours modifier",
			yamlData: "2h",
			want: pipeline.TimeModifier{
				Hours: 2,
			},
		},
		{
			name:     "milliseconds modifier",
			yamlData: "500ms",
			want: pipeline.TimeModifier{
				Milliseconds: 500,
			},
		},
		{
			name:     "negative milliseconds modifier",
			yamlData: "-100ms",
			want: pipeline.TimeModifier{
				Milliseconds: -100,
			},
		},
		{
			name:     "nanoseconds modifier",
			yamlData: "1000ns",
			want: pipeline.TimeModifier{
				Nanoseconds: 1000,
			},
		},
		{
			name:     "negative nanoseconds modifier",
			yamlData: "-500ns",
			want: pipeline.TimeModifier{
				Nanoseconds: -500,
			},
		},
		{
			name:     "invalid format",
			yamlData: "x",
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var modifier pipeline.TimeModifier
			err := yaml.Unmarshal([]byte(tt.yamlData), &modifier)

			if tt.wantErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, modifier)
		})
	}
}

func TestTimeModifier_MarshalYAML_Template(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		modifier pipeline.TimeModifier
		want     string
	}{
		{
			name: "template",
			modifier: pipeline.TimeModifier{
				Template: "{% if end_date == (end_date | truncate_day) %}-30d{% else %}-2h{% endif %}",
			},
			want: "'{% if end_date == (end_date | truncate_day) %}-30d{% else %}-2h{% endif %}'",
		},
		{
			name: "days modifier",
			modifier: pipeline.TimeModifier{
				Days: -30,
			},
			want: "-30d",
		},
		{
			name: "hours modifier",
			modifier: pipeline.TimeModifier{
				Hours: 2,
			},
			want: "2h",
		},
		{
			name: "milliseconds modifier",
			modifier: pipeline.TimeModifier{
				Milliseconds: 500,
			},
			want: "500ms",
		},
		{
			name: "negative milliseconds modifier",
			modifier: pipeline.TimeModifier{
				Milliseconds: -100,
			},
			want: "-100ms",
		},
		{
			name: "nanoseconds modifier",
			modifier: pipeline.TimeModifier{
				Nanoseconds: 1000,
			},
			want: "1000ns",
		},
		{
			name: "negative nanoseconds modifier",
			modifier: pipeline.TimeModifier{
				Nanoseconds: -500,
			},
			want: "-500ns",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			yamlData, err := yaml.Marshal(tt.modifier)
			require.NoError(t, err)
			assert.YAMLEq(t, tt.want+"\n", string(yamlData))
		})
	}
}

func TestTimeModifier_MarshalJSON_Template(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		modifier pipeline.TimeModifier
		want     string
	}{
		{
			name: "template with all fields",
			modifier: pipeline.TimeModifier{
				Template: "{% if true %}-30d{% endif %}",
				Days:     5, // Should be included in JSON even with template
			},
			want: `{"months":0,"days":5,"hours":0,"minutes":0,"seconds":0,"milliseconds":0,"nanoseconds":0,"cron_periods":0,"template":"{% if true %}-30d{% endif %}"}`,
		},
		{
			name: "only template",
			modifier: pipeline.TimeModifier{
				Template: "-2h",
			},
			want: `{"months":0,"days":0,"hours":0,"minutes":0,"seconds":0,"milliseconds":0,"nanoseconds":0,"cron_periods":0,"template":"-2h"}`,
		},
		{
			name: "only numeric values",
			modifier: pipeline.TimeModifier{
				Days: -30,
			},
			want: `{"months":0,"days":-30,"hours":0,"minutes":0,"seconds":0,"milliseconds":0,"nanoseconds":0,"cron_periods":0,"template":""}`,
		},
		{
			name:     "empty modifier",
			modifier: pipeline.TimeModifier{},
			want:     "null",
		},
		{
			name: "milliseconds value",
			modifier: pipeline.TimeModifier{
				Milliseconds: 500,
			},
			want: `{"months":0,"days":0,"hours":0,"minutes":0,"seconds":0,"milliseconds":500,"nanoseconds":0,"cron_periods":0,"template":""}`,
		},
		{
			name: "nanoseconds value",
			modifier: pipeline.TimeModifier{
				Nanoseconds: 1000,
			},
			want: `{"months":0,"days":0,"hours":0,"minutes":0,"seconds":0,"milliseconds":0,"nanoseconds":1000,"cron_periods":0,"template":""}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			jsonData, err := json.Marshal(tt.modifier)
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(jsonData))
		})
	}
}

func TestIntervalModifiers_YAML_Integration(t *testing.T) {
	t.Parallel()

	yamlContent := `
start: '{% if end_date == (end_date | truncate_day) %}-30d{% else %}-2h{% endif %}'
end: 5h
`

	var modifiers pipeline.IntervalModifiers
	err := yaml.Unmarshal([]byte(yamlContent), &modifiers)
	require.NoError(t, err)

	assert.Equal(t, "{% if end_date == (end_date | truncate_day) %}-30d{% else %}-2h{% endif %}", modifiers.Start.Template)
	assert.Equal(t, 5, modifiers.End.Hours)
}

func TestIntervalModifiers_JSON_Integration(t *testing.T) {
	t.Parallel()

	modifiers := pipeline.IntervalModifiers{
		Start: pipeline.TimeModifier{
			Template: "{% if condition %}-30d{% endif %}",
		},
		End: pipeline.TimeModifier{
			Hours: -2,
		},
	}

	jsonData, err := json.Marshal(modifiers)
	require.NoError(t, err)

	var result pipeline.IntervalModifiers
	err = json.Unmarshal(jsonData, &result)
	require.NoError(t, err)

	assert.Equal(t, modifiers, result)
}

func TestPipeline_CatchupNormalization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		yaml string
		want pipeline.CatchupMode
	}{
		{name: "missing is none", yaml: "name: test\n", want: pipeline.CatchupNone},
		{name: "bool true is active", yaml: "name: test\ncatchup: true\n", want: pipeline.CatchupActive},
		{name: "bool false is none", yaml: "name: test\ncatchup: false\n", want: pipeline.CatchupNone},
		{name: "string active stays active", yaml: "name: test\ncatchup: active\n", want: pipeline.CatchupActive},
		{name: "string all stays all", yaml: "name: test\ncatchup: all\n", want: pipeline.CatchupAll},
		{name: "unknown string collapses to none", yaml: "name: test\ncatchup: invalid\n", want: pipeline.CatchupNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var p pipeline.Pipeline
			err := yaml.Unmarshal([]byte(tt.yaml), &p)
			require.NoError(t, err)
			assert.Equal(t, tt.want, p.Catchup)
		})
	}
}

func TestPipeline_CatchupJSONNormalization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		json string
		want pipeline.CatchupMode
	}{
		{name: "bool true is active", json: `{"name":"t","catchup":true}`, want: pipeline.CatchupActive},
		{name: "bool false is none", json: `{"name":"t","catchup":false}`, want: pipeline.CatchupNone},
		{name: "string active", json: `{"name":"t","catchup":"active"}`, want: pipeline.CatchupActive},
		{name: "string all", json: `{"name":"t","catchup":"all"}`, want: pipeline.CatchupAll},
		{name: "unknown string collapses to none", json: `{"name":"t","catchup":"weird"}`, want: pipeline.CatchupNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var p pipeline.Pipeline
			err := json.Unmarshal([]byte(tt.json), &p)
			require.NoError(t, err)
			assert.Equal(t, tt.want, p.Catchup)
		})
	}
}

func TestPipeline_UnmarshalDefaultRouting(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: routed-pipeline
default:
  routing:
    egress_gateway: wg-shared-ams3
`), &p)
	require.NoError(t, err)
	require.NotNil(t, p.DefaultValues)
	assert.Equal(t, &pipeline.RoutingConfig{EgressGateway: "wg-shared-ams3"}, p.DefaultValues.Routing)
}

func TestPipeline_UnmarshalDefaultBigQuery(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: bigquery-pipeline
default:
  bigquery:
    require_partition_filter: true
    partition_expiration_days: 30
    partition_key_immutable: true
`), &p)
	require.NoError(t, err)
	require.NotNil(t, p.DefaultValues)
	require.NotNil(t, p.DefaultValues.BigQuery.RequirePartitionFilter)
	assert.True(t, *p.DefaultValues.BigQuery.RequirePartitionFilter)
	require.NotNil(t, p.DefaultValues.BigQuery.PartitionExpirationDays)
	assert.InDelta(t, 30.0, *p.DefaultValues.BigQuery.PartitionExpirationDays, 0)
	require.NotNil(t, p.DefaultValues.BigQuery.PartitionKeyImmutable)
	assert.True(t, *p.DefaultValues.BigQuery.PartitionKeyImmutable)
}

func TestPipeline_UnmarshalDefaultTimeout(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: timeout-pipeline
default:
  timeout: 2h45m
  start_delay: 9h
`), &p)
	require.NoError(t, err)
	require.NotNil(t, p.DefaultValues)
	assert.Equal(t, 2*time.Hour+45*time.Minute, p.DefaultValues.Timeout.Duration())
	assert.Equal(t, 9*time.Hour, p.DefaultValues.StartDelay.Duration())
}

func TestAsset_FormatContent_DeduplicatesTags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		assetTags  pipeline.EmptyStringArray
		columnTags pipeline.EmptyStringArray
		wantAsset  pipeline.EmptyStringArray
		wantColumn pipeline.EmptyStringArray
	}{
		{
			name:       "exact duplicate tags",
			assetTags:  pipeline.EmptyStringArray{"marketing", "marketing", "sales"},
			columnTags: pipeline.EmptyStringArray{"pii", "pii"},
			wantAsset:  pipeline.EmptyStringArray{"marketing", "sales"},
			wantColumn: pipeline.EmptyStringArray{"pii"},
		},
		{
			name:       "case-insensitive duplicate tags",
			assetTags:  pipeline.EmptyStringArray{"Marketing", "marketing", "MARKETING"},
			columnTags: pipeline.EmptyStringArray{"PII", "pii", "Pii"},
			wantAsset:  pipeline.EmptyStringArray{"Marketing"},
			wantColumn: pipeline.EmptyStringArray{"PII"},
		},
		{
			name:       "no duplicates unchanged",
			assetTags:  pipeline.EmptyStringArray{"marketing", "sales"},
			columnTags: pipeline.EmptyStringArray{"pii", "sensitive"},
			wantAsset:  pipeline.EmptyStringArray{"marketing", "sales"},
			wantColumn: pipeline.EmptyStringArray{"pii", "sensitive"},
		},
		{
			name:       "nil tags unchanged",
			assetTags:  nil,
			columnTags: nil,
			wantAsset:  nil,
			wantColumn: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "test-asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Tags: tt.assetTags,
				Columns: []pipeline.Column{
					{
						Name: "col1",
						Type: "string",
						Tags: tt.columnTags,
					},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Path:    "test.sql",
					Content: "SELECT 1",
				},
			}

			_, err := asset.FormatContent()
			require.NoError(t, err)

			assert.Equal(t, tt.wantAsset, asset.Tags)
			assert.Equal(t, tt.wantColumn, asset.Columns[0].Tags)
		})
	}
}

func ptrInt(i int) *int { return &i }

func TestColumn_SQLType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		col  pipeline.Column
		want string
	}{
		{name: "plain type", col: pipeline.Column{Type: "integer"}, want: "integer"},
		{name: "empty type", col: pipeline.Column{Type: ""}, want: ""},
		{name: "precision and scale", col: pipeline.Column{Type: "decimal", Precision: ptrInt(10), Scale: ptrInt(2)}, want: "decimal(10, 2)"},
		{name: "precision only", col: pipeline.Column{Type: "number", Precision: ptrInt(38)}, want: "number(38)"},
		{name: "length only", col: pipeline.Column{Type: "varchar", Length: ptrInt(255)}, want: "varchar(255)"},
		{name: "already parameterized type is untouched", col: pipeline.Column{Type: "decimal(5,2)", Precision: ptrInt(10), Scale: ptrInt(2)}, want: "decimal(5,2)"},
		{name: "no modifiers", col: pipeline.Column{Type: "timestamp"}, want: "timestamp"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.col.SQLType())
		})
	}
}

func TestAsset_PrefixName(t *testing.T) {
	t.Parallel()

	schemaOnly := pipeline.NamePrefix{Schema: "dev_"}
	both := pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}
	tests := []struct {
		name   string
		asset  string
		prefix pipeline.NamePrefix
		want   string
	}{
		{name: "empty prefix is a no-op", asset: "schema.table", want: "schema.table"},
		{name: "two-part prefixes the schema", asset: "analytics.events", prefix: schemaOnly, want: "dev_analytics.events"},
		{name: "three-part prefixes the middle (schema), keeps catalog", asset: "raw.analytics.events", prefix: schemaOnly, want: "raw.dev_analytics.events"},
		{name: "single component has no schema to prefix", asset: "events", prefix: schemaOnly, want: "events"},
		{name: "single component gets the table prefix", asset: "events", prefix: both, want: "tp_events"},
		{name: "table prefix only", asset: "analytics.events", prefix: pipeline.NamePrefix{Table: "tp_"}, want: "analytics.tp_events"},
		{name: "both prefixes, three-part keeps catalog", asset: "raw.analytics.events", prefix: both, want: "raw.dev_analytics.tp_events"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := &pipeline.Asset{Name: tt.asset}
			a.PrefixName(tt.prefix)
			assert.Equal(t, tt.want, a.Name)
		})
	}

	a := &pipeline.Asset{
		Name: "analytics.orders",
		Columns: []pipeline.Column{
			{Name: "customer_id", ForeignKey: &pipeline.ColumnReference{Table: "analytics.customers", Column: "id"}},
		},
	}
	a.PrefixName(both)
	assert.Equal(t, "dev_analytics.tp_orders", a.Name)
	assert.Equal(t, "dev_analytics.tp_customers", a.Columns[0].ForeignKey.Table)
}

func TestNamePrefix_Strip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		input  string
		prefix pipeline.NamePrefix
		want   string
		wantOK bool
	}{
		{name: "schema.table", input: "dev_mart.table1", prefix: pipeline.NamePrefix{Schema: "dev_"}, want: "mart.table1", wantOK: true},
		{name: "catalog.schema.table", input: "db.dev_mart.table1", prefix: pipeline.NamePrefix{Schema: "dev_"}, want: "db.mart.table1", wantOK: true},
		{name: "both prefixes", input: "db.dev_mart.tp_table1", prefix: pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}, want: "db.mart.table1", wantOK: true},
		{name: "table prefix only", input: "mart.tp_table1", prefix: pipeline.NamePrefix{Table: "tp_"}, want: "mart.table1", wantOK: true},
		{name: "table is not prefixed", input: "dev_mart.table1", prefix: pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}},
		{name: "schema is not prefixed", input: "mart.table1", prefix: pipeline.NamePrefix{Schema: "dev_"}},
		{name: "empty prefix", input: "dev_mart.table1"},
		{name: "no schema", input: "dev_table1", prefix: pipeline.NamePrefix{Schema: "dev_"}},
		{name: "single component with a table prefix", input: "tp_table1", prefix: pipeline.NamePrefix{Schema: "dev_", Table: "tp_"}, want: "table1", wantOK: true},
		{name: "single component without the table prefix", input: "table1", prefix: pipeline.NamePrefix{Table: "tp_"}},
		{name: "empty name", input: "", prefix: pipeline.NamePrefix{Schema: "dev_"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := tt.prefix.Strip(tt.input)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestAsset_PrefixUpstreams(t *testing.T) {
	t.Parallel()

	a := &pipeline.Asset{
		Upstreams: []pipeline.Upstream{
			{Type: "asset", Value: "analytics.events"},
			{Type: "asset", Value: "raw.analytics.events"},
			{Type: "uri", Value: "raw.analytics.events"}, // non-asset deps are untouched
		},
	}
	a.PrefixUpstreams(pipeline.NamePrefix{Schema: "dev_", Table: "tp_"})

	assert.Equal(t, "dev_analytics.tp_events", a.Upstreams[0].Value)
	assert.Equal(t, "raw.dev_analytics.tp_events", a.Upstreams[1].Value)
	assert.Equal(t, "raw.analytics.events", a.Upstreams[2].Value)
}

func TestPipeline_GetAllConnectionNamesForAsset_ConnectionlessIngestr(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{}

	// source_connection naming a public source: only the destination is returned.
	chess := &pipeline.Asset{
		Type:       pipeline.AssetTypeIngestr,
		Connection: "duck",
		Parameters: pipeline.ParameterMap{
			"source_connection": "chess.com",
			"source_table":      "profiles:magnuscarlsen",
			"destination":       "duckdb",
		},
	}
	names, err := p.GetAllConnectionNamesForAsset(chess)
	require.NoError(t, err)
	assert.Equal(t, []string{"duck"}, names)

	// A missing source_connection still errors.
	other := &pipeline.Asset{
		Type:       pipeline.AssetTypeIngestr,
		Connection: "duck",
		Parameters: pipeline.ParameterMap{
			"source_table": "table1",
			"destination":  "duckdb",
		},
	}
	_, err = p.GetAllConnectionNamesForAsset(other)
	require.Error(t, err)

	// With a source connection, both connections are returned (unchanged).
	withConn := &pipeline.Asset{
		Type:       pipeline.AssetTypeIngestr,
		Connection: "duck",
		Parameters: pipeline.ParameterMap{
			"source_connection": "my-sf",
			"source_table":      "table1",
			"destination":       "duckdb",
		},
	}
	names, err = p.GetAllConnectionNamesForAsset(withConn)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"duck", "my-sf"}, names)
}

func TestPipeline_GetAllConnectionNamesForAsset_SourceAssetsAreConnectionless(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{}
	for _, assetType := range []pipeline.AssetType{
		pipeline.AssetTypeDremioSource,
		pipeline.AssetTypeFabricSource,
		pipeline.AssetTypeMsSQLSource,
	} {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()

			names, err := p.GetAllConnectionNamesForAsset(&pipeline.Asset{Type: assetType})
			require.NoError(t, err)
			assert.Empty(t, names)
		})
	}
}

func TestCustomCheckValueKeepsExactNumbers(t *testing.T) {
	t.Parallel()

	for _, value := range []string{"9007199254740993", "3014136.99", "0"} {
		var check pipeline.CustomCheck
		require.NoError(t, yaml.Unmarshal([]byte("name: c\nquery: select 1\nvalue: "+value), &check))
		assert.Equal(t, value, check.Value.String())

		asJSON, err := json.Marshal(check)
		require.NoError(t, err)
		assert.Contains(t, string(asJSON), `"value":`+value+`,`)

		asYAML, err := yaml.Marshal(check)
		require.NoError(t, err)
		assert.Contains(t, string(asYAML), "value: "+value+"\n")
	}
}
