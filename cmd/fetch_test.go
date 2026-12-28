package cmd

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func TestParseQueryVars(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rawVars  []string
		expected map[string]any
		wantErr  string
	}{
		{
			name:     "single string var",
			rawVars:  []string{"name=alice"},
			expected: map[string]any{"name": "alice"},
		},
		{
			name:     "date value stays as string",
			rawVars:  []string{"start_date=2026-01-23"},
			expected: map[string]any{"start_date": "2026-01-23"},
		},
		{
			name:     "numeric value stays as string",
			rawVars:  []string{"limit=100"},
			expected: map[string]any{"limit": "100"},
		},
		{
			name:     "value with equals sign",
			rawVars:  []string{"filter=a=b"},
			expected: map[string]any{"filter": "a=b"},
		},
		{
			name:     "multiple vars",
			rawVars:  []string{"a=1", "b=two", "c=2026-01-01"},
			expected: map[string]any{"a": "1", "b": "two", "c": "2026-01-01"},
		},
		{
			name:     "empty value is allowed",
			rawVars:  []string{"key="},
			expected: map[string]any{"key": ""},
		},
		{
			name:     "key with spaces is trimmed",
			rawVars:  []string{"  key  =value"},
			expected: map[string]any{"key": "value"},
		},
		{
			name:     "no vars returns empty map",
			expected: map[string]any{},
		},
		{
			name:     "later var overrides earlier with same key",
			rawVars:  []string{"x=first", "x=second"},
			expected: map[string]any{"x": "second"},
		},
		{
			name:     "value with spaces is trimmed",
			rawVars:  []string{"key = hello "},
			expected: map[string]any{"key": "hello"},
		},
		{
			name:     "dot-notation builds nested object",
			rawVars:  []string{"filters.start_date=2026-05-20"},
			expected: map[string]any{"filters": map[string]any{"start_date": "2026-05-20"}},
		},
		{
			name:    "multiple dot-notation vars merge into same object",
			rawVars: []string{"filters.start_date=2026-05-20", "filters.end_date=2026-05-27"},
			expected: map[string]any{"filters": map[string]any{
				"start_date": "2026-05-20",
				"end_date":   "2026-05-27",
			}},
		},
		{
			name:     "deeply nested dot-notation",
			rawVars:  []string{"a.b.c=value"},
			expected: map[string]any{"a": map[string]any{"b": map[string]any{"c": "value"}}},
		},
		{
			name:     "json object value builds nested object",
			rawVars:  []string{`filters={"start_date":"2026-05-20","end_date":"2026-05-27"}`},
			expected: map[string]any{"filters": map[string]any{"start_date": "2026-05-20", "end_date": "2026-05-27"}},
		},
		{
			name:     "json array value",
			rawVars:  []string{`client_ids=["a","b","c"]`},
			expected: map[string]any{"client_ids": []any{"a", "b", "c"}},
		},
		{
			name:     "json object merges with later dot-notation key",
			rawVars:  []string{`filters={"start_date":"2026-05-20"}`, "filters.end_date=2026-05-27"},
			expected: map[string]any{"filters": map[string]any{"start_date": "2026-05-20", "end_date": "2026-05-27"}},
		},
		{
			name:     "dot-notation key merges with later json object",
			rawVars:  []string{"filters.start_date=2026-05-20", `filters={"end_date":"2026-05-27"}`},
			expected: map[string]any{"filters": map[string]any{"start_date": "2026-05-20", "end_date": "2026-05-27"}},
		},
		{
			name:    "two json objects on same key deep-merge",
			rawVars: []string{`filters={"start_date":"2026-05-20","page":{"size":10}}`, `filters={"end_date":"2026-05-27","page":{"num":2}}`},
			expected: map[string]any{"filters": map[string]any{
				"start_date": "2026-05-20",
				"end_date":   "2026-05-27",
				"page":       map[string]any{"size": float64(10), "num": float64(2)},
			}},
		},
		{
			name:     "later scalar overrides earlier object on same key",
			rawVars:  []string{`filters={"start_date":"2026-05-20"}`, "filters=all"},
			expected: map[string]any{"filters": "all"},
		},
		{
			name:     "invalid json object stays literal string",
			rawVars:  []string{"filter={not valid json}"},
			expected: map[string]any{"filter": "{not valid json}"},
		},
		{
			name:    "empty key errors",
			rawVars: []string{"=value"},
			wantErr: `invalid variable "=value": key must not be empty`,
		},
		{
			name:    "missing equals sign errors",
			rawVars: []string{"invalid"},
			wantErr: `invalid variable "invalid": must be in key=value format`,
		},
		{
			name:    "empty dot segment errors",
			rawVars: []string{"filters..start_date=2026-05-20"},
			wantErr: `invalid variable "filters..start_date=2026-05-20": key "filters..start_date" has an empty segment`,
		},
		{
			name:    "nesting into a scalar value errors",
			rawVars: []string{"filters=value", "filters.start_date=2026-05-20"},
			wantErr: `invalid variable "filters.start_date=2026-05-20": key segment "filters" is already set to a non-object value`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result, err := parseQueryVars(tt.rawVars)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantErr, err.Error())
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestParseQueryVarsWithJinjaRendering(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		template string
		rawVars  []string
		expected string
	}{
		{
			name:     "string var renders in template",
			template: "SELECT '{{ name }}' AS val",
			rawVars:  []string{"name=alice"},
			expected: "SELECT 'alice' AS val",
		},
		{
			name:     "date var renders correctly",
			template: "SELECT DATE('{{ start_date }}') AS d",
			rawVars:  []string{"start_date=2026-01-23"},
			expected: "SELECT DATE('2026-01-23') AS d",
		},
		{
			name:     "numeric string renders as text in template",
			template: "SELECT * FROM t LIMIT {{ limit }}",
			rawVars:  []string{"limit=10"},
			expected: "SELECT * FROM t LIMIT 10",
		},
		{
			name:     "multiple vars render together",
			template: "SELECT * FROM {{ table }} WHERE date = '{{ dt }}' LIMIT {{ n }}",
			rawVars:  []string{"table=users", "dt=2026-01-01", "n=100"},
			expected: "SELECT * FROM users WHERE date = '2026-01-01' LIMIT 100",
		},
		{
			name:     "nested dot-notation var renders in template",
			template: "SELECT * FROM events WHERE date >= '{{ filters.start_date }}'",
			rawVars:  []string{"filters.start_date=2026-05-20"},
			expected: "SELECT * FROM events WHERE date >= '2026-05-20'",
		},
		{
			name:     "nested json var renders in template",
			template: "SELECT * FROM events WHERE date BETWEEN '{{ filters.start_date }}' AND '{{ filters.end_date }}'",
			rawVars:  []string{`filters={"start_date":"2026-05-20","end_date":"2026-05-27"}`},
			expected: "SELECT * FROM events WHERE date BETWEEN '2026-05-20' AND '2026-05-27'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			vars, err := parseQueryVars(tt.rawVars)
			require.NoError(t, err)

			now := time.Now()
			renderer := jinja.NewRendererWithStartEndDates(&now, &now, &now, "test-pipeline", "test-run", nil)
			for k, v := range vars {
				renderer.SetContextValue(k, v)
			}

			result, err := renderer.Render(tt.template)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestValidateFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		connection   string
		query        string
		asset        string
		environment  string
		limit        int64
		expectError  bool
		errorMsg     string
		limitedQuery string // new field to test the query after limit is applied
	}{
		{
			name:         "valid direct query mode with limit",
			connection:   "my-conn",
			query:        "SELECT * FROM table",
			limit:        10,
			expectError:  false,
			limitedQuery: "SELECT * FROM (\nSELECT * FROM table\n) as t LIMIT 10",
		},
		{
			name:         "valid direct query mode with mssql and limit",
			connection:   "my-conn",
			query:        "SELECT * FROM users",
			limit:        5,
			expectError:  false,
			limitedQuery: "SELECT TOP 5 * FROM (\nSELECT * FROM users\n) as t",
		},
		{
			name:         "valid asset mode with limit",
			asset:        "path/to/asset.sql",
			limit:        20,
			expectError:  false,
			limitedQuery: "SELECT * FROM (\nSELECT * FROM asset_table\n) as t LIMIT 20",
		},
		{
			name:         "valid asset mode with environment and limit",
			asset:        "path/to/asset.sql",
			environment:  "prod",
			limit:        15,
			expectError:  false,
			limitedQuery: "SELECT * FROM (\nSELECT * FROM asset_table\n) as t LIMIT 15",
		},
		{
			name:         "direct query with complex query and limit",
			connection:   "my-conn",
			query:        "SELECT u.*, p.status FROM users u JOIN payments p ON u.id = p.user_id",
			limit:        25,
			expectError:  false,
			limitedQuery: "SELECT * FROM (\nSELECT u.*, p.status FROM users u JOIN payments p ON u.id = p.user_id\n) as t LIMIT 25",
		},
		{
			name:        "missing query in direct mode",
			connection:  "my-conn",
			expectError: true,
			errorMsg:    "direct query mode requires both --connection and --query flags",
		},
		{
			name:        "missing connection in direct mode",
			query:       "SELECT * FROM table",
			expectError: true,
			errorMsg:    "must use either:\n1. Direct query mode (--connection and --query), or\n2. Asset mode (--asset with optional --environment), or\n3. Auto-detect mode (--asset to detect the connection and --query to run arbitrary queries)",
		},
		{
			name:        "mixing direct query and asset modes",
			connection:  "my-conn",
			query:       "SELECT * FROM table",
			asset:       "path/to/asset.sql",
			expectError: true,
			errorMsg:    "direct query mode (--connection and --query) cannot be combined with asset mode (--asset and --environment)",
		},
		{
			name:        "no flags provided",
			expectError: true,
			errorMsg:    "must use either:\n1. Direct query mode (--connection and --query), or\n2. Asset mode (--asset with optional --environment), or\n3. Auto-detect mode (--asset to detect the connection and --query to run arbitrary queries)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// First validate the flags
			err := validateFlags(tt.connection, tt.query, tt.asset, "", false, "")

			if tt.expectError {
				require.Error(t, err)
				if tt.errorMsg != "" {
					assert.Equal(t, tt.errorMsg, err.Error())
				}
				return
			}

			require.NoError(t, err)

			// If validation passed and we have a query, test the limit functionality
			if tt.query != "" {
				var conn interface{}
				if strings.Contains(tt.name, "mssql") {
					conn = &MockMSSQLDB{}
				}
				limitedQuery := addLimitToQuery(tt.query, tt.limit, conn, nil, "")
				assert.Equal(t, tt.limitedQuery, limitedQuery)
			}
		})
	}
}

func TestValidateFlagsSemanticMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		connection       string
		query            string
		asset            string
		pipeline         string
		hasSemanticFlags bool
		semanticModel    string
		wantErr          string
	}{
		{
			name:             "asset semantic mode infers connection",
			asset:            "path/to/asset.sql",
			hasSemanticFlags: true,
			semanticModel:    "sales",
		},
		{
			name:             "pipeline semantic mode requires explicit connection",
			connection:       "duckdb-default",
			pipeline:         "path/to/pipeline",
			hasSemanticFlags: true,
			semanticModel:    "sales",
		},
		{
			name:             "semantic flags require model",
			asset:            "path/to/asset.sql",
			hasSemanticFlags: true,
			wantErr:          "--semantic-model is required when using semantic query flags",
		},
		{
			name:             "semantic mode rejects raw SQL query",
			asset:            "path/to/asset.sql",
			query:            "select 1",
			hasSemanticFlags: true,
			semanticModel:    "sales",
			wantErr:          "semantic query mode cannot be combined with --query",
		},
		{
			name:             "semantic mode requires asset or pipeline",
			hasSemanticFlags: true,
			semanticModel:    "sales",
			wantErr:          "semantic query mode requires --asset or --pipeline",
		},
		{
			name:             "pipeline semantic mode without connection defers to the model connection",
			pipeline:         "path/to/pipeline",
			hasSemanticFlags: true,
			semanticModel:    "sales",
		},
		{
			name:     "pipeline flag is semantic-only",
			pipeline: "path/to/pipeline",
			wantErr:  "--pipeline can only be used with --semantic-model",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateFlags(tt.connection, tt.query, tt.asset, tt.pipeline, tt.hasSemanticFlags, tt.semanticModel)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantErr, err.Error())
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestParseSemanticDimensionRef(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		gran    string
		wantErr bool
	}{
		{name: "plain dimension", raw: "country", want: "country"},
		{name: "time granularity", raw: "order_date:month", want: "order_date", gran: "month"},
		{name: "empty", raw: "", wantErr: true},
		{name: "too many separators", raw: "a:b:c", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := parseSemanticDimensionRef(tt.raw)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Name)
			assert.Equal(t, tt.gran, got.Granularity)
		})
	}
}

func TestParseSemanticSortSpec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		dir     string
		wantErr bool
	}{
		{name: "default direction", raw: "country", want: "country"},
		{name: "descending", raw: "revenue:desc", want: "revenue", dir: "desc"},
		{name: "uppercase direction", raw: "order_date:ASC", want: "order_date", dir: "asc"},
		{name: "invalid direction", raw: "revenue:sideways", wantErr: true},
		{name: "too many separators", raw: "a:b:c", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := parseSemanticSortSpec(tt.raw)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Name)
			assert.Equal(t, tt.dir, got.Direction)
		})
	}
}

func TestSemanticFilterInputs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     []string
		want    []string
		wantErr bool
	}{
		{
			name: "single filter",
			raw:  []string{`{"dimension":"country","operator":"equals","value":"US"}`},
			want: []string{`{"dimension":"country","operator":"equals","value":"US"}`},
		},
		{
			name: "comma split object",
			raw:  []string{`{"dimension":"country"`, `"operator":"equals"`, `"value":"US"}`},
			want: []string{`{"dimension":"country","operator":"equals","value":"US"}`},
		},
		{
			name: "comma split array value",
			raw:  []string{`{"dimension":"country"`, `"operator":"in"`, `"value":["US"`, `"DE"]}`},
			want: []string{`{"dimension":"country","operator":"in","value":["US","DE"]}`},
		},
		{
			name: "multiple filters",
			raw: []string{
				`{"dimension":"country"`,
				`"operator":"equals"`,
				`"value":"US"}`,
				`{"dimension":"status","operator":"equals","value":"completed"}`,
			},
			want: []string{
				`{"dimension":"country","operator":"equals","value":"US"}`,
				`{"dimension":"status","operator":"equals","value":"completed"}`,
			},
		},
		{
			name:    "incomplete object",
			raw:     []string{`{"dimension":"country"`},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := semanticFilterInputs(tt.raw)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestLoadRepoSemanticModelsUsesConfigDirectory(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	projectDir := filepath.Join(tmpDir, "project")
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "semantic"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(projectDir, "semantic"), 0o755))

	rootModel := []byte(`schema: v1
name: root_orders
source:
  table: root_orders
metrics:
  - name: revenue
    expression: sum(amount)
`)
	projectModel := []byte(`schema: v1
name: orders
source:
  table: orders
metrics:
  - name: revenue
    expression: sum(amount)
`)
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "semantic", "root_orders.yml"), rootModel, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(projectDir, "semantic", "orders.yml"), projectModel, 0o644))

	configPath := filepath.Join(projectDir, ".bruin.yml")
	models, semanticPath, err := loadRepoSemanticModels(afero.NewOsFs(), configPath, filepath.Join(projectDir, "pipelines", "daily", "assets", "orders.sql"))
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(projectDir, "semantic"), semanticPath)
	assert.Contains(t, models, "orders")
	assert.NotContains(t, models, "root_orders")
}

func TestLoadRepoSemanticModelsUsesPipelineRepoWhenConfigIsOutsideIt(t *testing.T) {
	t.Parallel()

	workspaceDir := t.TempDir()
	repoDir := filepath.Join(workspaceDir, "cloned-repo")
	require.NoError(t, os.MkdirAll(filepath.Join(workspaceDir, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "semantic", "orders.yml"), []byte(`schema: v1
name: orders
source:
  table: orders
metrics:
  - name: revenue
    expression: sum(amount)
`), 0o644))

	configPath := filepath.Join(workspaceDir, ".bruin.yml")
	models, semanticPath, err := loadRepoSemanticModels(afero.NewOsFs(), configPath, filepath.Join(repoDir, "analytics"))
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(repoDir, "semantic"), semanticPath)
	assert.Contains(t, models, "orders")
}

func TestLoadRepoSemanticModelsFallsBackToConfigDirectoryWhenRepoHasNoSemanticDir(t *testing.T) {
	t.Parallel()

	workspaceDir := t.TempDir()
	repoDir := filepath.Join(workspaceDir, "cloned-repo")
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(workspaceDir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(workspaceDir, "semantic", "orders.yml"), []byte(`schema: v1
name: orders
source:
  table: orders
metrics:
  - name: revenue
    expression: sum(amount)
`), 0o644))

	configPath := filepath.Join(workspaceDir, ".bruin.yml")
	models, semanticPath, err := loadRepoSemanticModels(afero.NewOsFs(), configPath, filepath.Join(repoDir, "analytics"))
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(workspaceDir, "semantic"), semanticPath)
	assert.Contains(t, models, "orders")
}

func TestLoadRepoSemanticModelsFallsBackToConfigDirectoryOutsideGitRepo(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "semantic", "orders.yml"), []byte(`schema: v1
name: orders
source:
  table: orders
metrics:
  - name: revenue
    expression: sum(amount)
`), 0o644))

	configPath := filepath.Join(tmpDir, ".bruin.yml")
	models, semanticPath, err := loadRepoSemanticModels(afero.NewOsFs(), configPath, filepath.Join(tmpDir, "analytics"))
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(tmpDir, "semantic"), semanticPath)
	assert.Contains(t, models, "orders")
}

func TestLoadRepoSemanticModelsTreatsSymlinkedConfigInsideRepoAsInside(t *testing.T) {
	t.Parallel()

	realDir := t.TempDir()
	linkDir := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(realDir, linkDir))

	repoDir := filepath.Join(realDir, "repo")
	projectDir := filepath.Join(repoDir, "project")
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, "semantic"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(projectDir, "semantic"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(projectDir, "semantic", "orders.yml"), []byte(`schema: v1
name: orders
source:
  table: orders
metrics:
  - name: revenue
    expression: sum(amount)
`), 0o644))

	configPath := filepath.Join(linkDir, "repo", "project", ".bruin.yml")
	models, semanticPath, err := loadRepoSemanticModels(afero.NewOsFs(), configPath, filepath.Join(projectDir, "pipelines", "daily"))
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(linkDir, "repo", "project", "semantic"), semanticPath)
	assert.Contains(t, models, "orders")
}

func TestQueryRendererRendersPipelineMacroWithListArgument(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 24, 0, 0, 0, 0, time.UTC)
	pl := &pipeline.Pipeline{
		Name: "issue_758",
		Macros: []pipeline.Macro{
			`{% macro generate_surrogate_key(columns) -%}
MD5(CONCAT_WS('||',
    {%- for col in columns %}
        CAST({{ col }} AS VARCHAR)
        {%- if not loop.last %}, {% endif %}
    {%- endfor %}
))
{%- endmacro %}`,
		},
	}
	asset := &pipeline.Asset{Name: "issue_758.game_team"}
	renderer := newQueryRenderer(now, now, pl.Name, nil, pipelineMacroContent(pl))
	extractor := &query.WholeFileExtractor{
		Fs:       afero.NewMemMapFs(),
		Renderer: renderer,
	}

	runCtx := context.WithValue(context.Background(), pipeline.RunConfigStartDate, now)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, now)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, now)
	runCtx = context.WithValue(runCtx, pipeline.RunConfigRunID, "test-run")

	clonedExtractor, err := extractor.CloneForAsset(runCtx, pl, asset)
	require.NoError(t, err)

	queries, err := clonedExtractor.ExtractQueriesFromString(`select
  {{ generate_surrogate_key(['team.game_id', 'team.team_id']) }} as game_team_id`)
	require.NoError(t, err)
	require.Len(t, queries, 1)
	assert.Contains(t, queries[0].Query, "CAST(team.game_id AS VARCHAR)")
	assert.Contains(t, queries[0].Query, "CAST(team.team_id AS VARCHAR)")
}

// MockMSSQLDB implements the Limiter interface like mssql.DB does.
type MockMSSQLDB struct{}

func (m *MockMSSQLDB) Limit(query string, limit int64) string {
	query = strings.TrimRight(query, "; \n\t")
	return fmt.Sprintf("SELECT TOP %d * FROM (\n%s\n) as t", limit, query)
}

func TestAddLimitToQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		query    string
		limit    int64
		conn     interface{}
		expected string
	}{
		{
			name:     "basic query without limiter",
			query:    "SELECT * FROM table",
			limit:    10,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT * FROM table\n) as t LIMIT 10",
		},
		{
			name:     "query with semicolon and whitespace",
			query:    "SELECT * FROM table; \n\t",
			limit:    5,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT * FROM table\n) as t LIMIT 5",
		},
		{
			name:     "query with mssql connection",
			query:    "SELECT * FROM table",
			limit:    20,
			conn:     &MockMSSQLDB{},
			expected: "SELECT TOP 20 * FROM (\nSELECT * FROM table\n) as t",
		},
		{
			// Oracle has no LIMIT clause, so the fallback must use the connection's ROWNUM wrapper.
			name:     "query with oracle connection",
			query:    "SELECT id FROM orders AS OF TIMESTAMP SYSTIMESTAMP ORDER BY id;",
			limit:    3,
			conn:     &oracle.Client{},
			expected: "SELECT * FROM (\nSELECT id FROM orders AS OF TIMESTAMP SYSTIMESTAMP ORDER BY id\n) WHERE ROWNUM <= 3",
		},
		{
			name:     "complex query with joins",
			query:    "SELECT a.*, b.name FROM table_a a JOIN table_b b ON a.id = b.id",
			limit:    15,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT a.*, b.name FROM table_a a JOIN table_b b ON a.id = b.id\n) as t LIMIT 15",
		},
		{
			name:     "query with multiple semicolons",
			query:    "SELECT * FROM table;;;;  \n\t",
			limit:    7,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT * FROM table\n) as t LIMIT 7",
		},
		{
			name:     "query with subquery",
			query:    "SELECT * FROM (SELECT id, name FROM users WHERE active = true) u",
			limit:    25,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT * FROM (SELECT id, name FROM users WHERE active = true) u\n) as t LIMIT 25",
		},
		{
			name:     "mssql with complex query",
			query:    "SELECT u.*, p.status FROM users u LEFT JOIN payments p ON u.id = p.user_id WHERE p.amount > 100",
			limit:    30,
			conn:     &MockMSSQLDB{},
			expected: "SELECT TOP 30 * FROM (\nSELECT u.*, p.status FROM users u LEFT JOIN payments p ON u.id = p.user_id WHERE p.amount > 100\n) as t",
		},
		{
			name:     "zero limit query",
			query:    "SELECT * FROM table",
			limit:    0,
			conn:     nil,
			expected: "SELECT * FROM (\nSELECT * FROM table\n) as t LIMIT 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := addLimitToQuery(tt.query, tt.limit, tt.conn, nil, "")
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestFormatBigRatAsDecimal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "integer value",
			input:    "42",
			expected: "42",
		},
		{
			name:     "terminating decimal",
			input:    "32097247/500000",
			expected: "64.194494",
		},
		{
			name:     "negative terminating decimal",
			input:    "-111/100",
			expected: "-1.11",
		},
		{
			name:     "trailing zeros are trimmed",
			input:    "12500/1000",
			expected: "12.5",
		},
		{
			name:     "non-terminating decimal fallback",
			input:    "1/3",
			expected: "0.33333333333333333333333333333333333333",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rat, ok := new(big.Rat).SetString(tt.input)
			require.True(t, ok)

			assert.Equal(t, tt.expected, formatBigRatAsDecimal(rat))
		})
	}
}

func TestFormatQueryRowsForJSON(t *testing.T) {
	t.Parallel()

	decimalRat, ok := new(big.Rat).SetString("32097247/500000")
	require.True(t, ok)

	repeatingRat, ok := new(big.Rat).SetString("1/3")
	require.True(t, ok)

	input := [][]interface{}{
		{"abc", decimalRat, 100},
		{nil, repeatingRat, true},
	}

	formatted := formatQueryRowsForJSON(input)

	require.Len(t, formatted, 2)
	assert.Equal(t, json.Number("64.194494"), formatted[0][1])
	assert.Equal(t, json.Number("0.33333333333333333333333333333333333333"), formatted[1][1])
	assert.Nil(t, formatted[1][0])
	assert.Equal(t, 100, formatted[0][2])
	assert.Equal(t, true, formatted[1][2])

	// Original result rows should stay untouched.
	assert.Same(t, decimalRat, input[0][1])
	assert.Same(t, repeatingRat, input[1][1])
}

func TestFormatQueryRowsForJSON_Marshal(t *testing.T) {
	t.Parallel()

	rat, ok := new(big.Rat).SetString("32097247/500000")
	require.True(t, ok)

	var nilRat *big.Rat

	tests := []struct {
		name     string
		cell     interface{}
		expected string
	}{
		{
			name:     "big rat marshals as number",
			cell:     rat,
			expected: `[[64.194494]]`,
		},
		{
			name:     "nil big rat marshals as null",
			cell:     nilRat,
			expected: `[[null]]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rows := formatQueryRowsForJSON([][]interface{}{{tt.cell}})

			payload, err := json.Marshal(rows)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, string(payload))
		})
	}
}

type failingCSVWriter struct{}

func (failingCSVWriter) Write([]byte) (int, error) {
	return 0, io.ErrClosedPipe
}

func TestWriteQueryResultsCSV(t *testing.T) {
	t.Parallel()

	result := &query.QueryResult{
		Columns: []string{"name"},
		Rows:    [][]interface{}{{"bruin"}},
	}

	t.Run("flush error", func(t *testing.T) {
		t.Parallel()
		require.ErrorIs(t, writeQueryResultsCSV(failingCSVWriter{}, result), io.ErrClosedPipe)
	})

	t.Run("successful output", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		require.NoError(t, writeQueryResultsCSV(&out, result))
		assert.Equal(t, "name\nbruin\n", out.String())
	})
}

func pgNumeric(t *testing.T, text string) pgtype.Numeric {
	t.Helper()
	var n pgtype.Numeric
	require.NoError(t, n.Scan(text))
	return n
}

func TestFormatPgNumericCells(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		cell         interface{}
		expectedText string
		expectedJSON string
	}{
		{name: "rounded percentage", cell: pgNumeric(t, "42.86"), expectedText: "42.86", expectedJSON: "42.86"},
		{name: "keeps scale", cell: pgNumeric(t, "-1.50"), expectedText: "-1.50", expectedJSON: "-1.50"},
		{name: "integer", cell: pgNumeric(t, "100"), expectedText: "100", expectedJSON: "100"},
		{name: "small fraction", cell: pgNumeric(t, "0.000001"), expectedText: "0.000001", expectedJSON: "0.000001"},
		{
			name:         "beyond float64 precision",
			cell:         pgNumeric(t, "123456789012345678901234567890.123456789"),
			expectedText: "123456789012345678901234567890.123456789",
			expectedJSON: "123456789012345678901234567890.123456789",
		},
		{name: "NaN", cell: pgNumeric(t, "NaN"), expectedText: "NaN", expectedJSON: `"NaN"`},
		{name: "infinity", cell: pgNumeric(t, "Infinity"), expectedText: "Infinity", expectedJSON: `"Infinity"`},
		{name: "negative infinity", cell: pgNumeric(t, "-Infinity"), expectedText: "-Infinity", expectedJSON: `"-Infinity"`},
		{name: "null", cell: pgtype.Numeric{}, expectedText: "", expectedJSON: "null"},
		{
			name:         "numeric array",
			cell:         []interface{}{pgNumeric(t, "1.5"), pgNumeric(t, "2.25"), nil},
			expectedText: "[1.5 2.25 <nil>]",
			expectedJSON: "[1.5,2.25,null]",
		},
		{
			name:         "numeric array with special values",
			cell:         []interface{}{pgNumeric(t, "Infinity"), pgNumeric(t, "-Infinity"), pgNumeric(t, "NaN")},
			expectedText: "[Infinity -Infinity NaN]",
			expectedJSON: `["Infinity","-Infinity","NaN"]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assertQueryCellOutputs(t, tt.cell, tt.expectedText, tt.expectedJSON)
		})
	}
}

// assertQueryCellOutputs checks how a single cell prints in csv, table and JSON output.
func assertQueryCellOutputs(t *testing.T, cell interface{}, expectedText, expectedJSON string) {
	t.Helper()

	row := []interface{}{cell}
	assert.Equal(t, []string{expectedText}, formatQueryRowForCSV(row))

	var table strings.Builder
	renderTable(&table, []string{"value"}, [][]interface{}{row})
	if expectedText != "" {
		assert.Contains(t, table.String(), " "+expectedText+" ")
	}

	payload, err := json.Marshal(formatQueryRowForJSON(row))
	require.NoError(t, err)
	assert.Equal(t, "["+expectedJSON+"]", string(payload))
}

func TestWriteCSVFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		columns  []string
		rows     [][]interface{}
		expected [][]string
	}{
		{
			name:    "basic data",
			columns: []string{"id", "name"},
			rows: [][]interface{}{
				{1, "alice"},
				{2, "bob"},
			},
			expected: [][]string{
				{"id", "name"},
				{"1", "alice"},
				{"2", "bob"},
			},
		},
		{
			name:    "with nil values",
			columns: []string{"id", "value"},
			rows: [][]interface{}{
				{1, nil},
				{2, "test"},
			},
			expected: [][]string{
				{"id", "value"},
				{"1", ""},
				{"2", "test"},
			},
		},
		{
			name:     "empty rows",
			columns:  []string{"col1", "col2"},
			rows:     nil,
			expected: [][]string{{"col1", "col2"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tmpDir := t.TempDir()
			tmpFile := filepath.Join(tmpDir, "test.csv")

			err := writeCSVFile(tmpFile, tt.columns, tt.rows)
			require.NoError(t, err)

			file, err := os.Open(tmpFile)
			require.NoError(t, err)
			defer file.Close()

			reader := csv.NewReader(file)
			records, err := reader.ReadAll()
			require.NoError(t, err)

			assert.Equal(t, tt.expected, records)
		})
	}
}

func TestQueryExecutionSummaryRows(t *testing.T) {
	t.Parallel()

	affectedRows := int64(1134)
	rows := queryExecutionSummaryRows(&query.QueryExecutionSummary{
		JobID:               "bquxjob_123",
		StatementType:       "UPDATE",
		TotalBytesProcessed: 11 * 1024 * 1024 * 1024,
		TotalBytesBilled:    12 * 1024 * 1024 * 1024,
		SlotMillis:          2500,
		DMLAffectedRows:     &affectedRows,
		DMLStats: &query.DMLStatistics{
			UpdatedRowCount: 1134,
		},
	})

	assert.Equal(t, [][]string{
		{"Statement type", "UPDATE"},
		{"Rows affected", "1,134"},
		{"Rows modified", "1,134"},
		{"Bytes processed", "11.00 GB"},
		{"Bytes billed", "12.00 GB"},
		{"Slot time", "2.5s"},
		{"Job", "bquxjob_123"},
	}, rows)
}

func TestExportResultsToMultipleCSV(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		numRows       int
		splitRows     int
		expectedFiles int
		rowsPerFile   []int
	}{
		{
			name:          "exact split",
			numRows:       10,
			splitRows:     5,
			expectedFiles: 2,
			rowsPerFile:   []int{5, 5},
		},
		{
			name:          "with remainder",
			numRows:       10,
			splitRows:     4,
			expectedFiles: 3,
			rowsPerFile:   []int{4, 4, 2},
		},
		{
			name:          "single file when rows less than split",
			numRows:       3,
			splitRows:     10,
			expectedFiles: 1,
			rowsPerFile:   []int{3},
		},
		{
			name:          "empty result creates single file",
			numRows:       0,
			splitRows:     10,
			expectedFiles: 1,
			rowsPerFile:   []int{0},
		},
		{
			name:          "one million rows example from issue",
			numRows:       1000000,
			splitRows:     400000,
			expectedFiles: 3,
			rowsPerFile:   []int{400000, 400000, 200000},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tmpDir := t.TempDir()

			err := os.MkdirAll(filepath.Join(tmpDir, ".git"), 0o755)
			require.NoError(t, err)

			columns := []string{"id", "name", "value"}
			rows := make([][]interface{}, tt.numRows)
			for i := range tt.numRows {
				rows[i] = []interface{}{i, fmt.Sprintf("name_%d", i), i * 100}
			}

			result := &query.QueryResult{
				Columns: columns,
				Rows:    rows,
			}

			paths, err := exportResultsToMultipleCSV(result, tmpDir, tt.splitRows)
			require.NoError(t, err)
			assert.Len(t, paths, tt.expectedFiles)

			for i, path := range paths {
				assert.FileExists(t, path)

				file, err := os.Open(path)
				require.NoError(t, err)
				defer file.Close()

				reader := csv.NewReader(file)
				records, err := reader.ReadAll()
				require.NoError(t, err)

				expectedRowsWithHeader := tt.rowsPerFile[i] + 1
				assert.Len(t, records, expectedRowsWithHeader, "file %d should have %d rows (including header)", i+1, expectedRowsWithHeader)

				assert.Equal(t, columns, records[0], "header should match columns")

				assert.Contains(t, filepath.Base(path), fmt.Sprintf("_part%d.csv", i+1))
			}
		})
	}
}

func TestWriteAggregatedQueryLog(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logDir := filepath.Join(tmpDir, "logs", "queries")
	require.NoError(t, os.MkdirAll(logDir, 0o755))

	base := time.Date(2026, 8, 12, 10, 0, 0, 0, time.UTC)
	// Write per-query files out of chronological order to prove the aggregate is sorted.
	writeLog := func(name string, log QueryLog) {
		data, err := json.MarshalIndent(log, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(logDir, name), data, 0o600))
	}
	writeLog("query_2.json", QueryLog{Query: "SELECT 2", Timestamp: base.Add(2 * time.Second), Connection: "duckdb", Success: true})
	writeLog("query_1.json", QueryLog{Query: "SELECT 1", Timestamp: base.Add(1 * time.Second), Connection: "duckdb", Success: true})
	// Non-JSON files must be ignored.
	require.NoError(t, os.WriteFile(filepath.Join(logDir, "notes.txt"), []byte("ignore me"), 0o600))

	targetPath := filepath.Join(tmpDir, "accumulated", "query-log.json")

	require.NoError(t, writeAggregatedQueryLog(logDir, targetPath))

	data, err := os.ReadFile(targetPath)
	require.NoError(t, err)

	var got []QueryLog
	require.NoError(t, json.Unmarshal(data, &got))
	require.Len(t, got, 2)
	assert.Equal(t, "SELECT 1", got[0].Query, "entries should be sorted by timestamp ascending")
	assert.Equal(t, "SELECT 2", got[1].Query)

	// A subsequent query should be reflected without dropping earlier ones.
	writeLog("query_3.json", QueryLog{Query: "SELECT 3", Timestamp: base.Add(3 * time.Second), Connection: "duckdb", Success: true})
	require.NoError(t, writeAggregatedQueryLog(logDir, targetPath))

	data, err = os.ReadFile(targetPath)
	require.NoError(t, err)
	got = nil
	require.NoError(t, json.Unmarshal(data, &got))
	require.Len(t, got, 3)
	assert.Equal(t, "SELECT 3", got[2].Query)

	// No leftover temp files in the target directory (only the accumulated file
	// and its lock file are expected).
	remaining, err := os.ReadDir(filepath.Dir(targetPath))
	require.NoError(t, err)
	for _, entry := range remaining {
		assert.NotContains(t, entry.Name(), ".tmp-", "no temp files should remain")
	}
}

func TestWriteAggregatedQueryLogCapsRows(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logDir := filepath.Join(tmpDir, "logs", "queries")
	require.NoError(t, os.MkdirAll(logDir, 0o755))

	rows := make([][]interface{}, 0, 50)
	for i := range 50 {
		rows = append(rows, []interface{}{float64(i)})
	}
	perQueryPath := filepath.Join(logDir, "query_1.json")
	data, err := json.MarshalIndent(QueryLog{
		Query:       "SELECT n FROM big",
		Timestamp:   time.Date(2026, 8, 12, 10, 0, 0, 0, time.UTC),
		Connection:  "duckdb",
		Success:     true,
		Columns:     []string{"n"},
		Rows:        rows,
		Description: "after rows",
	}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(perQueryPath, data, 0o600))

	targetPath := filepath.Join(tmpDir, "accumulated", "query-log.json")
	require.NoError(t, writeAggregatedQueryLog(logDir, targetPath))

	aggData, err := os.ReadFile(targetPath)
	require.NoError(t, err)
	var got []QueryLog
	require.NoError(t, json.Unmarshal(aggData, &got))
	require.Len(t, got, 1)
	assert.Len(t, got[0].Rows, aggregatedQueryLogMaxRows, "aggregate entry rows should be capped")
	assert.InDelta(t, float64(0), got[0].Rows[0][0], 1e-9, "cap should keep the first rows in order")
	assert.InDelta(t, float64(aggregatedQueryLogMaxRows-1), got[0].Rows[aggregatedQueryLogMaxRows-1][0], 1e-9)
	assert.Equal(t, "after rows", got[0].Description, "fields after the skipped rows should be kept")

	perQueryData, err := os.ReadFile(perQueryPath)
	require.NoError(t, err)
	var perQuery QueryLog
	require.NoError(t, json.Unmarshal(perQueryData, &perQuery))
	assert.Len(t, perQuery.Rows, 50, "per-query file should be untouched")
}

func TestSaveQueryLogKeepsAllRows(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, ".git"), 0o755))

	rows := make([][]interface{}, aggregatedQueryLogMaxRows+30)
	for i := range rows {
		rows[i] = []interface{}{i, fmt.Sprintf("\"row\" <%d>", i)}
	}
	result := &query.QueryResult{Columns: []string{"n", "s"}, Rows: rows}
	opts := QueryLogOptions{Asset: tmpDir, Environment: "dev", Limit: 5, Description: "desc"}
	require.NoError(t, saveQueryLog("SELECT n", "conn", result, nil, opts))

	logDir := filepath.Join(tmpDir, "logs", "queries")
	entries, err := os.ReadDir(logDir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the finished log should remain")
	require.Equal(t, ".json", filepath.Ext(entries[0].Name()))

	data, err := os.ReadFile(filepath.Join(logDir, entries[0].Name()))
	require.NoError(t, err)
	var log QueryLog
	require.NoError(t, json.Unmarshal(data, &log))
	assert.Equal(t, "SELECT n", log.Query)
	assert.Equal(t, "conn", log.Connection)
	assert.Equal(t, "dev", log.Environment)
	assert.Equal(t, int64(5), log.Limit)
	assert.Equal(t, "desc", log.Description)
	assert.True(t, log.Success)
	assert.False(t, log.Timestamp.IsZero())
	assert.Equal(t, []string{"n", "s"}, log.Columns)
	require.Len(t, log.Rows, len(rows))
	assert.Equal(t, []interface{}{float64(len(rows) - 1), fmt.Sprintf("\"row\" <%d>", len(rows)-1)}, log.Rows[len(rows)-1])

	// The aggregate reads the streamed format, where the outcome follows the rows.
	targetPath := filepath.Join(tmpDir, "aggregated.json")
	require.NoError(t, writeAggregatedQueryLog(logDir, targetPath))
	aggData, err := os.ReadFile(targetPath)
	require.NoError(t, err)
	var got []QueryLog
	require.NoError(t, json.Unmarshal(aggData, &got))
	require.Len(t, got, 1)
	assert.Len(t, got[0].Rows, aggregatedQueryLogMaxRows)
	assert.True(t, got[0].Success)
	assert.True(t, log.Timestamp.Equal(got[0].Timestamp))
}

func TestSaveQueryLogRecordsError(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, ".git"), 0o755))
	require.NoError(t, saveQueryLog("SELECT boom", "conn", nil, assert.AnError, QueryLogOptions{Asset: tmpDir}))

	paths, err := filepath.Glob(filepath.Join(tmpDir, "logs", "queries", "*.json"))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	data, err := os.ReadFile(paths[0])
	require.NoError(t, err)
	var log QueryLog
	require.NoError(t, json.Unmarshal(data, &log))
	assert.False(t, log.Success)
	assert.Equal(t, assert.AnError.Error(), log.Error)
	assert.Empty(t, log.Rows)
}

func TestCloudQuerierSelectWithSchema(t *testing.T) {
	t.Run("maps the columnar result", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "/connection-sets/9/query", r.URL.Path)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"columns":      []string{"n"},
				"column_types": []string{"INT8"},
				"rows":         [][]any{{1}},
			})
		}))
		defer server.Close()
		t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

		q := &cloudQuerier{client: bruincloud.NewAPIClient("k"), connectionSetID: 9, connectionName: "c"}
		res, err := q.SelectWithSchema(context.Background(), &query.Query{Query: "SELECT 1 AS n"})
		require.NoError(t, err)
		assert.Equal(t, []string{"n"}, res.Columns)
		assert.Equal(t, []string{"INT8"}, res.ColumnTypes)
		// Cells decode as json.Number to preserve precision.
		assert.Equal(t, [][]interface{}{{json.Number("1")}}, res.Rows)
	})

	t.Run("pads column types when the server omits them", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"columns": []string{"a", "b", "c"},
				"rows":    [][]any{},
			})
		}))
		defer server.Close()
		t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

		q := &cloudQuerier{client: bruincloud.NewAPIClient("k"), connectionSetID: 1, connectionName: "c"}
		res, err := q.SelectWithSchema(context.Background(), &query.Query{Query: "SELECT * FROM t"})
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "c"}, res.Columns)
		assert.Equal(t, []string{"", "", ""}, res.ColumnTypes)
	})

	t.Run("applies a smaller --limit client-side", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"columns": []string{"n"},
				"rows":    [][]any{{1}, {2}, {3}, {4}, {5}},
			})
		}))
		defer server.Close()
		t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)

		q := &cloudQuerier{client: bruincloud.NewAPIClient("k"), connectionSetID: 1, connectionName: "c", limit: 2}
		res, err := q.SelectWithSchema(context.Background(), &query.Query{Query: "SELECT n FROM t"})
		require.NoError(t, err)
		assert.Len(t, res.Rows, 2)
	})
}

func writeCloudQueryConfig(t *testing.T, bruinConnections string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), ".bruin.yml")
	content := "environments:\n  default:\n    connections:\n      postgres:\n        - name: warehouse\n          use_cloud: true\n" + bruinConnections
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func runCloudQuery(t *testing.T, configPath string, extraArgs ...string) (string, error) {
	t.Helper()
	authorization, _, err := runCloudQueryCapturingTeam(t, configPath, extraArgs...)
	return authorization, err
}

// runCloudQueryCapturingTeam is runCloudQuery that also returns the X-Bruin-Team header sent.
func runCloudQueryCapturingTeam(t *testing.T, configPath string, extraArgs ...string) (string, string, error) {
	t.Helper()
	var authorization, team string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/connection-sets/9/query", r.URL.Path)
		authorization = r.Header.Get("Authorization")
		team = r.Header.Get("X-Bruin-Team")
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []string{"n"}, "rows": [][]any{{1}}})
	}))
	t.Cleanup(server.Close)
	t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
	t.Setenv("BRUIN_CLOUD_CONNECTION_SET_ID", "9")
	t.Setenv("BRUIN_CLOUD_API_KEY", "")

	args := append([]string{"query", "--config-file", configPath, "--connection", "warehouse", "--query", "SELECT 1", "--output", "json"}, extraArgs...)
	cmd := Query()
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), args)
	return authorization, team, err
}

func TestCloudQueryRequiresConnectionSetID(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	bruinToken := "      bruin:\n        - name: agent-cloud-cli-token\n          api_token: yml-token\n"
	authorization, err := runCloudQuery(t, writeCloudQueryConfig(t, bruinToken), "--cloud-connection-set-id", "0")
	require.Error(t, err)
	assert.Empty(t, authorization, "no request should be sent without a connection set id")
}

func TestCloudQueryAPIKey(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	bruinToken := "      bruin:\n        - name: agent-cloud-cli-token\n          api_token: yml-token\n"

	tests := []struct {
		name          string
		bruin         string
		args          []string
		authorization string
	}{
		{name: "falls back to the bruin connection in .bruin.yml", bruin: bruinToken, authorization: "Bearer yml-token"},
		{name: "the flag wins over .bruin.yml", bruin: bruinToken, args: []string{"--cloud-api-key", "flag-token"}, authorization: "Bearer flag-token"},
		{name: "fails without any key"},
		{name: "does not send the token to a different Cloud API", bruin: bruinToken + "          api_url: https://other.example.com\n"},
	}

	for _, tt := range tests { //nolint:paralleltest
		t.Run(tt.name, func(t *testing.T) {
			authorization, err := runCloudQuery(t, writeCloudQueryConfig(t, tt.bruin), tt.args...)
			if tt.authorization == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.authorization, authorization)
		})
	}
}

func TestCloudQuerySendsConnectionTeam(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	bruin := "      bruin:\n        - name: cloud\n          api_token: yml-token\n          team: conn-team\n"

	_, team, err := runCloudQueryCapturingTeam(t, writeCloudQueryConfig(t, bruin))
	require.NoError(t, err)
	assert.Equal(t, "conn-team", team)

	_, team, err = runCloudQueryCapturingTeam(t, writeCloudQueryConfig(t, bruin), "--cloud-api-key", "flag-token")
	require.NoError(t, err)
	assert.Empty(t, team, "the connection's team only applies with the connection's token")
}

func TestCloudQuerySoftLimit(t *testing.T) { //nolint:paralleltest // uses t.Setenv
	bruinToken := "      bruin:\n        - name: agent-cloud-cli-token\n          api_token: yml-token\n"

	for _, tt := range []struct {
		name       string
		args       []string
		wantBypass bool
	}{
		{name: "soft limit enforced by default"},
		{name: "the bypass flag is forwarded to Bruin Cloud", args: []string{"--dangerously-bypass-soft-limits"}, wantBypass: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var body map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				_ = json.NewEncoder(w).Encode(map[string]any{"columns": []string{"n"}, "rows": [][]any{{1}}})
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRUIN_CLOUD_BASE_URL", server.URL)
			t.Setenv("BRUIN_CLOUD_CONNECTION_SET_ID", "9")
			t.Setenv("BRUIN_CLOUD_API_KEY", "")

			cmd := Query()
			cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			args := append([]string{"query", "--config-file", writeCloudQueryConfig(t, bruinToken), "--connection", "warehouse", "--query", "SELECT 1", "--output", "json"}, tt.args...)
			require.NoError(t, cmd.Run(t.Context(), args))

			bypass, sent := body["bypass_soft_limit"]
			assert.Equal(t, tt.wantBypass, sent)
			if tt.wantBypass {
				assert.Equal(t, true, bypass)
			}
		})
	}
}
