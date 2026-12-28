package main_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/e2e"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/stretchr/testify/require"
)

// loadPipelineState loads a pipeline state from a JSON expectation file.
// It replaces the __RUNTIME_OS__ placeholder with the actual runtime OS.
func loadPipelineState(currentFolder, filename string) *scheduler.PipelineState {
	filePath := filepath.Join(currentFolder, "test-pipelines/continue-pipeline/expectations", filename)
	content, err := os.ReadFile(filePath)
	if err != nil {
		panic(err)
	}

	// Replace the runtime OS placeholder with the actual OS
	contentStr := strings.ReplaceAll(string(content), "__RUNTIME_OS__", runtime.GOOS)

	var state scheduler.PipelineState
	if err := json.Unmarshal([]byte(contentStr), &state); err != nil {
		panic(err)
	}

	return &state
}

func bruinBinary(currentFolder string) string {
	executable := "bruin"
	if runtime.GOOS == "windows" {
		executable = "bruin.exe"
	}
	return filepath.Join(currentFolder, "../bin", executable)
}

func cleanupDuckDBFiles(t *testing.T) {
	duckdbFilesDir := "duckdb-files"

	if err := os.RemoveAll(duckdbFilesDir); err != nil {
		t.Fatalf("Failed to remove duckdb-files directory: %v", err)
	}

	if err := os.MkdirAll(duckdbFilesDir, 0o755); err != nil {
		t.Fatalf("Failed to create duckdb-files directory: %v", err)
	}
}

//nolint:maintidx,paralleltest
func TestIndividualTasks(t *testing.T) {
	cleanupDuckDBFiles(t)

	// Check if parallel execution is enabled via environment variable
	if os.Getenv("ENABLE_PARALLEL") == "1" {
		t.Parallel()
	}

	currentFolder, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get current working directory: %v", err)
	}

	binary := bruinBinary(currentFolder)

	tests := []struct {
		name        string
		task        e2e.Task
		maxDuration time.Duration
	}{
		{
			name: "builtin-policies",
			task: e2e.Task{
				Name:    "builtin-policies",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-builtin")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 2 assets across 1 pipeline"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "custom-policies",
			task: e2e.Task{
				Name:    "custom-policies",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-custom")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 1 assets across 1 pipeline"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "policy-selector",
			task: e2e.Task{
				Name:    "policy-selector",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-selector")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 1 assets across 1 pipeline"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "policy-non-compliance",
			task: e2e.Task{
				Name:    "policy-non-compliance",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-non-compliant")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Output:   "Checked 1 pipeline and found 3 issues",
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "policy-validate-single-asset",
			task: e2e.Task{
				Name:    "policy-validate-single-asset",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-validate-single-asset/assets/target.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "policy-variables",
			task: e2e.Task{
				Name:    "policy-variables",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-variables/assets/target.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "policy-variables-fail",
			task: e2e.Task{
				Name:    "policy-variables-fail",
				Command: binary,
				Args:    []string{"validate", "--var", `message="This should fail"`, filepath.Join(currentFolder, "test-pipelines/policies-variables/assets/target.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "parse-whole-pipeline",
			task: e2e.Task{
				Name:          "parse-whole-pipeline",
				Command:       binary,
				Args:          []string{"internal", "parse-pipeline", filepath.Join(currentFolder, "test-pipelines/parse-whole-pipeline")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-whole-pipeline/expectations/pipeline.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-templated-enabled-disabled",
			task: e2e.Task{
				Name:    "parse-templated-enabled-disabled",
				Command: binary,
				Args:    []string{"internal", "parse-pipeline", "--variant", "disabled", filepath.Join(currentFolder, "test-pipelines/enabled-template-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`"name":"templated_upstream"`, `"enabled":false`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "parse-templated-enabled-enabled",
			task: e2e.Task{
				Name:    "parse-templated-enabled-enabled",
				Command: binary,
				Args:    []string{"internal", "parse-pipeline", "--variant", "enabled", filepath.Join(currentFolder, "test-pipelines/enabled-template-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`"name":"templated_upstream"`, `"enabled":true`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-happy-path",
			task: e2e.Task{
				Name:    "validate-happy-path",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/happy-path")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "validate-nested-params-rendering",
			task: e2e.Task{
				Name:    "validate-nested-params-rendering",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/nested-params-rendering")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 1 assets across 1 pipeline"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-nested-params-do-not-expose-parameters-to-jinja",
			task: e2e.Task{
				Name:    "validate-nested-params-do-not-expose-parameters-to-jinja",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/nested-params-no-jinja-access")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						`error rendering parameter "nested"`,
						`missing variable 'parameters'`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "policy-variables",
			task: e2e.Task{
				Name:    "policy-variables",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/policies-variables/assets/target.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "parse-whole-pipeline",
			task: e2e.Task{
				Name:          "parse-whole-pipeline",
				Command:       binary,
				Args:          []string{"internal", "parse-pipeline", filepath.Join(currentFolder, "test-pipelines/parse-whole-pipeline")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-whole-pipeline/expectations/pipeline.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "render-macros",
			task: e2e.Task{
				Name:    "render-macros",
				Command: binary,
				Args:    []string{"render", filepath.Join(currentFolder, "test-pipelines/macros-pipeline/assets/test_basic_macro.sql")},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"test_basic_macro", "SELECT 1 as id, 'test' as name"},
				},
				Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
			},
		},
		{
			name: "render-ddl-macros",
			task: e2e.Task{
				Name:    "render-ddl-macros",
				Command: binary,
				Args:    []string{"render-ddl", filepath.Join(currentFolder, "test-pipelines/macros-pipeline/assets/test_basic_macro.sql")},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"CREATE TABLE IF NOT EXISTS test_basic_macro"},
				},
				Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
			},
		},
		{
			name: "render-variables",
			task: e2e.Task{
				Name:          "render-variables",
				Command:       binary,
				Args:          []string{"render", filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"CREATE TABLE public.users", "SELECT 'jhon' as name", "SELECT 'erik' as name"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-variables-override-json",
			task: e2e.Task{
				Name:    "render-variables-override-json",
				Command: binary,
				Args: []string{
					"render",
					"--var", `{"users": ["mark", "nicholas"]}`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql"),
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"CREATE TABLE public.users", "SELECT 'mark' as name", "SELECT 'nicholas' as name"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-hook-declarations",
			task: e2e.Task{
				Name:    "render-hook-declarations",
				Command: binary,
				Args:    []string{"render", filepath.Join(currentFolder, "test-pipelines/render-hook-declarations/assets/test_hoist.sql")},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"DECLARE first_var array<STRING>;\nDECLARE last_var INT64 DEFAULT 29;\nSELECT 'pre; \u96ea' AS message;\nSELECT first_var;\nSELECT last_var;"},
				},
				Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
			},
		},
		{
			name: "render-variables-override-key-val",
			task: e2e.Task{
				Name:    "render-variables-override-key-val",
				Command: binary,
				Args: []string{
					"render",
					"--var", `users=["mark", "nicholas"]`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql"),
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"CREATE TABLE public.users", "SELECT 'mark' as name", "SELECT 'nicholas' as name"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-variable-schema-warning",
			task: e2e.Task{
				Name:    "validate-variable-schema-warning",
				Command: binary,
				Args: []string{
					"validate", "--var", `users=[1]`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"variables.users: value does not satisfy its schema: 0: Invalid type. Expected: string, given: integer (valid-variable-schemas)", "found 1 warning"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-variable-schema-warning-fast",
			task: e2e.Task{
				Name:    "validate-variable-schema-warning-fast",
				Command: binary,
				Args: []string{
					"validate", "--fast", "--var", `users=[1]`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"variables.users: value does not satisfy its schema: 0: Invalid type. Expected: string, given: integer (valid-variable-schemas)", "found 1 warning"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-variable-schema-exclude-warnings",
			task: e2e.Task{
				Name:    "validate-variable-schema-exclude-warnings",
				Command: binary,
				Args: []string{
					"validate", "--exclude-warnings", "--var", `users=[1]`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 2 assets across 1 pipeline"},
				},
				WorkingDir: currentFolder,
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-start-date-flag",
			task: e2e.Task{
				Name:    "render-start-date-flag",
				Command: binary,
				Args: []string{
					"render",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/start-date-flags-test/assets/date_capture.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`'2024-01-15'`, `'2024-01-31'`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-without-start-date-flag",
			task: e2e.Task{
				Name:    "render-without-start-date-flag",
				Command: binary,
				Args: []string{
					"render",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/start-date-flags-test/assets/date_capture.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{time.Now().AddDate(0, 0, -1).Format("2006-01-02")},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-asset-with-start-date-uses-cli-date",
			task: e2e.Task{
				Name:    "render-asset-with-start-date-uses-cli-date",
				Command: binary,
				Args: []string{
					"render",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/asset-start-date-ignored/assets/asset_with_start_date.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`'2024-01-15'`, `'2024-01-31'`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-full-refresh-ignores-pipeline-start-date",
			task: e2e.Task{
				Name:    "render-full-refresh-ignores-pipeline-start-date",
				Command: binary,
				Args: []string{
					"render",
					"--full-refresh",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/start-date-flags-test/assets/date_capture.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`'2024-01-15'`, `'2024-01-31'`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-is-full-refresh-false",
			task: e2e.Task{
				Name:    "render-is-full-refresh-false",
				Command: binary,
				Args: []string{
					"render",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					filepath.Join(currentFolder, "test-pipelines/render-template-this-pipeline/assets/test_full_refresh.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"'render_this.test_full_refresh' AS asset_name",
						"'INCREMENTAL_MODE' AS refresh_mode",
						"'2024-01-15' AS start_date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-is-full-refresh-true",
			task: e2e.Task{
				Name:    "render-is-full-refresh-true",
				Command: binary,
				Args: []string{
					"render",
					"--full-refresh",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					filepath.Join(currentFolder, "test-pipelines/render-template-this-pipeline/assets/test_full_refresh.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"'render_this.test_full_refresh' AS asset_name",
						"'FULL_REFRESH_MODE' AS refresh_mode",
						"'2020-01-01' AS start_date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-ddl-basic-duckdb",
			task: e2e.Task{
				Name:    "render-ddl-basic-duckdb",
				Command: binary,
				Args: []string{
					"render-ddl",
					filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-ddl/assets/schema.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"CREATE TABLE IF NOT EXISTS test.customers",
						"customer_id INTEGER",
						"name VARCHAR",
						"email VARCHAR",
						"created_at TIMESTAMP",
						"PRIMARY KEY (customer_id)",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-ddl-with-dates",
			task: e2e.Task{
				Name:    "render-ddl-with-dates",
				Command: binary,
				Args: []string{
					"render-ddl",
					"--start-date", "2024-01-15",
					"--end-date", "2024-01-31",
					filepath.Join(currentFolder, "test-pipelines/start-date-flags-test/assets/date_capture.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"CREATE TABLE IF NOT EXISTS date_capture",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-ddl-json-output",
			task: e2e.Task{
				Name:    "render-ddl-json-output",
				Command: binary,
				Args: []string{
					"render-ddl",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-ddl/assets/schema.sql"),
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"CREATE TABLE IF NOT EXISTS test.customers",
						"customer_id INTEGER",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "python-happy-path-run",
			task: e2e.Task{
				Name:    "python-happy-path-run",
				Command: binary,
				Args: []string{
					"run",
					filepath.Join(currentFolder, "test-pipelines/happy-path/assets/happy.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "python-pyproject-run",
			task: e2e.Task{
				Name:    "python-pyproject-run",
				Command: binary,
				Args: []string{
					"run",
					filepath.Join(currentFolder, "test-pipelines/python-pyproject/assets/check_deps.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "python-pyproject-nested-run",
			task: e2e.Task{
				Name:    "python-pyproject-nested-run",
				Command: binary,
				Args: []string{
					"run",
					filepath.Join(currentFolder, "test-pipelines/python-pyproject/assets/nested/check_nested_deps.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "python-variable-injection",
			task: e2e.Task{
				Name:    "python-variable-injection",
				Command: binary,
				Args: []string{
					"run",
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/load.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"env: dev", "users: jhon,erik"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "python-variable-injection-with-override",
			task: e2e.Task{
				Name:    "python-variable-injection-with-override",
				Command: binary,
				Args: []string{
					"run",
					"--var", `env="prod"`, `--var`, `{"users": ["sakamoto", "shin"]}`,
					filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/load.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"env: prod", "users: sakamoto,shin"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-schema-prefix-default-empty",
			task: e2e.Task{
				Name:    "render-schema-prefix-default-empty",
				Command: binary,
				Args: []string{
					"render",
					"--start-date", "2024-01-01",
					"--end-date", "2024-01-02",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-test/assets/check_prefix_sql.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{`'' as prefix`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-schema-prefix-env",
			task: e2e.Task{
				Name:    "render-schema-prefix-env",
				Command: binary,
				Args: []string{
					"render",
					"--env", "env-schema-prefix",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-test/assets/check_prefix_sql.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						`CREATE TABLE test_schema_prefix_test.check_prefix_sql AS SELECT 'test_' as prefix`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-schema-prefix-self-reference",
			task: e2e.Task{
				Name:    "render-schema-prefix-self-reference",
				Command: binary,
				Args: []string{
					"render",
					"--env", "env-schema-prefix-query",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-query-test/assets/report_append.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					// render does not connect to the database, so only the asset's own
					// table is prefixed; sp_raw is left as is.
					Contains: []string{
						`INSERT INTO test_sp_mart.report_append SELECT a.src FROM sp_raw.dev_and_prod AS a WHERE NOT EXISTS(SELECT 1 FROM test_sp_mart.report_append)`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-table-prefix-self-reference",
			task: e2e.Task{
				Name:    "render-table-prefix-self-reference",
				Command: binary,
				Args: []string{
					"render",
					"--env", "env-schema-and-table-prefix",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-query-test/assets/report_append.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						`INSERT INTO test_sp_mart.jane_report_append SELECT a.src FROM sp_raw.dev_and_prod AS a WHERE NOT EXISTS(SELECT 1 FROM test_sp_mart.jane_report_append`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "render-unknown-environment",
			task: e2e.Task{
				Name:    "render-unknown-environment",
				Command: binary,
				Args: []string{
					"render",
					"--env", "env-does-not-exist",
					"--output", "json",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-test/assets/check_prefix_sql.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{`environment 'env-does-not-exist' not found`},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "schema-prefix-sql",
			task: e2e.Task{
				Name:    "schema-prefix-sql",
				Command: binary,
				Args: []string{
					"run",
					"--env", "env-schema-prefix",
					"--start-date", "2024-01-01",
					"--end-date", "2024-01-02",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-test/assets/check_prefix_sql.sql"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "schema-prefix-python",
			task: e2e.Task{
				Name:    "schema-prefix-python",
				Command: binary,
				Args: []string{
					"run",
					"--env", "env-schema-prefix",
					"--start-date", "2024-01-01",
					"--end-date", "2024-01-02",
					filepath.Join(currentFolder, "test-pipelines/schema-prefix-test/assets/check_prefix_py.py"),
				},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"schema_prefix: test_"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-with-tags",
			task: e2e.Task{
				Name:    "run-with-tags",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-with-tags", "--tag", "include", "--exclude-tag", "exclude", "--start-date", "2024-01-01", "--end-date", "2024-12-31", filepath.Join(currentFolder, "test-pipelines/run-with-tags-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "query-asset",
			task: e2e.Task{
				Name:    "query-asset",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-asset", "--output", "json", "--asset", filepath.Join(currentFolder, "test-pipelines/asset-query-pipeline/assets/products.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/asset-query-pipeline/expected.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-semantic-cli-flags",
			task: e2e.Task{
				Name:    "query-semantic-cli-flags",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--asset", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/assets/anchor.sql"),
					"--semantic-model", "orders",
					"--dimension", "order_date:month",
					"--metric", "revenue",
					"--metric", "avg_order_value",
					"--filter", `{"dimension":"country","operator":"equals","value":"US"}`,
					"--segment", "completed",
					"--sort", "order_date:asc",
					"--output", "json",
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"query"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-cli-flags.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-semantic-window-metric",
			task: e2e.Task{
				Name:    "query-semantic-window-metric",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--asset", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/assets/anchor.sql"),
					"--semantic-model", "orders",
					"--dimension", "country",
					"--dimension", "order_date:day",
					"--metric", "revenue",
					"--metric", "running_revenue",
					"--segment", "completed",
					"--sort", "country:asc",
					"--sort", "order_date:asc",
					"--output", "json",
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"query"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-window.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-semantic-pipeline-connection",
			task: e2e.Task{
				Name:    "query-semantic-pipeline-connection",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--pipeline", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline"),
					"--connection", "duckdb-semantic-query",
					"--semantic-model", "orders",
					"--dimension", "country",
					"--metric", "revenue",
					"--segment", "completed",
					"--sort", "revenue:desc",
					"--output", "csv",
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					CSVFile:  filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-country.csv"),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByCSV,
				},
			},
		},
		{
			name: "query-semantic-entity-graph",
			task: e2e.Task{
				Name:    "query-semantic-entity-graph",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--pipeline", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline"),
					"--connection", "duckdb-semantic-query",
					"--semantic-model", "orders",
					"--dimension", "customers.country",
					"--metric", "revenue",
					"--segment", "completed",
					"--sort", "revenue:desc",
					"--output", "csv",
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					CSVFile:  filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-customer-country.csv"),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByCSV,
				},
			},
		},
		{
			name: "query-semantic-model-connection",
			task: e2e.Task{
				Name:    "query-semantic-model-connection",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--pipeline", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline"),
					"--semantic-model", "orders",
					"--dimension", "country",
					"--metric", "revenue",
					"--segment", "completed",
					"--sort", "revenue:desc",
					"--output", "csv",
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					CSVFile:  filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-country.csv"),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByCSV,
				},
			},
		},
		{
			name: "semantic-validate",
			task: e2e.Task{
				Name:    "semantic-validate",
				Command: binary,
				Args: []string{
					"semantic", "validate",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--output", "json",
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"duration_ms"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-semantic-validate.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "semantic-check",
			task: e2e.Task{
				Name:    "semantic-check",
				Command: binary,
				Args: []string{
					"semantic", "check",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--output", "json",
				},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"duration_ms"`},
				Expected: e2e.Output{
					ExitCode: 1,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-semantic-check.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-semantic-unknown-metric",
			task: e2e.Task{
				Name:    "query-semantic-unknown-metric",
				Command: binary,
				Args: []string{
					"query",
					"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
					"--env", "env-semantic-query",
					"--asset", filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/assets/anchor.sql"),
					"--semantic-model", "orders",
					"--metric", "missing",
					"--output", "json",
				},
				Env: []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/semantic-query-pipeline/expectations/expected-unknown-metric.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-export",
			task: e2e.Task{
				Name:    "query-export",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-export", "--output", "json", "--asset", filepath.Join(currentFolder, "test-pipelines/query-export-pipeline/assets/products.sql"), "--export"},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/query-export-pipeline/expected.csv")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByQueryResultCSV,
				},
			},
		},
		{
			name: "query-var-direct",
			task: e2e.Task{
				Name:    "query-var-direct",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-var", "--connection", "duckdb-query-var", "--query", "SELECT '{{ my_var }}' AS val;", "--var", "my_var=test-value", "--output", "json"},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/query-var-pipeline/expected-direct.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-var-asset",
			task: e2e.Task{
				Name:    "query-var-asset",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-var", "--output", "json", "--asset", filepath.Join(currentFolder, "test-pipelines/query-var-pipeline/assets/greet.sql"), "--var", "greeting=hello-world"},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/query-var-pipeline/expected-asset.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-var-multi",
			task: e2e.Task{
				Name:    "query-var-multi",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-var", "--connection", "duckdb-query-var", "--query", "SELECT '{{ var1 }}' AS first, '{{ var2 }}' AS second;", "--var", "var1=aaa", "--var", "var2=bbb", "--output", "json"},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/query-var-pipeline/expected-multi.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "query-var-date",
			task: e2e.Task{
				Name:    "query-var-date",
				Command: binary,
				Args:    []string{"query", "--env", "env-query-var", "--connection", "duckdb-query-var", "--query", "SELECT DATE('{{ dt }}') AS d;", "--var", "dt=2026-01-23", "--output", "json"},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/query-var-pipeline/expected-date.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "run-with-filters",
			task: e2e.Task{
				Name:    "run-with-filters",
				Command: binary,
				Args:    []string{"run", "-env", "env-run-with-filters", "--tag", "include", "--exclude-tag", "exclude", "--start-date", "2024-01-01", "--end-date", "2024-12-31", filepath.Join(currentFolder, "test-pipelines/run-with-filters-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "Finished: shipping_provider", "Finished: products", "Finished: products:price:positive"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "format-if-fail",
			task: e2e.Task{
				Name:    "format-if-fail",
				Command: binary,
				Args:    []string{"format", "--fail-if-changed", filepath.Join(currentFolder, "test-pipelines/format-if-changed-pipeline/assets/correctly-formatted.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "run-main-with-filters",
			task: e2e.Task{
				Name:    "run-main-with-filters",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-main-with-filters", "--tag", "include", "--exclude-tag", "exclude", "--only", "main", "--start-date", "2024-01-01", "--end-date", "2024-12-31", filepath.Join(currentFolder, "test-pipelines/run-main-with-filters-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "Finished: shipping_provider", "Finished: products"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-with-downstream",
			task: e2e.Task{
				Name:    "run-with-downstream",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-with-downstream", "--downstream", filepath.Join(currentFolder, "test-pipelines/run-with-downstream-pipeline/assets/products.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "Finished: products", "Finished: products:price:positive", "Finished: product_price_summary", "Finished: product_price_summary:product_count:non_negative", "Finished: product_price_summary:total_stock:non_negative"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-main-with-downstream",
			task: e2e.Task{
				Name:    "run-main-with-downstream",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-main-with-downstream", "--downstream", "--only", "main", filepath.Join(currentFolder, "test-pipelines/run-main-with-downstream-pipeline/assets/products.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "Finished: products", "Finished: product_price_summary"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "push-metadata",
			task: e2e.Task{
				Name:    "push-metadata",
				Command: binary,
				Args:    []string{"run", "--env", "env-push-metadata", "--push-metadata", "--only", "push-metadata", filepath.Join(currentFolder, "test-pipelines/push-metadata-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Running:  shopify_raw.products:metadata-push", "Running:  shopify_raw.inventory_items:metadata-push"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-happy-path",
			task: e2e.Task{
				Name:    "validate-happy-path",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/happy-path")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "validate-with-exclude-tags",
			task: e2e.Task{
				Name:    "validate-with-exclude-tags",
				Command: binary,
				Args:    []string{"validate", "--exclude-tag", "exclude", filepath.Join(currentFolder, "test-pipelines/validate-with-exclude-tag")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{" Successfully validated 4 assets across 1 pipeline, all good."},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-custom-check-count-false",
			task: e2e.Task{
				Name:    "run-custom-check-count-false",
				Command: binary,
				Args:    []string{"run", "--env", "env-custom-check-count-false", filepath.Join(currentFolder, "test-pipelines/custom-check-count-false")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"custom check 'row_count' has returned 4 instead of the expected 7"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-custom-check-count-true",
			task: e2e.Task{
				Name:    "run-custom-check-count-true",
				Command: binary,
				Args:    []string{"run", "--env", "env-custom-check-count-true", filepath.Join(currentFolder, "test-pipelines/custom-check-count-true")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "parse-asset-happy-path-asset-py",
			task: e2e.Task{
				Name:          "parse-asset-happy-path-asset-py",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-happy-path/assets/asset.py")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-happy-path/expectations/asset.py.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-happy-path-chess-games",
			task: e2e.Task{
				Name:          "parse-asset-happy-path-chess-games",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-happy-path/assets/chess_games.asset.yml")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-happy-path/expectations/chess_games.asset.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-happy-path-chess-profiles",
			task: e2e.Task{
				Name:          "parse-asset-happy-path-chess-profiles",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-happy-path/assets/chess_profiles.asset.yml")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-happy-path/expectations/chess_profiles.asset.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-happy-path-player-summary",
			task: e2e.Task{
				Name:          "parse-asset-happy-path-player-summary",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-happy-path/assets/player_summary.sql")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-happy-path/expectations/player_summary.sql.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-faulty-pipeline-error-sql",
			task: e2e.Task{
				Name:    "parse-asset-faulty-pipeline-error-sql",
				Command: binary,
				Args:    []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/faulty-pipeline/assets/error.sql")},
				Env:     []string{},

				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"error creating asset from file", "unmarshal errors"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-missing-upstream",
			task: e2e.Task{
				Name:          "validate-missing-upstream",
				Command:       binary,
				Args:          []string{"validate", "-o", "json", filepath.Join(currentFolder, "test-pipelines/missing-upstream-pipeline/assets/nonexistent.sql")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/missing-upstream-pipeline/expectations/missing_upstream.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "run-malformed-sql",
			task: e2e.Task{
				Name:    "run-malformed-sql",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-malformed-sql", filepath.Join(currentFolder, "test-pipelines/run-malformed-pipeline/assets/malformed.sql")},
				Env:     []string{},

				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"Parser Error: syntax error at or near \"S_ELECT_\"", "1 failed"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "internal-connections",
			task: e2e.Task{
				Name:          "internal-connections",
				Command:       binary,
				Args:          []string{"internal", "connections"},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "expectations/expected_connections_schema.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "connections-list",
			task: e2e.Task{
				Name:          "connections-list",
				Command:       binary,
				Args:          []string{"connections", "list", "--dangerously-output-json", currentFolder},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "expectations/expected_connections.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-lineage",
			task: e2e.Task{
				Name:          "parse-lineage",
				Command:       binary,
				Args:          []string{"internal", "parse-pipeline", "-c", filepath.Join(currentFolder, "test-pipelines/parse-lineage-pipeline")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-lineage-pipeline/expectations/lineage.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-lineage",
			task: e2e.Task{
				Name:          "parse-asset-lineage",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", "-c", filepath.Join(currentFolder, "test-pipelines/parse-asset-lineage-pipeline/assets/example.sql")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-asset-lineage-pipeline/expectations/lineage-asset.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-seed-data",
			task: e2e.Task{
				Name:          "parse-asset-seed-data",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/run-seed-data/assets/seed.asset.yml")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/run-seed-data/expectations/seed.asset.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-default-option-pipeline",
			task: e2e.Task{
				Name:          "parse-asset-default-option-pipeline",
				Command:       binary,
				Args:          []string{"internal", "parse-pipeline", filepath.Join(currentFolder, "test-pipelines/parse-default-option")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-default-option/expectations/pipeline.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-default-option-asset-py",
			task: e2e.Task{
				Name:          "parse-asset-default-option-asset-py",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-default-option/assets/asset.py")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-default-option/expectations/asset.py.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-default-option-chess-games",
			task: e2e.Task{
				Name:          "parse-asset-default-option-chess-games",
				Command:       binary,
				Args:          []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/parse-default-option/assets/chess_games.asset.yml")},
				Env:           []string{},
				SkipJSONNodes: []string{"\"path\"", "\"extends\""},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-default-option/expectations/chess_games.asset.yml.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "parse-asset-extends",
			task: e2e.Task{
				Name:          "parse-asset-extends",
				Command:       binary,
				Args:          []string{"internal", "parse-pipeline", filepath.Join(currentFolder, "test-pipelines/parse-asset-extends")},
				Env:           []string{},
				SkipJSONNodes: []string{`"path"`, `"extends"`, `"commit"`, `"snapshot"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/parse-asset-extends/expectations/pipeline.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "run-non-wait-symbolic",
			task: e2e.Task{
				Name:    "run-non-wait-symbolic",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-non-wait-symbolic", filepath.Join(currentFolder, "test-pipelines/run-non-wait-symbolic")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"Running:  example", "Finished: example", "Catalog Error: Table with name my does not exist!", "Failed: my-other-asset"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "test-render-template-this",
			task: e2e.Task{
				Name:    "test-render-template-this",
				Command: binary,
				Args:    []string{"run", "--env", "env-render-template-this", filepath.Join(currentFolder, "test-pipelines/render-template-this-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 3 assets", "bruin run completed", "Finished: render_this.my_asset_2"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-templated-enabled-disabled",
			task: e2e.Task{
				Name:    "run-templated-enabled-disabled",
				Command: binary,
				Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--variant", "disabled", filepath.Join(currentFolder, "test-pipelines/enabled-template-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 1 assets", "bruin run completed", "Finished: templated_downstream"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-templated-enabled-enabled",
			task: e2e.Task{
				Name:    "run-templated-enabled-enabled",
				Command: binary,
				Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--variant", "enabled", filepath.Join(currentFolder, "test-pipelines/enabled-template-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"Successfully validated 2 assets", "Failed: templated_upstream", "upstream_should_not_run"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "test-ddl-duckdb",
			task: e2e.Task{
				Name:    "test-ddl-duckdb",
				Command: binary,
				Args:    []string{"run", "--env", "env-duckdb-ddl", filepath.Join(currentFolder, "test-pipelines/duckdb-ddl-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 2 assets", "bruin run completed", "Finished: my_schema.table_check"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "test-relationships-check-duckdb",
			task: e2e.Task{
				Name:    "test-relationships-check-duckdb",
				Command: binary,
				Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-duckdb-relationships-valid", "--variant", "valid", filepath.Join(currentFolder, "test-pipelines/duckdb-relationships-check")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Successfully validated 2 assets",
						"Finished: relationship_test.orders:customer_id:relationships",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "test-relationships-check-duckdb-orphan",
			task: e2e.Task{
				Name:    "test-relationships-check-duckdb-orphan",
				Command: binary,
				Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-duckdb-relationships-orphan", "--variant", "orphan", filepath.Join(currentFolder, "test-pipelines/duckdb-relationships-check")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"Failed: relationship_test.orders:customer_id:relationships",
						"column 'customer_id' has 1 rows with values missing from 'relationship_test.customers.id'",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "duckdb-sensor-timeout",
			task: e2e.Task{
				Name:    "duckdb-sensor-timeout",
				Command: binary,
				Args:    []string{"run", "--sensor-mode", "wait", filepath.Join(currentFolder, "test-pipelines/duckdb-sensor-timeout")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{"Sensor timed out after 3s"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-asset-timeout-explicit",
			task: e2e.Task{
				Name:    "run-asset-timeout-explicit",
				Command: binary,
				Args:    []string{"run", "--no-log-file", filepath.Join(currentFolder, "test-pipelines/asset-timeout/assets/explicit.py")},
				Env:     []string{"PYTHONDONTWRITEBYTECODE=1"},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"Failed: asset_timeout.explicit",
						`asset "asset_timeout.explicit" timed out after 2s`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
			maxDuration: 8 * time.Second,
		},
		{
			name: "run-asset-timeout-from-pipeline-default",
			task: e2e.Task{
				Name:    "run-asset-timeout-from-pipeline-default",
				Command: binary,
				Args:    []string{"run", "--no-log-file", filepath.Join(currentFolder, "test-pipelines/asset-timeout/assets/from_default.py")},
				Env:     []string{"PYTHONDONTWRITEBYTECODE=1"},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"Failed: asset_timeout.from_default",
						`asset "asset_timeout.from_default" timed out after 1s`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
			maxDuration: 8 * time.Second,
		},
		{
			name: "run-asset-without-timeout",
			task: e2e.Task{
				Name:    "run-asset-without-timeout",
				Command: binary,
				Args:    []string{"run", "--no-log-file", filepath.Join(currentFolder, "test-pipelines/asset-no-timeout/assets/no_timeout.py")},
				Env:     []string{"PYTHONDONTWRITEBYTECODE=1"},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Finished: asset_timeout.no_timeout",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
			maxDuration: 8 * time.Second,
		},
		{
			name: "test-truncate-insert-validate",
			task: e2e.Task{
				Name:       "test-truncate-insert-validate",
				Command:    binary,
				Args:       []string{"validate", filepath.Join(currentFolder, "test-pipelines/duckdb-truncate-insert-validate")},
				WorkingDir: currentFolder,
				Env:        []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Successfully validated 1 asset",
						"all good",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "skip-python-assets-without-bruin-header",
			task: e2e.Task{
				Name:    "skip-python-assets-without-bruin-header",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/empty-py-asset")},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "query-duckdb-decimal-return-types",
			task: e2e.Task{
				Name:          "query-duckdb-decimal-return-types",
				Command:       binary,
				Args:          []string{"query", "--env", "env-duckdb-decimal", "--asset", filepath.Join(currentFolder, "test-pipelines/duckdb-decimal-pipeline/assets/simple_decimal_test.sql"), "--output", "json"},
				Env:           []string{},
				SkipJSONNodes: []string{`"connectionName"`, `"query"`},
				Expected: e2e.Output{
					ExitCode: 0,
					Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/duckdb-decimal-pipeline/expectations/expected.json")),
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByOutputJSON,
				},
			},
		},
		{
			name: "validate-asset-time-interval",
			task: e2e.Task{
				Name:    "validate-asset-time-interval",
				Command: binary,
				Args:    []string{"validate", "--env", "env-validate-asset-time-interval", filepath.Join(currentFolder, "test-pipelines/validate-asset-time-interval")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"start date", "is after end date", "for asset invalid_jinja.example",
						"start date", "is after end date", "for asset invalid_modifiers.example",
						"Checked 1 pipeline and found", "2 issues",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-asset-start-date-invalid",
			task: e2e.Task{
				Name:    "validate-asset-start-date-invalid",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/validate-asset-start-date")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"start_date must be in the format of YYYY-MM-DD in the asset definition, 'notvalid' given",
						"valid-asset-start-date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-asset-start-date-valid-asset",
			task: e2e.Task{
				Name:    "validate-asset-start-date-valid-asset",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/validate-asset-start-date/assets/valid_date.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated", "valid_date.sql", "all good"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-asset-start-date-invalid-single-asset",
			task: e2e.Task{
				Name:    "validate-asset-start-date-invalid-single-asset",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/validate-asset-start-date/assets/invalid_date.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"start_date must be in the format of YYYY-MM-DD in the asset definition, 'notvalid' given",
						"valid-asset-start-date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-asset-start-date-invalid-pipeline",
			task: e2e.Task{
				Name:    "run-asset-start-date-invalid-pipeline",
				Command: binary,
				Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/validate-asset-start-date")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"start_date must be in the format of YYYY-MM-DD in the asset definition, 'notvalid' given",
						"found",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-asset-start-date-invalid-single-asset",
			task: e2e.Task{
				Name:    "run-asset-start-date-invalid-single-asset",
				Command: binary,
				Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/validate-asset-start-date/assets/invalid_date.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"start_date must be in the format of YYYY-MM-DD in the asset definition, 'notvalid' given",
						"found",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-start-date-after-end-date-validation",
			task: e2e.Task{
				Name:    "run-start-date-after-end-date-validation",
				Command: binary,
				Args:    []string{"run", "--start-date", "2024-01-31", "--end-date", "2024-01-15", filepath.Join(currentFolder, "test-pipelines/date-validation-test")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"Start date cannot be after end date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-start-date-after-end-date-validation-with-time",
			task: e2e.Task{
				Name:    "run-start-date-after-end-date-validation-with-time",
				Command: binary,
				Args:    []string{"run", "--start-date", "2024-01-15 15:00:00", "--end-date", "2024-01-15 10:00:00", filepath.Join(currentFolder, "test-pipelines/date-validation-test")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 1,
					Contains: []string{
						"Start date cannot be after end date",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-start-date-equal-to-end-date-should-succeed",
			task: e2e.Task{
				Name:    "run-start-date-equal-to-end-date-should-succeed",
				Command: binary,
				Args:    []string{"run", "--start-date", "2024-01-15", "--end-date", "2024-01-15", filepath.Join(currentFolder, "test-pipelines/date-validation-test")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "run-single-non-bq-asset-no-adc-check",
			task: e2e.Task{
				Name:    "run-single-non-bq-asset-no-adc-check",
				Command: binary,
				Args:    []string{"run", "--env", "env-adc-filter", filepath.Join(currentFolder, "test-pipelines/adc-filter-pipeline/assets/duckdb_asset.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Finished: duckdb_products",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-with-tag-excludes-bq-no-adc-check",
			task: e2e.Task{
				Name:    "run-with-tag-excludes-bq-no-adc-check",
				Command: binary,
				Args:    []string{"run", "--env", "env-adc-filter", "--tag", "duckdb", filepath.Join(currentFolder, "test-pipelines/adc-filter-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Finished: duckdb_products",
						"Finished: duckdb_categories",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-with-exclude-tag-bq-no-adc-check",
			task: e2e.Task{
				Name:    "run-with-exclude-tag-bq-no-adc-check",
				Command: binary,
				Args:    []string{"run", "--env", "env-adc-filter", "--exclude-tag", "bigquery", filepath.Join(currentFolder, "test-pipelines/adc-filter-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Finished: duckdb_products",
						"Finished: duckdb_categories",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Check if parallel execution is enabled via environment variable
			if os.Getenv("ENABLE_PARALLEL") == "1" {
				t.Parallel()
			}
			startedAt := time.Now()
			err := tt.task.Run()
			require.NoError(t, err, "Task %s failed: %v", tt.task.Name, err)
			if tt.maxDuration > 0 {
				require.Less(t, time.Since(startedAt), tt.maxDuration, "Task %s exceeded its maximum duration", tt.task.Name)
			}
		})
	}
}

func TestWorkflowTasksValidateSchemaPrefixDependencies(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.write(t, f.config, "default_environment: test\nenvironments:\n  test:\n    schema_prefix: dev_\n    connections:\n      duckdb:\n        - name: local\n          path: data.duckdb\n")
	f.write(t, filepath.Join(f.dir, "policy.yml"), `custom_rules:
  - name: raw-schema
    description: Assets belong in the raw schema
    criteria: 'asset.Name startsWith "raw."'
rulesets:
  - name: naming
    rules: [raw-schema]
`)
	f.asset(t, "a", "-- @bruin.name: raw.a\n-- @bruin.type: duckdb.sql\nSELECT * FROM raw.b")
	f.asset(t, "b", "-- @bruin.name: raw.b\n-- @bruin.type: duckdb.sql\n{% if schema_prefix and this == 'dev_raw.b' %}SELECT 1{% else %}SELECT * FROM raw.a{% endif %}")
	out, err := f.command(t.Context(), "validate", "--fast", f.pipeline).CombinedOutput()
	require.NoError(t, err, string(out))
	const classify = `name: raw.classify
type: inference
connection: local
parameters:
  provider: openai
  model: test
  input_asset: raw.a
  context: '{{ row.body }}'
materialization: {type: table, strategy: merge}
columns:
  - {name: id, primary_key: true}
  - {name: urgent, type: boolean, inference: {prompt: "Is this urgent?"}}
`
	for _, input := range []string{"raw.a", "'{{ schema_prefix }}raw.a'"} {
		f.write(t, filepath.Join(f.pipeline, "assets", "classify.asset.yml"), strings.Replace(classify, "raw.a", input, 1))
		out, err = f.command(t.Context(), "validate", "--fast", f.pipeline).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	f.asset(t, "b", "-- @bruin.name: raw.b\n-- @bruin.type: duckdb.sql\nSELECT * FROM {{ schema_prefix }}raw.a")
	out, err = f.command(t.Context(), "validate", "--fast", f.pipeline).CombinedOutput()
	require.NoError(t, err, string(out))
}

func TestWorkflowTasksSQLDependenciesWithConnectionOverride(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.write(t, f.config, `default_environment: test
environments:
  test:
    connections:
      duckdb:
        - {name: local, path: data.duckdb}
        - {name: staging, path: staging.duckdb}
`)
	f.asset(t, "raw", "-- @bruin.name: raw\n-- @bruin.type: duckdb.sql\nCREATE TABLE raw AS SELECT 1 AS id")
	f.asset(t, "prod_report", "-- @bruin.name: prod_report\n-- @bruin.type: duckdb.sql\nSELECT * FROM raw")
	f.asset(t, "stage_report", "-- @bruin.name: stage_report\n-- @bruin.type: duckdb.sql\n-- @bruin.connection: staging\nSELECT * FROM raw")
	out, err := f.command(t.Context(), "run", "--no-validation", "--connection-override", "staging", "--downstream", filepath.Join(f.pipeline, "assets", "raw.sql")).CombinedOutput()
	require.NoError(t, err, string(out))
	require.Contains(t, string(out), "Finished: stage_report")
	require.NotContains(t, string(out), "Running:  prod_report")
}

// Assets that read each other run today, so inference must not turn them into a cycle.
func TestWorkflowTasksMutualReadsStillRun(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.query(t, "CREATE TABLE a AS SELECT 1 AS id; CREATE TABLE b AS SELECT 1 AS id")
	f.asset(t, "a", "-- @bruin.name: a\n-- @bruin.type: duckdb.sql\nSELECT * FROM b")
	f.asset(t, "b", "-- @bruin.name: b\n-- @bruin.type: duckdb.sql\nSELECT * FROM a")
	for _, args := range [][]string{{"validate", "--fast"}, {"run", "--timeout", "30"}, {"run", "--no-validation", "--timeout", "30"}} {
		out, err := f.command(t.Context(), append(args, f.pipeline)...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
}

//nolint:paralleltest
func TestWorkflowTasks(t *testing.T) {
	cleanupDuckDBFiles(t)

	// Check if parallel execution is enabled via environment variable
	if os.Getenv("ENABLE_PARALLEL") == "1" {
		t.Parallel()
	}

	currentFolder, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get current working directory: %v", err)
	}

	binary := bruinBinary(currentFolder)

	tempdir := t.TempDir()

	tests := []struct {
		name     string
		workflow e2e.Workflow
	}{
		{
			name: "continue_after_failure",
			workflow: e2e.Workflow{
				Name: "continue_after_failure",
				Steps: []e2e.Task{
					{
						Name:    "continue: copy shipping_providers_broken.sql to assets folder",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/continue-pipeline/resources/shipping_providers_broken.sql"), filepath.Join(currentFolder, "test-pipelines/continue-pipeline/assets/shipping_providers.sql")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "continue: run first time",
						Command: binary,
						Args:    []string{"run", "--start-date", "2024-01-01", "--end-date", "2024-12-31", "--env", "env-continue", filepath.Join(currentFolder, "test-pipelines/continue-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 1,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertCustomState(filepath.Join(currentFolder, "/logs/runs/continue_duckdb"), loadPipelineState(currentFolder, "continue_pipeline_state_first_run.json")),
						},
					},
					{
						Name:    "continue: copy shipping_providers_corrected.sql to shipping_providers.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/continue-pipeline/resources/shipping_providers_corrected.sql"), filepath.Join(currentFolder, "test-pipelines/continue-pipeline/assets/shipping_providers.sql")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "continue: run continue",
						Command: binary,
						Args:    []string{"run", "--start-date", "2024-01-01", "--end-date", "2024-12-31", "--env", "env-continue", "--continue", filepath.Join(currentFolder, "test-pipelines/continue-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertCustomState(filepath.Join(currentFolder, "/logs/runs/continue_duckdb"), loadPipelineState(currentFolder, "continue_pipeline_state_continue_run.json")),
						},
					},
					{
						Name:    "continue: delete shipping_providers.sql",
						Command: "rm",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/continue-pipeline/assets/shipping_providers.sql")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "bruin_init",
			workflow: e2e.Workflow{
				Name: "bruin_init",
				Steps: []e2e.Task{
					{
						Name:    "bruin_init: create a test directory",
						Command: "mkdir",
						Args:    []string{"-p", filepath.Join(tempdir, "test-bruin-init")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "bruin_init: run git init",
						Command:    "git",
						Args:       []string{"init"},
						WorkingDir: filepath.Join(tempdir, "test-bruin-init"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "bruin_init: run bruin init",
						Command:    binary,
						Args:       []string{"init", "clickhouse"},
						WorkingDir: filepath.Join(tempdir, "test-bruin-init"),
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "expectations/expected_bruin.yaml")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByYAML,
						},
					},
					{
						Name:       "bruin_init: run bruin init 2",
						Command:    binary,
						Args:       []string{"init", "clickhouse", "clickhouse2"},
						WorkingDir: filepath.Join(tempdir, "test-bruin-init"),
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "expectations/expected_bruin.yaml")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByYAML,
						},
					},
					{
						Name:       "bruin_init: run bruin init chess",
						Command:    binary,
						Args:       []string{"init", "chess"},
						WorkingDir: filepath.Join(tempdir, "test-bruin-init"),
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "expectations/expected_bruin_chess.yaml")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByYAML,
						},
					},
				},
			},
		},
		{
			name: "time_materialization",
			workflow: e2e.Workflow{
				Name: "time_materialization",
				Steps: []e2e.Task{
					{
						Name:    "time_materialization: create the table",
						Command: binary,
						Args:    []string{"run", "--full-refresh", "--env", "env-time-materialization", filepath.Join(currentFolder, "test-pipelines/time-materialization-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "time_materialization: query the initial table",
						Command: binary,
						Args:    []string{"query", "--env", "env-time-materialization", "--asset", filepath.Join(currentFolder, "test-pipelines/time-materialization-pipeline/assets/products.sql"), "--query", "SELECT * FROM PRODUCTS;", "--output", "json"},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/time-materialization-pipeline/expectations/initial_expected.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
					{
						Name:    "time_materialization: update the table with time materialization",
						Command: binary,
						Args:    []string{"run", "--env", "env-time-materialization", "--start-date", "2025-03-01", "--end-date", "2025-03-31", filepath.Join(currentFolder, "test-pipelines/time-materialization-update-pipeline/assets/products_updated.sql")},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "time_materialization: query the updated table with time materialization",
						Command: binary,
						Args:    []string{"query", "--env", "env-time-materialization", "--asset", filepath.Join(currentFolder, "test-pipelines/time-materialization-pipeline/assets/products.sql"), "--query", "SELECT * FROM PRODUCTS;", "--output", "json"},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/time-materialization-pipeline/expectations/final_expected.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "query_with_schema_prefix",
			workflow: e2e.Workflow{
				Name: "query_with_schema_prefix",
				Steps: []e2e.Task{
					{
						Name:    "query_with_schema_prefix: seed prod and dev tables",
						Command: binary,
						Args: []string{
							"query", "--env", "env-schema-prefix-query-seed", "--connection", "duckdb-schema-prefix-query", "--output", "json",
							"--query", "CREATE SCHEMA IF NOT EXISTS sp_raw; CREATE SCHEMA IF NOT EXISTS test_sp_raw; " +
								"CREATE OR REPLACE TABLE sp_raw.dev_and_prod AS SELECT 'prod' AS src; " +
								"CREATE OR REPLACE TABLE sp_raw.prod_only AS SELECT 'prod' AS src; " +
								"CREATE OR REPLACE TABLE test_sp_raw.dev_and_prod AS SELECT 'dev' AS src;",
						},
						Env:      []string{},
						Expected: e2e.Output{ExitCode: 0},
						Asserts:  []func(*e2e.Task) error{e2e.AssertByExitCode},
					},
					{
						Name:    "query_with_schema_prefix: direct query reads the prefixed table only where it exists",
						Command: binary,
						Args: []string{
							"query", "--env", "env-schema-prefix-query", "--connection", "duckdb-schema-prefix-query", "--output", "json",
							"--query", "SELECT a.src AS a_src, b.src AS b_src FROM sp_raw.dev_and_prod a CROSS JOIN sp_raw.prod_only b",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["dev","prod"]]`, `FROM test_sp_raw.dev_and_prod AS a CROSS JOIN sp_raw.prod_only AS b`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "query_with_schema_prefix: direct query renders schema_prefix for the given environment",
						Command: binary,
						Args: []string{
							"query", "--env", "env-schema-prefix-query", "--connection", "duckdb-schema-prefix-query", "--output", "json",
							"--query", "SELECT '{{ schema_prefix }}' AS prefix",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["test_"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "query_with_schema_prefix: render --stdin returns the SQL the direct query ran",
						Command: binary,
						Args: []string{
							"render", "--stdin", "--env", "env-schema-prefix-query", "--connection", "duckdb-schema-prefix-query", "--raw-query", "--output", "json",
						},
						Stdin: "SELECT a.src AS a_src, b.src AS b_src FROM sp_raw.dev_and_prod a CROSS JOIN sp_raw.prod_only b",
						Env:   []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   `{"query":"SELECT a.src AS a_src, b.src AS b_src FROM test_sp_raw.dev_and_prod AS a CROSS JOIN sp_raw.prod_only AS b"}`,
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByOutputJSON},
					},
					{
						Name:    "query_with_schema_prefix: render --stdin renders schema_prefix for the given environment",
						Command: binary,
						Args: []string{
							"render", "--stdin", "--env", "env-schema-prefix-query", "--connection", "duckdb-schema-prefix-query", "--raw-query", "--output", "json",
						},
						Stdin: "SELECT '{{ schema_prefix }}' AS prefix",
						Env:   []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   `{"query":"SELECT 'test_' AS prefix"}`,
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByOutputJSON},
					},
					{
						Name:    "query_with_schema_prefix: asset query renders and rewrites for the given environment",
						Command: binary,
						Args: []string{
							"query", "--env", "env-schema-prefix-query", "--output", "json",
							"--asset", filepath.Join(currentFolder, "test-pipelines/schema-prefix-query-test/assets/report.sql"),
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["dev","prod","test_"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "query_with_schema_prefix: asset query without a prefix reads prod",
						Command: binary,
						Args: []string{
							"query", "--env", "env-schema-prefix-query-seed", "--output", "json",
							"--asset", filepath.Join(currentFolder, "test-pipelines/schema-prefix-query-test/assets/report.sql"),
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["prod","prod",""]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
				},
			},
		},
		{
			name: "run_with_table_prefix",
			workflow: e2e.Workflow{
				Name: "run_with_table_prefix",
				Steps: []e2e.Task{
					{
						Name:    "run_with_table_prefix: seed prod tables",
						Command: binary,
						Args: []string{
							"query", "--env", "env-table-prefix-seed", "--connection", "duckdb-table-prefix", "--output", "json",
							"--query", "CREATE SCHEMA IF NOT EXISTS tp_raw; " +
								"CREATE OR REPLACE TABLE tp_raw.orders AS SELECT 'prod' AS src; " +
								"CREATE OR REPLACE TABLE tp_raw.users AS SELECT 'prod' AS src;",
						},
						Env:      []string{},
						Expected: e2e.Output{ExitCode: 0},
						Asserts:  []func(*e2e.Task) error{e2e.AssertByExitCode},
					},
					{
						Name:    "run_with_table_prefix: build with a table prefix",
						Command: binary,
						Args: []string{
							"run", "--env", "env-table-prefix", filepath.Join(currentFolder, "test-pipelines/table-prefix-test"),
						},
						Env:      []string{},
						Expected: e2e.Output{ExitCode: 0},
						Asserts:  []func(*e2e.Task) error{e2e.AssertByExitCode},
					},
					{
						Name:    "run_with_table_prefix: the report reads the orders table built in the same run",
						Command: binary,
						Args: []string{
							"query", "--env", "env-table-prefix-seed", "--connection", "duckdb-table-prefix", "--output", "json",
							"--query", "SELECT * FROM tp_mart.jane_report",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["dev","prod","jane_"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "run_with_table_prefix: the prod table is unchanged",
						Command: binary,
						Args: []string{
							"query", "--env", "env-table-prefix-seed", "--connection", "duckdb-table-prefix", "--output", "json",
							"--query", "SELECT src FROM tp_raw.orders",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["prod"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "run_with_table_prefix: query reads the prefixed table only where it exists",
						Command: binary,
						Args: []string{
							"query", "--env", "env-table-prefix", "--connection", "duckdb-table-prefix", "--output", "json",
							"--query", `SELECT "orders".src AS orders_src, u.src AS users_src FROM tp_raw."orders" CROSS JOIN tp_raw.users u`,
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["dev","prod"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
					{
						Name:    "run_with_table_prefix: build with both prefixes",
						Command: binary,
						Args: []string{
							"run", "--env", "env-schema-and-table-prefix", filepath.Join(currentFolder, "test-pipelines/table-prefix-test"),
						},
						Env:      []string{},
						Expected: e2e.Output{ExitCode: 0},
						Asserts:  []func(*e2e.Task) error{e2e.AssertByExitCode},
					},
					{
						Name:    "run_with_table_prefix: the report with both prefixes reads the orders table with both",
						Command: binary,
						Args: []string{
							"query", "--env", "env-table-prefix-seed", "--connection", "duckdb-table-prefix", "--output", "json",
							"--query", "SELECT * FROM test_tp_mart.jane_report",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{`"rows":[["dev","prod","test_jane_"]]`},
						},
						Asserts: []func(*e2e.Task) error{e2e.AssertByExitCode, e2e.AssertByContains},
					},
				},
			},
		},
		{
			name: "run_pipeline_with_nameless_asset",
			workflow: e2e.Workflow{
				Name: "run_pipeline_with_nameless_asset",
				Steps: []e2e.Task{
					{
						Name:    "nameless_asset: create the table",
						Command: binary,
						Args:    []string{"run", "--env", "env-run-nameless-asset", filepath.Join(currentFolder, "test-pipelines/run-nameless-asset-pipeline")},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "nameless_asset: query the table",
						Command: binary,
						Args:    []string{"query", "--env", "env-run-nameless-asset", "--asset", filepath.Join(currentFolder, "test-pipelines/run-nameless-asset-pipeline/assets/test2/shipping_providers.sql"), "--query", "SELECT * FROM test2.shipping_providers", "--output", "json"},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/run-nameless-asset-pipeline/expected.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "selector_intersection",
			workflow: e2e.Workflow{
				Name: "selector_intersection",
				Steps: []e2e.Task{
					{
						Name:    "selector_intersection: run intersection selector",
						Command: binary,
						Args: []string{
							"run",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-intersection",
							"--selector", "tag:include,file:products",
							"--start-date", "2024-01-01",
							"--end-date", "2024-12-31",
							filepath.Join(currentFolder, "test-pipelines/run-with-filters-pipeline"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "selector_intersection: query created tables",
						Command: binary,
						Args: []string{
							"query",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-intersection",
							"--connection", "duckdb-run-with-filters",
							"--query", "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY table_name;",
							"--output", "json",
						},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/run-with-filters-pipeline/expectations/selector_intersection_tables.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "selector_path_with_exclude_tag",
			workflow: e2e.Workflow{
				Name: "selector_path_with_exclude_tag",
				Steps: []e2e.Task{
					{
						Name:    "selector_path_with_exclude_tag: run path selector",
						Command: binary,
						Args: []string{
							"run",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-path",
							"--selector", "path:assets",
							"--exclude-tag", "exclude",
							"--start-date", "2024-01-01",
							"--end-date", "2024-12-31",
							filepath.Join(currentFolder, "test-pipelines/run-with-filters-pipeline"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "selector_path_with_exclude_tag: query created tables",
						Command: binary,
						Args: []string{
							"query",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-path",
							"--connection", "duckdb-run-with-filters",
							"--query", "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY table_name;",
							"--output", "json",
						},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/run-with-filters-pipeline/expectations/selector_path_tables.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "selector_downstream",
			workflow: e2e.Workflow{
				Name: "selector_downstream",
				Steps: []e2e.Task{
					{
						Name:    "selector_downstream: run graph selector",
						Command: binary,
						Args: []string{
							"run",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-downstream",
							"--selector", "products+",
							filepath.Join(currentFolder, "test-pipelines/run-with-downstream-pipeline"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "selector_downstream: query created tables",
						Command: binary,
						Args: []string{
							"query",
							"--config-file", filepath.Join(currentFolder, ".bruin.yml"),
							"--env", "env-selector-downstream",
							"--connection", "duckdb-run-with-downstream",
							"--query", "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY table_name;",
							"--output", "json",
						},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/run-with-downstream-pipeline/expectations/selector_downstream_tables.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "interval_modifiers",
			workflow: e2e.Workflow{
				Name: "interval_modifiers",
				Steps: []e2e.Task{
					{
						Name:    "interval_modifiers: run interval_modifiers",
						Command: binary,
						Args:    []string{"run", "--apply-interval-modifiers", "-env", "env-interval-modifiers", "--start-date", "2025-04-02T09:30:00.000Z", "--end-date", "2025-04-02T11:30:00.000Z", filepath.Join(currentFolder, "test-pipelines/interval-modifiers-pipeline/assets/products.sql")},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "interval_modifiers: query the table",
						Command: binary,
						Args:    []string{"query", "--env", "env-interval-modifiers", "--asset", filepath.Join(currentFolder, "test-pipelines/interval-modifiers-pipeline/assets/products.sql"), "--query", "SELECT * FROM products", "--output", "json"},
						Env:     []string{},

						Expected: e2e.Output{
							ExitCode: 0,
							Output:   helpers.ReadFile(filepath.Join(currentFolder, "test-pipelines/interval-modifiers-pipeline/expectations/final_expected.json")),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputJSON,
						},
					},
				},
			},
		},
		{
			name: "run_pipeline_with_variables",
			workflow: e2e.Workflow{
				Name: "run_pipeline_with_variables",
				Steps: []e2e.Task{
					{
						Name:    "variables: run pipeline",
						Command: binary,
						Args: []string{
							"run",
							filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "variables: validate output (run pipeline)",
						Command: binary,
						Args: []string{
							"query",
							"--connection", "duckdb-variables",
							"--query", `SELECT name FROM public.users`,
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌──────┐\n│ NAME │\n├──────┤\n│ jhon │\n│ erik │\n└──────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "variables: run pipeline with json override",
						Command: binary,
						Args: []string{
							"run",
							"--var", `{"users": ["mark", "nicholas"]}`,
							filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "variables: validate output (run pipeline with json override)",
						Command: binary,
						Args: []string{
							"query",
							"--connection", "duckdb-variables",
							"--query", `SELECT name FROM public.users`,
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌──────────┐\n│ NAME     │\n├──────────┤\n│ mark     │\n│ nicholas │\n└──────────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "variables: run pipeline with key=value override",
						Command: binary,
						Args: []string{
							"run",
							"--var", `users=["tanaka", "yamaguchi"]`,
							filepath.Join(currentFolder, "test-pipelines/variables-interpolation/assets/users.sql"),
						},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "variables: validate output (run pipeline with key=value override)",
						Command: binary,
						Args: []string{
							"query",
							"--connection", "duckdb-variables",
							"--query", `SELECT name FROM public.users`,
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌───────────┐\n│ NAME      │\n├───────────┤\n│ tanaka    │\n│ yamaguchi │\n└───────────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "variables: get databases from duckdb",
						Command: binary,
						Args: []string{
							"internal",
							"fetch-databases",
							"--connection", "duckdb-variables",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"public"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		//nolint:dupl
		{
			name: "run_pipeline_with_scd2_by_column",
			workflow: e2e.Workflow{
				Name: "run_pipeline_with_scd2_by_column",
				Steps: []e2e.Task{
					{
						Name:    "scd2-col-01a: create test directory",
						Command: "mkdir",
						Args:    []string{"-p", filepath.Join(tempdir, "test-scd2-by-column")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-col-01b: initialize git repository",
						Command:    "git",
						Args:       []string{"init"},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-column"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-col-01c: copy pipeline files",
						Command:    "cp",
						Args:       []string{"-a", filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline"), "."},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-column"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-02: run pipeline with full refresh",
						Command: binary,
						Args:    []string{"run", "--full-refresh", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column", filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-03: query the initial table",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column", "--query", "SELECT ID, Name, Price, _is_current FROM test.menu ORDER BY ID, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline/expectations/scd2_by_col_expected_initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-03b: verify metadata timestamp types",
						Command: binary,
						Args: []string{
							"query",
							"--config-file",
							filepath.Join(currentFolder, ".bruin.yml"),
							"--connection",
							"duckdb-scd2-by-column",
							"--query",
							"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'test' AND table_name = 'menu' AND column_name IN ('_valid_from', '_valid_until') ORDER BY column_name;",
							"--output",
							"csv",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline/expectations/scd2_by_col_metadata_types.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-04a: copy menu_updated_01.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/menu_updated_01.sql"), filepath.Join(tempdir, "test-scd2-by-column/scd2-by-column-pipeline/assets/menu.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-04b: run pipeline with updated menu",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column", filepath.Join(tempdir, "test-scd2-by-column/scd2-by-column-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-05: query the updated table 01",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column", "--query", "SELECT ID, Name, Price, _is_current FROM test.menu ORDER BY ID, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline/expectations/scd2_by_col_expected_updated_01.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-06a: copy menu_updated_02.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/menu_updated_02.sql"), filepath.Join(tempdir, "test-scd2-by-column/scd2-by-column-pipeline/assets/menu.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-06b: run pipeline with updated menu 02",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column", filepath.Join(tempdir, "test-scd2-by-column/scd2-by-column-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-07: query the updated table 02",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column", "--query", "SELECT ID, Name, Price, _is_current FROM test.menu ORDER BY ID, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-pipeline/expectations/scd2_by_col_expected_updated_02.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
				},
			},
		},
		{
			name: "run_pipeline_with_scd2_by_time",
			workflow: e2e.Workflow{
				Name: "run_pipeline_with_scd2_by_time",
				Steps: []e2e.Task{
					{
						Name:    "scd2-time-01a: create test directory",
						Command: "mkdir",
						Args:    []string{"-p", filepath.Join(tempdir, "test-scd2-by-time")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-time-01b: initialize git repository",
						Command:    "git",
						Args:       []string{"init"},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-time"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-time-01c: copy pipeline files",
						Command:    "cp",
						Args:       []string{"-a", filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-time-pipeline"), "."},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-time"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-02: run pipeline with full refresh",
						Command: binary,
						Args:    []string{"run", "--full-refresh", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-time", filepath.Join(tempdir, "test-scd2-by-time/scd2-by-time-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-03: query the initial table",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-time", "--query", "SELECT product_id,product_name,stock,_is_current,_valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-time-pipeline/expectations/scd2_by_time_expected_initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-time-03b: verify metadata timestamp types",
						Command: binary,
						Args: []string{
							"query",
							"--config-file",
							filepath.Join(currentFolder, ".bruin.yml"),
							"--connection",
							"duckdb-scd2-by-time",
							"--query",
							"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'test' AND table_name = 'products' AND column_name IN ('_valid_from', '_valid_until') ORDER BY column_name;",
							"--output",
							"csv",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-time-pipeline/expectations/scd2_by_time_metadata_types.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-time-04a: copy products_updated_01.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/products_updated_01.sql"), filepath.Join(tempdir, "test-scd2-by-time/scd2-by-time-pipeline/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-04b: run pipeline with updated products",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-time", filepath.Join(tempdir, "test-scd2-by-time/scd2-by-time-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-05: query the updated table 01",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-time", "--query", "SELECT product_id,product_name,stock,_is_current,_valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-time-pipeline/expectations/scd2_by_time_expected_update_01.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-time-06a: copy products_updated_02.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/products_updated_02.sql"), filepath.Join(tempdir, "test-scd2-by-time/scd2-by-time-pipeline/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-06b: run pipeline with updated products 02",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-time", filepath.Join(tempdir, "test-scd2-by-time/scd2-by-time-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-time-07: query the updated table 02",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-time", "--query", "SELECT product_id,product_name,stock,_is_current,_valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-time-pipeline/expectations/scd2_by_time_expected_update_02.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
				},
			},
		},
		{
			name: "run_pipeline_with_scd2_by_column_incremental_key",
			workflow: e2e.Workflow{
				Name: "run_pipeline_with_scd2_by_column_incremental_key",
				Steps: []e2e.Task{
					{
						Name:    "scd2-col-ik-01a: create test directory",
						Command: "mkdir",
						Args:    []string{"-p", filepath.Join(tempdir, "test-scd2-by-column-incremental-key")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-col-ik-01b: initialize git repository",
						Command:    "git",
						Args:       []string{"init"},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-column-incremental-key"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "scd2-col-ik-01c: copy pipeline files",
						Command:    "cp",
						Args:       []string{"-a", filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-incremental-key-pipeline"), "."},
						WorkingDir: filepath.Join(tempdir, "test-scd2-by-column-incremental-key"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-02: run pipeline with full refresh",
						Command: binary,
						Args:    []string{"run", "--full-refresh", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column-incremental-key", filepath.Join(tempdir, "test-scd2-by-column-incremental-key/scd2-by-column-incremental-key-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-03: query the initial table",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column-incremental-key", "--query", "SELECT product_id, product_name, price, _is_current, _valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-incremental-key-pipeline/expectations/scd2_by_col_ik_expected_initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-ik-03b: verify metadata timestamp types",
						Command: binary,
						Args: []string{
							"query",
							"--config-file",
							filepath.Join(currentFolder, ".bruin.yml"),
							"--connection",
							"duckdb-scd2-by-column-incremental-key",
							"--query",
							"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'test' AND table_name = 'products' AND column_name IN ('_valid_from', '_valid_until') ORDER BY column_name;",
							"--output",
							"csv",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-incremental-key-pipeline/expectations/scd2_by_col_ik_metadata_types.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-ik-04a: copy products_incremental_key_updated_01.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/products_incremental_key_updated_01.sql"), filepath.Join(tempdir, "test-scd2-by-column-incremental-key/scd2-by-column-incremental-key-pipeline/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-04b: run pipeline with updated products",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column-incremental-key", filepath.Join(tempdir, "test-scd2-by-column-incremental-key/scd2-by-column-incremental-key-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-05: query the updated table 01",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column-incremental-key", "--query", "SELECT product_id, product_name, price, _is_current, _valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-incremental-key-pipeline/expectations/scd2_by_col_ik_expected_updated_01.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "scd2-col-ik-06a: copy products_incremental_key_updated_02.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/resources/products_incremental_key_updated_02.sql"), filepath.Join(tempdir, "test-scd2-by-column-incremental-key/scd2-by-column-incremental-key-pipeline/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-06b: run pipeline with updated products 02",
						Command: binary,
						Args:    []string{"run", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--env", "env-scd2-by-column-incremental-key", filepath.Join(tempdir, "test-scd2-by-column-incremental-key/scd2-by-column-incremental-key-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "scd2-col-ik-07: query the updated table 02",
						Command: binary,
						Args:    []string{"query", "--config-file", filepath.Join(currentFolder, ".bruin.yml"), "--connection", "duckdb-scd2-by-column-incremental-key", "--query", "SELECT product_id, product_name, price, _is_current, _valid_from FROM test.products ORDER BY product_id, _valid_from;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-scd2-tests/scd2-by-column-incremental-key-pipeline/expectations/scd2_by_col_ik_expected_updated_02.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
				},
			},
		},
		{
			name: "patch_pipeline_workflow",
			workflow: e2e.Workflow{
				Name: "patch_pipeline_workflow",
				Steps: []e2e.Task{
					{
						Name:    "patch: create test directory",
						Command: "mkdir",
						Args:    []string{"-p", filepath.Join(tempdir, "test-patch-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "patch: initialize git repository",
						Command:    "git",
						Args:       []string{"init"},
						WorkingDir: filepath.Join(tempdir, "test-patch-pipeline"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:       "patch: copy simple pipeline",
						Command:    "cp",
						Args:       []string{filepath.Join(currentFolder, "../pkg/pipeline/testdata/persist/simple-pipeline.yml"), "pipeline.yml"},
						WorkingDir: filepath.Join(tempdir, "test-patch-pipeline"),
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "patch: patch pipeline name and add retries",
						Command: binary,
						Args:    []string{"internal", "patch-pipeline", "--body", `{"name": "patched-pipeline", "retries": 5}`, filepath.Join(tempdir, "test-patch-pipeline/pipeline.yml")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "patch: patch pipeline concurrency and schedule",
						Command: binary,
						Args:    []string{"internal", "patch-pipeline", "--body", `{"concurrency": 10, "schedule": "daily"}`, filepath.Join(tempdir, "test-patch-pipeline/pipeline.yml")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "patch: patch pipeline with assets",
						Command: binary,
						Args:    []string{"internal", "patch-pipeline", "--body", `{"name": "final-pipeline", "assets": [{"name": "test-asset", "type": "python"}]}`, filepath.Join(tempdir, "test-patch-pipeline/pipeline.yml")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "patch: verify final pipeline with parse-pipeline",
						Command: binary,
						Args:    []string{"internal", "parse-pipeline", filepath.Join(tempdir, "test-patch-pipeline")},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"final-pipeline", "daily", "2023-01-01", "my-connection", "retries\":5", "concurrency\":10"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "duckdb_hooks_workflow",
			workflow: e2e.Workflow{
				Name: "duckdb_hooks_workflow",
				Steps: []e2e.Task{
					{
						Name:    "hooks: run pipeline",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-hooks-pipeline")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"bruin run completed", "Finished: hooks_test.main_table"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "hooks: query hook log",
						Command: binary,
						Args: []string{
							"query",
							"--connection",
							"duckdb-default",
							"--query",
							"SELECT step FROM hooks_test.hook_log ORDER BY step;",
							"--output",
							"csv",
						},
						Env: []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-hooks-pipeline/expectations/hook_log.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
				},
			},
		},
		{
			name: "duckdb_create_replace_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_create_replace_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-cr-00: ensure initial orders.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/resources/orders_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/assets/orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-cr-01: run pipeline with initial data",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-cr-02: query the initial data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.orders ORDER BY order_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/expectations/initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-cr-03: replace orders.sql with orders_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/resources/orders_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/assets/orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-cr-04: run pipeline after replacing asset",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-cr-05: query the replaced data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.orders ORDER BY order_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/expectations/replaced.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-cr-06: restore original orders.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/resources/orders_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-create-replace/assets/orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_delete_insert_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_delete_insert_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-di-00: ensure initial products.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/resources/products_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-di-01: run pipeline with initial data",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-di-02: query the initial data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.products ORDER BY product_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/expectations/initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-di-03: replace products.sql with products_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/resources/products_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-di-04: run pipeline after replacing asset",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-di-05: query data after delete+insert",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.products ORDER BY product_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/expectations/after_delete_insert.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-di-06: restore original products.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/resources/products_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-delete-insert/assets/products.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_incremental_first_run",
			workflow: e2e.Workflow{
				Name: "duckdb_incremental_first_run",
				Steps: []e2e.Task{
					{
						Name:    "first-run-00: drop the tables left by earlier runs",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "DROP SCHEMA IF EXISTS first_run CASCADE;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "first-run-01: run without --full-refresh while the tables are missing",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-incremental-first-run")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "first-run-02: run again to load into the created tables",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-incremental-first-run")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "first-run-03: query the merged table",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM first_run.orders ORDER BY order_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-incremental-first-run/expectations/orders.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "first-run-04: query the appended table",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM first_run.events ORDER BY event_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-incremental-first-run/expectations/events.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
				},
			},
		},
		{
			name: "duckdb_merge_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_merge_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-merge-00: ensure initial inventory.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/resources/inventory_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/assets/inventory.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-merge-01: run pipeline with initial data",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-merge-02: query the initial data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.inventory ORDER BY item_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/expectations/initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-merge-03: replace inventory.sql with inventory_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/resources/inventory_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/assets/inventory.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-merge-04: run pipeline after replacing asset",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-merge-05: query data after merge",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.inventory ORDER BY item_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/expectations/after_merge.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-merge-06: restore original inventory.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/resources/inventory_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-merge/assets/inventory.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_truncate_insert_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_truncate_insert_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-trunc-00: ensure initial books.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/resources/books_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/assets/books.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-01: run pipeline with initial data",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-02: query the initial data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.books ORDER BY book_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/expectations/initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-trunc-03: get initial table structure",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "PRAGMA table_info('test.books');", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-04: replace books.sql with books_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/resources/books_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/assets/books.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-05: run pipeline after replacing asset",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-06: query data after truncate+insert",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.books ORDER BY book_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/expectations/after_truncate.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-trunc-07: verify table structure unchanged",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "PRAGMA table_info('test.books');", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-trunc-08: restore original books.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/resources/books_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-truncate-insert/assets/books.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_append_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_append_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-app-00: ensure initial logs.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/resources/logs_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/assets/logs.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-app-01: run pipeline with initial data",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-app-02: query the initial data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.logs ORDER BY log_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/expectations/initial.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-app-03: replace logs.sql with logs_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/resources/logs_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/assets/logs.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-app-04: run pipeline to append new data",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-app-05: query data after append",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT * FROM test.logs ORDER BY log_id;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/expectations/after_append.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-app-06: restore original logs.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/resources/logs_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-append/assets/logs.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_data_vault_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_data_vault_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-dv-00: ensure initial customer_orders.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/resources/customer_orders_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/assets/customer_orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-dv-01: run pipeline with initial Data Vault rows",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-dv-02: replace customer_orders.sql with customer_orders_v2.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/resources/customer_orders_v2.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/assets/customer_orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-dv-03: run pipeline with changed Data Vault rows",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-dv-04: run pipeline again to verify idempotency",
						Command: binary,
						Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-dv-05: query final hub data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT customer_hk, customer_bk, strftime(load_dts, '%Y-%m-%d %H:%M:%S') AS load_dts, record_source FROM rdv.hub_customer ORDER BY customer_hk;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/expectations/final_hub.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-dv-06: query final link data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT customer_order_hk, customer_hk, order_hk FROM rdv.link_customer_order ORDER BY customer_order_hk;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/expectations/final_link.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-dv-07: query final satellite data",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT customer_hk, hashdiff, strftime(load_dts, '%Y-%m-%d %H:%M:%S') AS load_dts, customer_name, email FROM rdv.sat_customer_details ORDER BY customer_hk, load_dts;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							CSVFile:  filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/expectations/final_satellite.csv"),
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByCSV,
						},
					},
					{
						Name:    "mat-dv-08: restore original customer_orders.sql",
						Command: "cp",
						Args:    []string{filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/resources/customer_orders_v1.sql"), filepath.Join(currentFolder, "test-pipelines/duckdb-datavault-materialization/assets/customer_orders.sql")},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
				},
			},
		},
		{
			name: "duckdb_ddl_materialization",
			workflow: e2e.Workflow{
				Name: "duckdb_ddl_materialization",
				Steps: []e2e.Task{
					{
						Name:    "mat-ddl-01: run pipeline with DDL strategy",
						Command: binary,
						Args:    []string{"run", "--full-refresh", filepath.Join(currentFolder, "test-pipelines/duckdb-materialization-ddl")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
						},
					},
					{
						Name:    "mat-ddl-02: verify table exists but is empty",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "SELECT COUNT(*) as row_count FROM test.customers;", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "row_count\n0\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "mat-ddl-03: verify table structure",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-mat-test", "--query", "PRAGMA table_info('test.customers');", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"customer_id", "name", "email", "created_at"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "pipeline_start_date_ignored",
			workflow: e2e.Workflow{
				Name: "pipeline_start_date_ignored",
				Steps: []e2e.Task{
					{
						Name:    "start-date-ignored: run with explicit start-date and end-date",
						Command: binary,
						Args:    []string{"run", "--env", "env-start-date-flags", "--start-date", "2024-01-15", "--end-date", "2024-01-31", filepath.Join(currentFolder, "test-pipelines/start-date-flags-test")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"bruin run completed", "Finished: date_capture"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "start-date-ignored: validate CLI start-date was used, not pipeline start_date",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-start-date-flags", "--query", "SELECT captured_start_date, captured_end_date FROM date_capture", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"2024-01-15", "2024-01-31"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "start-date-ignored: run with full-refresh still uses CLI start-date",
						Command: binary,
						Args:    []string{"run", "--env", "env-start-date-flags", "--full-refresh", "--start-date", "2024-01-15", "--end-date", "2024-01-31", filepath.Join(currentFolder, "test-pipelines/start-date-flags-test")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"bruin run completed", "Finished: date_capture"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "start-date-ignored: validate full-refresh uses CLI start-date, not pipeline start_date",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-start-date-flags", "--query", "SELECT captured_start_date, captured_end_date FROM date_capture", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"2024-01-15", "2024-01-31"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "run_without_start_date_flag",
			workflow: e2e.Workflow{
				Name: "run_without_start_date_flag",
				Steps: []e2e.Task{
					{
						Name:    "no-start-date-flag: run without --start-date flag",
						Command: binary,
						Args:    []string{"run", "--env", "env-start-date-flags", filepath.Join(currentFolder, "test-pipelines/start-date-flags-test")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"bruin run completed", "Finished: date_capture"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "no-start-date-flag: validate default date (yesterday) was used, not pipeline start_date",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-start-date-flags", "--query", "SELECT captured_start_date FROM date_capture", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{time.Now().AddDate(0, 0, -1).Format("2006-01-02")},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "asset_start_date_ignored",
			workflow: e2e.Workflow{
				Name: "asset_start_date_ignored",
				Steps: []e2e.Task{
					{
						Name:    "asset-start-date-ignored: run asset with start_date defined",
						Command: binary,
						Args:    []string{"run", "--env", "env-start-date-flags", "--start-date", "2024-01-15", "--end-date", "2024-01-31", filepath.Join(currentFolder, "test-pipelines/asset-start-date-ignored/assets/asset_with_start_date.sql")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"bruin run completed", "Finished: asset_with_start_date"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "asset-start-date-ignored: validate CLI start-date was used, not asset start_date",
						Command: binary,
						Args:    []string{"query", "--connection", "duckdb-start-date-flags", "--query", "SELECT captured_start_date, captured_end_date FROM asset_with_start_date", "--output", "csv"},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"2024-01-15", "2024-01-31"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "python_mat",
			workflow: e2e.Workflow{
				Name: "python_mat",
				Steps: []e2e.Task{
					{
						Name:    "python_mat: run all success/skip assets",
						Command: binary,
						Args:    []string{"run", "--workers", "1", "--env", "env-python-mat", filepath.Join(currentFolder, "test-pipelines/python-mat")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{
								"Finished: mat.yield_dicts",
								"Finished: mat.yield_batches",
								"Finished: mat.nullable_dicts",
								"Finished: mat.table_after_dict",
								"Finished: mat.table_before_dict",
								"Finished: mat.pandas_df",
								"Finished: mat.polars_df",
								"Finished: mat.pyarrow_table",
								"Finished: mat.pyarrow_tables",
								"Finished: materialize.country",
								"materialize() returned None, skipping materialization",
								"Finished: mat.none_return",
								"Finished: mat.empty_generator",
								"Finished: mat.empty_list",
							},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "python_mat: verify yield_dicts row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.yield_dicts",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 5   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify yield_batches row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.yield_batches",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 6   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify pandas_df row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.pandas_df",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 3   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify polars_df row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.polars_df",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 3   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify pyarrow_table row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.pyarrow_table",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 3   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify pyarrow_tables row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.pyarrow_tables",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 4   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify nullable_dicts row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.nullable_dicts",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 3   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify nullable_dicts typed values survive null-first yield",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT sum(score) AS s FROM mat.nullable_dicts",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ S   │\n├─────┤\n│ 149 │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify table_after_dict row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.table_after_dict",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 2   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify table_after_dict typed value",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT sum(col_a) AS s FROM mat.table_after_dict",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌───┐\n│ S │\n├───┤\n│ 1 │\n└───┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify table_before_dict row count",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT count(*) AS cnt FROM mat.table_before_dict",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 2   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
					{
						Name:    "python_mat: verify table_before_dict typed value",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat",
							"--connection", "duckdb-python-mat",
							"--query", "SELECT sum(col_a) AS s FROM mat.table_before_dict",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌───┐\n│ S │\n├───┤\n│ 1 │\n└───┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
				},
			},
		},
		{
			name: "python_mat_errors",
			workflow: e2e.Workflow{
				Name: "python_mat_errors",
				Steps: []e2e.Task{
					{
						Name:    "python_mat_errors: run error assets",
						Command: binary,
						Args:    []string{"run", "--env", "env-python-mat-errors", filepath.Join(currentFolder, "test-pipelines/python-mat-errors")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 1,
							Contains: []string{"Failed: mat.exception", "Failed: mat.exit"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
				},
			},
		},
		{
			name: "python_mat_merge",
			workflow: e2e.Workflow{
				Name: "python_mat_merge",
				Steps: []e2e.Task{
					{
						Name:    "merge: first run (Jan 1-15, inserts ids 1,2,3)",
						Command: binary,
						Args:    []string{"run", "--start-date", "2024-01-01", "--end-date", "2024-01-15", "--env", "env-python-mat-merge", filepath.Join(currentFolder, "test-pipelines/python-mat-merge")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"Finished: mat.merge_test"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "merge: second run (Jan 10-31, merges ids 2,3 and inserts 4,5)",
						Command: binary,
						Args:    []string{"run", "--start-date", "2024-01-10", "--end-date", "2024-01-31", "--env", "env-python-mat-merge", filepath.Join(currentFolder, "test-pipelines/python-mat-merge")},
						Env:     []string{},
						Expected: e2e.Output{
							ExitCode: 0,
							Contains: []string{"Finished: mat.merge_test"},
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByContains,
						},
					},
					{
						Name:    "merge: verify 5 unique rows (no duplicates from overlapping ids 2,3)",
						Command: binary,
						Args: []string{
							"query",
							"--env", "env-python-mat-merge",
							"--connection", "duckdb-python-mat-merge",
							"--query", "SELECT count(*) AS cnt FROM mat.merge_test",
						},
						WorkingDir: currentFolder,
						Expected: e2e.Output{
							ExitCode: 0,
							Output:   "┌─────┐\n│ CNT │\n├─────┤\n│ 5   │\n└─────┘\n",
						},
						Asserts: []func(*e2e.Task) error{
							e2e.AssertByExitCode,
							e2e.AssertByOutputString,
						},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Check if parallel execution is enabled via environment variable
			if os.Getenv("ENABLE_PARALLEL") == "1" {
				t.Parallel()
			}
			err := tt.workflow.Run()

			require.NoError(t, err, "Workflow %s failed: %v", tt.workflow.Name, err)
		})
	}
}

//nolint:paralleltest
func TestModifiedFlag(t *testing.T) {
	cleanupDuckDBFiles(t)

	currentFolder, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get current working directory: %v", err)
	}

	binary := bruinBinary(currentFolder)

	tempdir := t.TempDir()
	modifiedTestDir := filepath.Join(tempdir, "modified-test")

	workflow := e2e.Workflow{
		Name: "run_modified_with_downstream",
		Steps: []e2e.Task{
			{
				Name:    "modified: copy pipeline to temp dir",
				Command: "cp",
				Args:    []string{"-r", filepath.Join(currentFolder, "test-pipelines/run-with-downstream-pipeline"), modifiedTestDir},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
			{
				Name:    "modified: copy .bruin.yml to temp dir",
				Command: "cp",
				Args:    []string{filepath.Join(currentFolder, ".bruin.yml"), modifiedTestDir + "/"},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
			{
				Name:    "modified: copy duckdb-files to temp dir",
				Command: "cp",
				Args:    []string{"-r", filepath.Join(currentFolder, "duckdb-files"), modifiedTestDir + "/"},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
			{
				Name:       "modified: git init and create main branch with initial commit",
				Command:    "bash",
				Args:       []string{"-c", "git init -b main && git config user.name 'test' && git config user.email 'test@test.com' && git add -A && git commit -m 'initial commit'"},
				WorkingDir: modifiedTestDir,
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
			{
				Name:       "modified: create feature branch and modify products.sql",
				Command:    "bash",
				Args:       []string{"-c", "git checkout -b feature-branch && echo '-- modified' >> assets/products.sql && git add -A && git commit -m 'modify products'"},
				WorkingDir: modifiedTestDir,
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
			{
				Name:       "modified: run with --modified --downstream",
				Command:    binary,
				Args:       []string{"run", "--modified", "--downstream", "--env", "env-run-with-downstream", "--start-date", "2024-01-01", "--end-date", "2024-12-31", modifiedTestDir},
				WorkingDir: modifiedTestDir,
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						"Running 1 modified asset(s): products (with downstream)",
						"Finished: products",
						"Finished: products:price:positive",
						"Finished: product_price_summary",
						"Finished: product_price_summary:product_count:non_negative",
						"Finished: product_price_summary:total_stock:non_negative",
						"bruin run completed",
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
	}

	err = workflow.Run()
	require.NoError(t, err, "Workflow %s failed: %v", workflow.Name, err)
}

//nolint:paralleltest
func TestIngestrTasks(t *testing.T) {
	cleanupDuckDBFiles(t)

	// Check if parallel execution is enabled via environment variable
	if os.Getenv("ENABLE_PARALLEL") == "1" {
		t.Parallel()
	}

	currentFolder, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get current working directory: %v", err)
	}

	binary := bruinBinary(currentFolder)

	tests := []struct {
		name string
		task e2e.Task
	}{
		{
			name: "ingestr-pipeline",
			task: e2e.Task{
				Name:    "ingestr-pipeline",
				Command: binary,
				Args:    []string{"run", "-env", "env-ingestr", filepath.Join(currentFolder, "test-pipelines/ingestr-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "Finished: chess_playground.profiles", "Finished: chess_playground.games", "Finished: chess_playground.player_summary", "Finished: chess_playground.player_summary:total_games:positive"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-seed-data",
			task: e2e.Task{
				Name:    "run-seed-data",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-seed-data", filepath.Join(currentFolder, "test-pipelines/run-seed-data/assets/seed.asset.yml")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-asset-default-option-pipeline",
			task: e2e.Task{
				Name:    "run-asset-default-option-pipeline",
				Command: binary,
				Args:    []string{"run", "--env", "env-run-default-option", filepath.Join(currentFolder, "test-pipelines/parse-default-option")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 4 assets", "bruin run completed", "Finished: chess_playground.player_summary", "Finished: chess_playground.games", "Finished: python_asset"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "run-python-pyproject-materialization",
			task: e2e.Task{
				Name:    "run-python-pyproject-materialization",
				Command: binary,
				Args:    []string{"run", "--env", "env-python-pyproject-materialization", filepath.Join(currentFolder, "test-pipelines/python-pyproject-materialization")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated 1 assets", "bruin run completed", "Finished: materialize.countries"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-r-basic-execution",
			task: e2e.Task{
				Name:    "validate-r-basic-execution",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/r-basic-execution")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "run-r-basic-execution",
			task: e2e.Task{
				Name:    "run-r-basic-execution",
				Command: binary,
				Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/r-basic-execution")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Hello from R!", "2 + 2 = 4"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-r-with-connections",
			task: e2e.Task{
				Name:    "validate-r-with-connections",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/r-with-connections")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
				},
			},
		},
		{
			name: "run-r-with-connections",
			task: e2e.Task{
				Name:    "run-r-with-connections",
				Command: binary,
				Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/r-with-connections")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"All environment variable tests passed!"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Check if parallel execution is enabled via environment variable
			if os.Getenv("ENABLE_PARALLEL") == "1" {
				t.Parallel()
			}
			err := tt.task.Run()
			require.NoError(t, err, "Task %s failed: %v", tt.task.Name, err)
		})
	}
}

func TestIngestrTasksInterleavedDuckDB(t *testing.T) {
	t.Parallel()
	cwd, err := os.Getwd()
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, exec.CommandContext(t.Context(), "git", "init", dir).Run())
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "assets"), 0o755))
	files := map[string]string{
		".bruin.yml": `default_environment: test
environments:
  test:
    connections:
      duckdb:
        - name: local
          path: interleaved.duckdb
        - name: reuse
          path: reuse.duckdb
      csv:
        - name: first_csv
          path: first.csv
        - name: second_csv
          path: second.csv
`,
		"pipeline.yml":     "name: interleaved_duckdb\ndefault_connections:\n  duckdb: local\n",
		"requirements.txt": "duckdb==1.5.2\n",
		"first.csv":        "id,value\n1,11\n2,23\n",
		"second.csv":       "id,value\n1,3\n2,5\n3,13\n",
		"assets/reuse_start.sql": `/* @bruin
name: handoff.reuse_start
type: duckdb.sql
connection: reuse
@bruin */
SET GLOBAL default_null_order = 'NULLS_FIRST'
`,
		"assets/reuse_check.sql": `/* @bruin
name: handoff.reuse_check
type: duckdb.sql
connection: reuse
depends: [handoff.reuse_start]
@bruin */
SELECT CASE WHEN current_setting('default_null_order') = 'NULLS_FIRST' THEN 1 ELSE error('engine was not reused') END
`,
		"assets/start.sql": `/* @bruin
name: handoff.start
type: duckdb.sql
materialization:
  type: table
columns:
  - name: value
    type: integer
    checks:
      - name: not_null
@bruin */
SELECT 7 AS value
`,
		"assets/first.asset.yml": `name: handoff.first
type: ingestr
depends: [handoff.start]
parameters:
  source_connection: first_csv
  source_table: sample
  destination: duckdb
  incremental_strategy: replace
columns:
  - name: id
    type: integer
    checks:
      - name: unique
      - name: not_null
`,
		"assets/middle.sql": `/* @bruin
name: handoff.middle
type: duckdb.sql
depends: [handoff.first, handoff.start]
materialization:
  type: table
columns:
  - name: value
    type: integer
    checks:
      - name: not_null
@bruin */
SELECT CAST(SUM(CAST(f.value AS INTEGER)) + s.value AS INTEGER) AS value
FROM handoff.first f CROSS JOIN handoff.start s
GROUP BY s.value
`,
		"assets/script.py": `"""@bruin
name: handoff.script
type: python
depends: [handoff.middle, handoff.reuse_check]
@bruin"""
import duckdb

with duckdb.connect("interleaved.duckdb") as conn:
    assert conn.execute("SELECT value FROM handoff.middle").fetchone()[0] == 41
    conn.execute("UPDATE handoff.middle SET value = value + 17")
`,
		"assets/second.asset.yml": `name: handoff.second
type: ingestr
depends: [handoff.script]
parameters:
  source_connection: second_csv
  source_table: sample
  destination: duckdb
  incremental_strategy: replace
columns:
  - name: id
    type: integer
    checks:
      - name: unique
      - name: not_null
`,
		"assets/final.sql": `/* @bruin
name: handoff.final
type: duckdb.sql
depends: [handoff.second, handoff.middle]
materialization:
  type: table
columns:
  - name: total
    type: integer
    checks:
      - name: not_null
custom_checks:
  - name: exact_result
    query: SELECT COUNT(*) FROM handoff.final WHERE total != 79
    value: 0
@bruin */
SELECT CAST(m.value + SUM(CAST(s.value AS INTEGER)) AS INTEGER) AS total
FROM handoff.middle m CROSS JOIN handoff.second s
GROUP BY m.value
`,
	}
	for path, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, path), []byte(contents), 0o600))
	}
	for run := range 3 {
		command := exec.CommandContext(t.Context(), bruinBinary(cwd), "run", "--workers", "8", "--no-color", dir)
		command.Dir = dir
		output, err := command.CombinedOutput()
		require.NoError(t, err, "run %d: %s", run+1, output)
		require.Contains(t, string(output), "bruin run completed successfully")
		// Check values and row counts independently of the pipeline's checks,
		// including on repeat runs where ingestion must replace previous rows.
		command = exec.CommandContext(t.Context(), bruinBinary(cwd), "query", "--connection", "local", "--query",
			"SELECT (SELECT COUNT(*) FROM handoff.first) AS first_count, (SELECT COUNT(*) FROM handoff.second) AS second_count, total FROM handoff.final", "--output", "csv")
		command.Dir = dir
		output, err = command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Equal(t, "first_count,second_count,total\n2,3,79", strings.TrimSpace(string(output)))
		t.Logf("run %d: SQL/ingestr/Python assets, engine reuse asserted, eight checks, workers=8; counts=2,3 total=79", run+1)
	}
}

//nolint:paralleltest
func TestMacros(t *testing.T) {
	cleanupDuckDBFiles(t)

	// Check if parallel execution is enabled via environment variable
	if os.Getenv("ENABLE_PARALLEL") == "1" {
		t.Parallel()
	}

	currentFolder, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get current working directory: %v", err)
	}

	binary := bruinBinary(currentFolder)

	tests := []struct {
		name string
		task e2e.Task
	}{
		{
			name: "macros-pipeline",
			task: e2e.Task{
				Name:    "macros-pipeline",
				Command: binary,
				Args:    []string{"run", filepath.Join(currentFolder, "test-pipelines/macros-pipeline")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"bruin run completed", "3 succeeded"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-single-asset",
			task: e2e.Task{
				Name:    "validate-single-asset",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/happy-path/assets/products.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated", "products.sql", "all good"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "validate-pipeline",
			task: e2e.Task{
				Name:    "validate-pipeline",
				Command: binary,
				Args:    []string{"validate", filepath.Join(currentFolder, "test-pipelines/happy-path")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{"Successfully validated", "assets across 1 pipeline", "all good"},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "rerun-cooldown-translation",
			task: e2e.Task{
				Name:    "rerun-cooldown-translation",
				Command: binary,
				Args:    []string{"internal", "parse-pipeline", filepath.Join(currentFolder, "test-pipelines/rerun-cooldown")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						// Pipeline default rerun_cooldown
						`"default":{"type":"","materialization":null,"parameters":null,"secrets":null,"hooks":{},"snowflake":null,"athena":null,"bigquery":null,"interval_modifiers":null,"rerun_cooldown":300}`, `"retries_delay":300`,
						// Asset with explicit rerun_cooldown
						`"name":"test_asset"`, `"rerun_cooldown":600`, `"retries_delay":600`,
						// Asset that inherits from pipeline
						`"name":"inherits_pipeline"`, `"retries_delay":300`,
						// Asset with disabled retries
						`"name":"no_delay"`, `"rerun_cooldown":-1`, `"retries_delay":0`,
						// Python asset with rerun_cooldown
						`"name":"python_test"`, `"rerun_cooldown":900`, `"retries_delay":900`,
						// Ingestr asset with rerun_cooldown
						`"name":"ingestr_test"`, `"rerun_cooldown":450`, `"retries_delay":450`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
		{
			name: "rerun-cooldown-asset-parsing",
			task: e2e.Task{
				Name:    "rerun-cooldown-asset-parsing",
				Command: binary,
				Args:    []string{"internal", "parse-asset", filepath.Join(currentFolder, "test-pipelines/rerun-cooldown/assets/test_asset.sql")},
				Env:     []string{},
				Expected: e2e.Output{
					ExitCode: 0,
					Contains: []string{
						// Asset with explicit rerun_cooldown should translate correctly
						`"name":"test_asset"`, `"rerun_cooldown":600`, `"retries_delay":600`,
					},
				},
				Asserts: []func(*e2e.Task) error{
					e2e.AssertByExitCode,
					e2e.AssertByContains,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Check if parallel execution is enabled via environment variable
			if os.Getenv("ENABLE_PARALLEL") == "1" {
				t.Parallel()
			}
			err := tt.task.Run()
			require.NoError(t, err, "Task %s failed: %v", tt.task.Name, err)
		})
	}
}

func TestWorkflowTasksProve(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	git := func(args ...string) {
		t.Helper()
		args = append([]string{"-C", f.dir, "-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"}, args...)
		out, err := exec.CommandContext(t.Context(), "git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	prove := func(args ...string) string {
		t.Helper()
		var stderr strings.Builder
		c := f.command(t.Context(), append([]string{"prove", "--base", "HEAD"}, args...)...)
		c.Stderr = &stderr
		out, err := c.Output()
		require.NoError(t, err, "%s\n%s", out, stderr.String())
		return string(out)
	}
	const load = "/* @bruin\nname: load\ntype: duckdb.sql\n@bruin */\nCREATE TEMP TABLE staged AS SELECT id, amount * 0.20 AS tax FROM raw_orders;\nCREATE OR REPLACE TABLE orders AS SELECT id, tax FROM staged;\nCREATE OR REPLACE TABLE load_log AS SELECT COUNT(*) AS n FROM staged;"
	const wide = "/* @bruin\nname: wide\ntype: duckdb.sql\nmaterialization: {type: table}\n@bruin */\nSELECT * FROM raw_orders"
	f.query(t, "CREATE TABLE raw_orders AS SELECT 1 AS id, 10 AS amount")
	f.asset(t, "load", load)
	f.asset(t, "wide", wide)
	f.asset(t, "report", "/* @bruin\nname: report\ntype: duckdb.sql\nmaterialization: {type: table}\n@bruin */\nSELECT SUM(tax) AS total, COUNT(*) AS n FROM orders")
	git("add", "pipeline")
	git("commit", "-q", "-m", "base")

	require.Contains(t, prove(f.pipeline), "No asset changed.")

	f.asset(t, "load", strings.Replace(load, "0.20", "0.25", 1))
	out := prove(f.pipeline)
	require.Contains(t, out, "orders: only these columns change: tax")
	require.Contains(t, out, "load_log: same result")
	require.Contains(t, out, "report: total; reads orders")

	// Only the database can tell that these are all the columns.
	f.asset(t, "load", load)
	f.asset(t, "wide", strings.Replace(wide, "SELECT *", "SELECT id, amount", 1))
	verdict := func(args ...string) string {
		t.Helper()
		var report struct {
			Assets []struct {
				Name    string `json:"name"`
				Verdict string `json:"verdict"`
			} `json:"assets"`
		}
		require.NoError(t, json.Unmarshal([]byte(prove(append(args, "--output", "json", f.pipeline)...)), &report))
		require.Len(t, report.Assets, 1)
		require.Equal(t, "wide", report.Assets[0].Name)
		return report.Assets[0].Verdict
	}
	require.NotEqual(t, "equivalent", verdict())
	require.Equal(t, "equivalent", verdict("--read-schema", "--config-file", f.config))

	bad := f.command(t.Context(), "prove", "--base", "no-such-branch", f.pipeline)
	require.Error(t, bad.Run())
}
