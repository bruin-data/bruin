package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	path2 "path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/autocreate"
	"github.com/bruin-data/bruin/pkg/backfill"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/claudecode"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/databricks"
	dataprocserverless "github.com/bruin-data/bruin/pkg/dataproc_serverless"
	"github.com/bruin-data/bruin/pkg/date"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/dremio"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/emr_serverless"
	"github.com/bruin-data/bruin/pkg/executor"
	fabric "github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/failurereport"
	"github.com/bruin-data/bruin/pkg/gcs"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/inference"
	"github.com/bruin-data/bruin/pkg/ingestr"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/lint"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/python"
	"github.com/bruin-data/bruin/pkg/query"
	qs "github.com/bruin-data/bruin/pkg/quicksight"
	"github.com/bruin-data/bruin/pkg/r"
	"github.com/bruin-data/bruin/pkg/redshift"
	"github.com/bruin-data/bruin/pkg/s3"
	"github.com/bruin-data/bruin/pkg/sail"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/bruin-data/bruin/pkg/synapse"
	"github.com/bruin-data/bruin/pkg/tableau"
	"github.com/bruin-data/bruin/pkg/telemetry"
	"github.com/bruin-data/bruin/pkg/trino"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/fatih/color"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
	"github.com/xlab/treeprint"
	"go.uber.org/zap"
	"golang.org/x/term"
)

const LogsFolder = "logs"

var pythonCacheGitignorePatterns = []string{
	"__pycache__/",
	"*.py[cod]",
}

var errUsePipDeprecated = errors.New("flag --use-pip is no longer supported: Bruin now always runs Python assets with uv")

type PipelineInfo struct {
	Pipeline               *pipeline.Pipeline
	RunningForAnAsset      bool
	RunDownstreamTasks     bool
	StandalonePythonScript bool
	ValidateOnlyAssetLevel bool
}

type ExecutionSummary struct {
	TotalTasks      int
	SuccessfulTasks int
	FailedTasks     int
	SkippedTasks    int
	NotStartedTasks int // tasks still Pending/Queued at the time of report (run aborted)

	Assets       TaskTypeStats
	ColumnChecks TaskTypeStats
	CustomChecks TaskTypeStats
	MetadataPush TaskTypeStats

	// Cancelled indicates the run finished with at least one task that never
	// reached a terminal state (e.g. user aborted with Ctrl+C). The summary
	// reflects whatever state was observed before the abort.
	Cancelled bool

	Duration time.Duration
}

type TaskTypeStats struct {
	Total             int
	Succeeded         int
	Failed            int // Failed in main execution
	FailedDueToChecks int // Failed only due to checks (main execution succeeded)
	Skipped           int
	NotStarted        int // task did not complete (run was aborted)
}

func (s TaskTypeStats) HasAny() bool {
	return s.Total > 0
}

func (s TaskTypeStats) SuccessRate() float64 {
	if s.Total == 0 {
		return 0
	}
	return float64(s.Succeeded) / float64(s.Total) * 100
}

func printExecutionTable(results []*scheduler.TaskExecutionResult, s *scheduler.Scheduler) {
	// Group results by asset
	assetResults := make(map[string]map[string]*scheduler.TaskExecutionResult)
	assetOrder := make([]string, 0)

	for _, result := range results {
		assetName := result.Instance.GetAsset().Name
		if _, exists := assetResults[assetName]; !exists {
			assetResults[assetName] = make(map[string]*scheduler.TaskExecutionResult)
			assetOrder = append(assetOrder, assetName)
		}

		switch instance := result.Instance.(type) {
		case *scheduler.AssetInstance:
			assetResults[assetName]["main"] = result
		case *scheduler.ColumnCheckInstance:
			key := fmt.Sprintf("column:%s:%s", instance.Column.Name, instance.Check.Name)
			assetResults[assetName][key] = result
		case *scheduler.CustomCheckInstance:
			key := "custom:" + instance.Check.Name
			assetResults[assetName][key] = result
		}
	}

	// Only add upstream failed assets (skip the "skipped" ones entirely)
	upstreamFailedTasks := s.GetTaskInstancesByStatus(scheduler.UpstreamFailed)

	for _, task := range upstreamFailedTasks {
		assetName := task.GetAsset().Name
		if _, exists := assetResults[assetName]; !exists {
			assetResults[assetName] = make(map[string]*scheduler.TaskExecutionResult)
			assetOrder = append(assetOrder, assetName)
		}

		// Create a fake result for upstream failed task
		upstreamFailedResult := &scheduler.TaskExecutionResult{
			Instance: task,
			Error:    nil, // We'll use nil to indicate upstream failed
		}

		switch instance := task.(type) {
		case *scheduler.AssetInstance:
			assetResults[assetName]["main"] = upstreamFailedResult
		case *scheduler.ColumnCheckInstance:
			key := fmt.Sprintf("column:%s:%s", instance.Column.Name, instance.Check.Name)
			assetResults[assetName][key] = upstreamFailedResult
		case *scheduler.CustomCheckInstance:
			key := "custom:" + instance.Check.Name
			assetResults[assetName][key] = upstreamFailedResult
		}
	}

	if len(assetOrder) == 0 {
		return
	}

	fmt.Println("\n" + strings.Repeat("=", 50) + "\n")

	for _, assetName := range assetOrder {
		results := assetResults[assetName]
		mainResult := results["main"]

		// Asset name with status
		var assetStatus string
		var assetColor *color.Color

		if mainResult == nil { // nolint:gocritic
			// Asset not executed
			assetStatus = "SKIP"
			assetColor = color.New(color.Faint)
		} else if mainResult.Error == nil {
			// Check if this is upstream failed
			_, isUpstreamFailed := find(upstreamFailedTasks, mainResult.Instance)

			switch {
			case isUpstreamFailed:
				assetStatus = "UPSTREAM FAILED"
				assetColor = color.New(color.FgYellow)
			case hasFailedCheck(results):
				// Matches the summary, which counts the asset as failed due to checks.
				assetStatus = "FAIL"
				assetColor = color.New(color.FgRed)
			default:
				assetStatus = "PASS"
				assetColor = color.New(color.FgGreen)
			}
		} else {
			assetStatus = "FAIL"
			assetColor = color.New(color.FgRed)
		}

		fmt.Printf("%s %s ", assetColor.Sprint(assetStatus), assetName)

		// Print dots for quality checks
		checkCount := 0
		for key, result := range results {
			if key == "main" {
				continue
			}

			checkCount++
			if result == nil { // nolint:gocritic
				fmt.Print(faint("."))
			} else if result.Error == nil {
				// Check if upstream failed
				_, isUpstreamFailed := find(upstreamFailedTasks, result.Instance)

				if isUpstreamFailed {
					fmt.Print(color.New(color.FgYellow).Sprint("U"))
				} else {
					fmt.Print(color.New(color.FgGreen).Sprint("."))
				}
			} else {
				fmt.Print(color.New(color.FgRed).Sprint("F"))
			}
		}

		fmt.Println()
	}
}

func hasFailedCheck(results map[string]*scheduler.TaskExecutionResult) bool {
	for key, result := range results {
		if key != "main" && result != nil && result.Error != nil {
			return true
		}
	}
	return false
}

func find(slice []scheduler.TaskInstance, item scheduler.TaskInstance) (int, bool) { // nolint:unparam
	for i, v := range slice {
		if v == item {
			return i, true
		}
	}
	return -1, false
}

func printExecutionSummary(results []*scheduler.TaskExecutionResult, s *scheduler.Scheduler, duration time.Duration, _ int) {
	summary := analyzeResults(results, s)
	summary.Duration = duration

	// Print execution table first
	printExecutionTable(results, s)

	// Determine overall status
	hasFailures := summary.FailedTasks > 0

	// Header with status and task count
	switch {
	case summary.Cancelled:
		summaryPrinter.Printf("\n\nbruin run %s after %s\n\n",
			color.New(color.FgYellow).Sprint("aborted"),
			duration.Truncate(time.Millisecond).String())
	case hasFailures:
		summaryPrinter.Printf("\n\nbruin run completed with %s in %s\n\n",
			color.New(color.FgRed).Sprint("failures"),
			duration.Truncate(time.Millisecond).String())
	default:
		summaryPrinter.Printf("\n\nbruin run completed %s in %s\n\n",
			color.New(color.FgGreen).Sprint("successfully"),
			duration.Truncate(time.Millisecond).String())
	}

	// Assets executed (only actual assets, not including quality checks)
	if summary.Assets.HasAny() {
		if summary.Assets.Failed > 0 || summary.Assets.FailedDueToChecks > 0 || summary.Assets.Skipped > 0 || summary.Assets.NotStarted > 0 {
			summaryPrinter.Printf(" %s Assets executed      %s\n",
				color.New(color.FgRed).Sprint("✗"),
				formatCountWithSkipped(summary.Assets.Total, summary.Assets.Failed, summary.Assets.FailedDueToChecks, summary.Assets.Skipped, summary.Assets.NotStarted))
		} else {
			summaryPrinter.Printf(" %s Assets executed      %s\n",
				color.New(color.FgGreen).Sprint("✓"),
				color.New(color.FgGreen).Sprintf("%d succeeded", summary.Assets.Succeeded))
		}
	}

	// Quality checks
	totalChecks := summary.ColumnChecks.Total + summary.CustomChecks.Total
	totalCheckFailures := summary.ColumnChecks.Failed + summary.CustomChecks.Failed
	totalCheckSkipped := summary.ColumnChecks.Skipped + summary.CustomChecks.Skipped
	totalCheckNotStarted := summary.ColumnChecks.NotStarted + summary.CustomChecks.NotStarted
	if totalChecks > 0 {
		if totalCheckFailures > 0 || totalCheckSkipped > 0 || totalCheckNotStarted > 0 {
			summaryPrinter.Printf(" %s Quality checks       %s\n",
				color.New(color.FgRed).Sprint("✗"),
				formatCountWithSkipped(totalChecks, totalCheckFailures, 0, totalCheckSkipped, totalCheckNotStarted))
		} else {
			summaryPrinter.Printf(" %s Quality checks       %s\n",
				color.New(color.FgGreen).Sprint("✓"),
				color.New(color.FgGreen).Sprintf("%d succeeded", summary.ColumnChecks.Succeeded+summary.CustomChecks.Succeeded))
		}
	}

	// Metadata push
	if summary.MetadataPush.HasAny() {
		if summary.MetadataPush.Failed > 0 || summary.MetadataPush.Skipped > 0 || summary.MetadataPush.NotStarted > 0 {
			summaryPrinter.Printf(" %s Metadata pushed      %s\n",
				color.New(color.FgRed).Sprint("✗"),
				formatCountWithSkipped(summary.MetadataPush.Total, summary.MetadataPush.Failed, 0, summary.MetadataPush.Skipped, summary.MetadataPush.NotStarted))
		} else {
			summaryPrinter.Printf(" %s Metadata pushed      %d\n",
				color.New(color.FgGreen).Sprint("✓"), summary.MetadataPush.Succeeded)
		}
	}
}

func formatCountWithSkipped(total, failed, failedDueToChecks, skipped, notStarted int) string {
	succeeded := total - failed - failedDueToChecks - skipped - notStarted

	var parts []string
	if failed > 0 {
		parts = append(parts, color.New(color.FgRed).Sprintf("%d failed", failed))
	}
	if failedDueToChecks > 0 {
		parts = append(parts, color.New(color.FgYellow).Sprintf("%d failed due to checks", failedDueToChecks))
	}
	if succeeded > 0 {
		parts = append(parts, color.New(color.FgGreen).Sprintf("%d succeeded", succeeded))
	}
	if skipped > 0 {
		parts = append(parts, color.New(color.Faint).Sprintf("%d skipped", skipped))
	}
	if notStarted > 0 {
		parts = append(parts, color.New(color.FgYellow).Sprintf("%d not started", notStarted))
	}

	if len(parts) == 0 {
		return "0"
	}
	if len(parts) == 1 && failed == 0 && failedDueToChecks == 0 && skipped == 0 && notStarted == 0 {
		return strconv.Itoa(succeeded)
	}

	return strings.Join(parts, " / ")
}

func analyzeResults(results []*scheduler.TaskExecutionResult, s *scheduler.Scheduler) ExecutionSummary {
	summary := ExecutionSummary{}

	// Track asset status by asset name
	assetMainStatus := make(map[string]bool)       // true if main execution succeeded
	assetHasCheckFailures := make(map[string]bool) // true if any check failed
	assetNames := make(map[string]bool)            // all assets seen

	// Count all tasks by type and status
	for _, result := range results {
		summary.TotalTasks++

		// Determine if task succeeded
		succeeded := result.Error == nil
		if succeeded {
			summary.SuccessfulTasks++
		} else {
			summary.FailedTasks++
		}

		// Categorize by task type
		switch instance := result.Instance.(type) {
		case *scheduler.AssetInstance:
			assetName := instance.GetAsset().Name
			assetNames[assetName] = true
			assetMainStatus[assetName] = succeeded

		case *scheduler.ColumnCheckInstance:
			assetName := instance.GetAsset().Name
			assetNames[assetName] = true
			if !succeeded {
				assetHasCheckFailures[assetName] = true
			}
			summary.ColumnChecks.Total++
			if succeeded {
				summary.ColumnChecks.Succeeded++
			} else {
				summary.ColumnChecks.Failed++
			}
		case *scheduler.CustomCheckInstance:
			assetName := instance.GetAsset().Name
			assetNames[assetName] = true
			if !succeeded {
				assetHasCheckFailures[assetName] = true
			}
			summary.CustomChecks.Total++
			if succeeded {
				summary.CustomChecks.Succeeded++
			} else {
				summary.CustomChecks.Failed++
			}
		case *scheduler.MetadataPushInstance:
			summary.MetadataPush.Total++
			switch {
			case instance.GetStatus() == scheduler.Skipped:
				summary.MetadataPush.Skipped++
			case succeeded:
				summary.MetadataPush.Succeeded++
			default:
				summary.MetadataPush.Failed++
			}
		}
	}

	// Analyze asset-level results
	for assetName := range assetNames {
		mainSucceeded, mainSeen := assetMainStatus[assetName]
		if !mainSeen {
			continue
		}

		summary.Assets.Total++
		hasCheckFailures := assetHasCheckFailures[assetName]

		if mainSucceeded && !hasCheckFailures { // nolint:gocritic
			summary.Assets.Succeeded++
		} else if !mainSucceeded {
			summary.Assets.Failed++ // Failed in main execution
		} else if mainSucceeded && hasCheckFailures {
			summary.Assets.FailedDueToChecks++ // Main succeeded but checks failed
		}
	}

	// Don't count truly skipped tasks (those filtered out) in the summary

	// Count upstream failed tasks (they should be shown as skipped in summary)
	upstreamFailedTasks := s.GetTaskInstancesByStatus(scheduler.UpstreamFailed)
	upstreamFailedAssets := make(map[string]bool)
	for _, t := range upstreamFailedTasks {
		summary.SkippedTasks++

		assetName := t.GetAsset().Name
		if !upstreamFailedAssets[assetName] {
			upstreamFailedAssets[assetName] = true
			// Only add to asset counts if this asset wasn't already counted
			// from the executed results. An asset whose main task failed will
			// have its checks marked UpstreamFailed, but the asset itself was
			// already counted as failed above — don't double-count it as skipped.
			if !assetNames[assetName] {
				summary.Assets.Total++
				summary.Assets.Skipped++
			}
		}

		// Also count individual check tasks as skipped
		switch t.(type) {
		case *scheduler.ColumnCheckInstance:
			summary.ColumnChecks.Total++
			summary.ColumnChecks.Skipped++
		case *scheduler.CustomCheckInstance:
			summary.CustomChecks.Total++
			summary.CustomChecks.Skipped++
		case *scheduler.MetadataPushInstance:
			summary.MetadataPush.Total++
			summary.MetadataPush.Skipped++
		}
	}

	// Update total tasks to include skipped ones
	summary.TotalTasks += summary.SkippedTasks

	// Track instances that already appear in `results` so we don't also
	// count them as not-started below. In production these instances would
	// have their scheduler status updated to Succeeded/Failed by Tick, but
	// callers that bypass Tick (e.g. unit tests, or callers that synthesize
	// results) can leave the status untouched.
	seenInResults := make(map[scheduler.TaskInstance]struct{}, len(results))
	for _, r := range results {
		seenInResults[r.Instance] = struct{}{}
	}

	// Count tasks that never reached a terminal state — the run was aborted
	// (e.g. SIGINT) before they finished. Treat Pending and Queued the same
	// way: from the user's perspective neither produced a result.
	notStartedByAsset := make(map[string]bool)
	for _, inst := range s.GetTaskInstances() {
		if _, seen := seenInResults[inst]; seen {
			continue
		}
		st := inst.GetStatus()
		if st != scheduler.Pending && st != scheduler.Queued {
			continue
		}
		summary.NotStartedTasks++
		summary.Cancelled = true

		assetName := inst.GetAsset().Name
		switch inst.(type) {
		case *scheduler.ColumnCheckInstance:
			summary.ColumnChecks.Total++
			summary.ColumnChecks.NotStarted++
		case *scheduler.CustomCheckInstance:
			summary.CustomChecks.Total++
			summary.CustomChecks.NotStarted++
		case *scheduler.MetadataPushInstance:
			summary.MetadataPush.Total++
			summary.MetadataPush.NotStarted++
		case *scheduler.AssetInstance:
			// Avoid double-counting an asset that already appears via
			// completed results, upstream-failed, or another not-started
			// instance for the same asset.
			if assetNames[assetName] || upstreamFailedAssets[assetName] || notStartedByAsset[assetName] {
				continue
			}
			notStartedByAsset[assetName] = true
			summary.Assets.Total++
			summary.Assets.NotStarted++
		}
	}

	summary.TotalTasks += summary.NotStartedTasks

	return summary
}

var (
	yesterday            = date.StartOfYesterdayUTC(time.Now())
	defaultStartDate     = time.Date(yesterday.Year(), yesterday.Month(), yesterday.Day(), 0, 0, 0, 0, time.UTC)
	defaultEndDate       = time.Date(yesterday.Year(), yesterday.Month(), yesterday.Day(), 23, 59, 59, 0, time.UTC)
	defaultExecutionDate = time.Now().UTC()

	startDateFlag = &cli.StringFlag{
		Name:        "start-date",
		Usage:       "the start date of the range the pipeline will run for in YYYY-MM-DD, YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.ffffff format",
		DefaultText: "beginning of the previous UTC day, e.g. " + defaultStartDate.Format("2006-01-02 15:04:05.000000"),
		Value:       defaultStartDate.Format("2006-01-02 15:04:05.000000"),
		Sources:     cli.EnvVars("BRUIN_START_DATE"),
	}
	endDateFlag = &cli.StringFlag{
		Name:        "end-date",
		Usage:       "the end date of the range the pipeline will run for in YYYY-MM-DD, YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.ffffff format",
		DefaultText: "end of the previous UTC day, e.g. " + defaultEndDate.Format("2006-01-02 15:04:05") + ".999999",
		Value:       defaultEndDate.Format("2006-01-02 15:04:05") + ".999999",
		Sources:     cli.EnvVars("BRUIN_END_DATE"),
	}
)

func setApplyIntervalModifiers(c *cli.Command) bool {
	fullRefresh := c.Bool("full-refresh")
	applyIntervalModifiers := c.Bool("apply-interval-modifiers")

	if fullRefresh && applyIntervalModifiers {
		warningPrinter.Println("Warning: --apply-interval-modifiers flag is ignored when --full-refresh is enabled.")
		return false
	}

	return applyIntervalModifiers
}

func disableColorIfRequested(noColor bool) {
	if noColor {
		color.NoColor = true
	}
}

func validateStreamingRun(c *cli.Command, asset *pipeline.Asset, runningForAsset bool) error {
	if !runningForAsset || c.Args().Len() != 1 || asset == nil {
		return errors.New("--stream requires a single streaming asset, e.g. bruin run --stream path/to/asset.yml")
	}
	if !ingestr.IsStreamingAsset(asset) {
		return fmt.Errorf("asset %q is not a streaming asset; --stream requires an ingestr CDC asset with cdc_mode: stream (or a message-broker source with stream: true)", asset.Name)
	}
	for _, incompatible := range []string{"downstream", "continue", "modified", "interactive"} {
		if c.Bool(incompatible) {
			return fmt.Errorf("--stream cannot be combined with --%s", incompatible)
		}
	}
	for _, incompatible := range []string{"selector", "sensor-mode"} {
		if c.String(incompatible) != "" {
			return fmt.Errorf("--stream cannot be combined with --%s", incompatible)
		}
	}
	if c.String("refresh-id") != "" && !asset.FullRefreshEnabled(c.Bool("full-refresh")) {
		return errors.New("--refresh-id requires full refresh to be enabled")
	}
	return nil
}

func Run(isDebug *bool) *cli.Command {
	return &cli.Command{
		Name:      "run",
		Usage:     "run a Bruin pipeline",
		ArgsUsage: "[path to the task file]",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "downstream",
				Usage: "pass this flag if you'd like to run all the downstream tasks as well",
			},
			&cli.IntFlag{
				Name:  "workers",
				Usage: "number of workers to run the tasks in parallel",
				Value: 16,
			},
			startDateFlag,
			endDateFlag,
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the environment to use",
			},
			&cli.BoolFlag{
				Name:  "push-metadata",
				Usage: "push the metadata to the destination database if supports, currently supported: BigQuery",
			},
			&cli.BoolFlag{
				Name:    "force",
				Aliases: []string{"f"},
				Usage:   "force the validation even if the environment is a production environment",
			},
			&cli.BoolFlag{
				Name:  "no-log-file",
				Usage: "do not create a log file for this run",
			},
			&cli.StringFlag{
				Name:        "sensor-mode",
				DefaultText: "'once' (default), 'skip', 'wait'",
				Usage:       "Set sensor mode: 'skip' to bypass, 'once' to run once, or 'wait' to loop until expected result",
			},
			&cli.BoolFlag{
				Name:    "full-refresh",
				Aliases: []string{"r"},
				Usage:   "rebuild destination data before running; streaming CDC assets refresh once, then continue streaming",
				Sources: cli.EnvVars("BRUIN_FULL_REFRESH"),
			},
			&cli.StringFlag{
				Name:  "refresh-id",
				Usage: "stable request ID for a streaming full refresh; reuse it when retrying the same refresh",
			},
			&cli.BoolFlag{
				Name:        "apply-interval-modifiers",
				Usage:       "apply interval modifiers",
				DefaultText: "false",
			},
			&cli.BoolFlag{
				Name:  "continue",
				Usage: "use continue to run the pipeline from the last failed asset",
			},
			&cli.StringFlag{
				Name:  "selector",
				Usage: "select assets using dbt-style selector syntax, including tag:, path:, file:, fqn:, +, n+, @, space unions, and comma intersections",
			},
			&cli.StringFlag{
				Name:    "tag",
				Aliases: []string{"t"},
				Usage:   "pick the assets with the given tag",
			},
			&cli.StringFlag{
				Name:  "single-check",
				Usage: "runs a single column or custom check by ID",
			},
			&cli.StringSliceFlag{
				Name:    "exclude-tag",
				Aliases: []string{"x"},
				Usage:   "exclude assets with the given tag. Can be used multiple times",
			},
			&cli.StringSliceFlag{
				Name:        "only",
				DefaultText: "'main', 'checks', 'push-metadata'",
				Usage:       "limit the types of tasks to run. By default it will run main and checks, while push-metadata is optional if defined in the pipeline definition",
			},
			&cli.BoolFlag{
				Name:  "modified",
				Usage: "run only assets whose files have been modified compared to the default branch",
			},
			&cli.BoolFlag{
				Name:  "exp-use-winget-for-uv",
				Usage: "use powershell to manage and install uv on windows, on non-windows systems this has no effect.",
			},
			&cli.BoolFlag{
				Name:   "use-pip",
				Usage:  "deprecated compatibility flag; passing this flag returns an explicit deprecation error",
				Hidden: true,
			},
			&cli.BoolFlag{
				Name:   "use-gong",
				Usage:  "deprecated no-op flag; gong is now bundled with ingestr and selected per-asset",
				Hidden: true,
			},
			&cli.StringFlag{
				Name:  "debug-ingestr-src",
				Usage: "Use ingestr from the given path instead of the builtin version.",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.BoolFlag{
				Name:  "no-validation",
				Usage: "skip validation for this run.",
			},
			&cli.BoolFlag{
				Name:  "no-timestamp",
				Usage: "skip logging timestamps for this run.",
			},
			&cli.BoolFlag{
				Name:  "no-color",
				Usage: "plain log output for this run.",
			},
			&cli.BoolFlag{
				Name:  "verbose",
				Usage: "print verbose output including SQL queries",
			},
			&cli.BoolFlag{
				Name:  "mask-credentials",
				Value: true,
				Usage: "mask credential values in logs; set --mask-credentials=false to disable",
			},
			&cli.BoolFlag{
				Name:   "minimal-logs",
				Usage:  "skip initial pipeline analysis logs for this run",
				Hidden: true,
			},
			&cli.BoolFlag{
				Name:    "interactive",
				Aliases: []string{"i"},
				Usage:   "use an interactive TUI that shows live progress of asset execution",
			},
			&cli.BoolFlag{
				Name:  "stream",
				Usage: "run a single streaming CDC ingestr asset continuously until interrupted (Ctrl+C); the target must be one streaming asset",
			},
			&cli.StringSliceFlag{
				Name:    "var",
				Usage:   "override pipeline variables with custom values",
				Sources: cli.EnvVars("BRUIN_VARS"),
			},
			&cli.StringFlag{
				Name:  "variant",
				Usage: "name of the variant to materialize for a variant pipeline",
			},
			&cli.StringFlag{
				Name:   "python-image",
				Usage:  "run the Python assets on this image instead of their own, e.g. python:3.12",
				Hidden: true,
			},
			&cli.StringFlag{
				Name:   "connection-override",
				Usage:  "run the asset, and its checks, on this connection instead of its own",
				Hidden: true,
			},
			&cli.IntFlag{
				Name:  "timeout",
				Usage: "timeout for the entire pipeline run in seconds",
				Value: 604800, // 7 days default
			},
			&cli.StringFlag{
				Name:    "query-annotations",
				Sources: cli.EnvVars("BRUIN_QUERY_ANNOTATIONS"),
				Usage:   fmt.Sprintf("JSON string containing annotations to be attached to queries for tracking purposes. Use '%s' to only include default annotations.", ansisql.DefaultQueryAnnotations),
			},
			&cli.StringFlag{
				Name:  "backfill-id",
				Usage: "tag this run as part of a backfill group; written to the run log so related runs can be grouped.",
			},
			&cli.IntFlag{
				Name:  "backfill-total",
				Usage: "total number of chunks in this backfill; written to the run log so progress can be reported. Informational only.",
			},
			outputFlag(),
		},
		DisableSliceFlagSeparator: true,
		Action: func(ctx context.Context, c *cli.Command) (runErr error) {
			defer RecoverFromPanic()
			// With -o json, logs go to stderr and stdout gets only the run state file.
			var stateFile string
			if c.String("output") == "json" {
				stdout, colorOut := os.Stdout, color.Output
				os.Stdout, color.Output = os.Stderr, os.Stderr
				defer func() {
					os.Stdout, color.Output = stdout, colorOut
					r := recover()
					printRunResultJSON(stateFile, runErr, r != nil)
					if r != nil {
						panic(r) // RecoverFromPanic logs it and exits
					}
				}()
			}
			childState := os.Getenv(backfillChildStateEnv)
			childGeneration := os.Getenv(backfillChildGenerationEnv)
			childTimezone := os.Getenv(backfillTimezoneEnv)
			childConfigured := childState != "" || childGeneration != "" || childTimezone != ""
			if childConfigured && (childState == "" || childGeneration == "" || childTimezone == "") {
				return errors.New("incomplete backfill child lease configuration")
			}
			if childState != "" {
				lease, err := backfill.AcquireChildLease(childState, childGeneration)
				if err != nil {
					return err
				}
				defer lease.Close()
			}
			noColor := c.Bool("no-color")
			disableColorIfRequested(noColor)

			logger := makeLogger(*isDebug)
			if c.IsSet("use-pip") {
				return cli.Exit(errUsePipDeprecated, 1)
			}
			fullRefresh := c.Bool("full-refresh")
			if c.String("refresh-id") != "" && !c.Bool("stream") {
				return errors.New("--refresh-id requires --stream and full refresh")
			}
			applyIntervalModifiers := setApplyIntervalModifiers(c)

			runConfig := &scheduler.RunConfig{
				Downstream:             c.Bool("downstream"),
				StartDate:              c.String("start-date"),
				EndDate:                c.String("end-date"),
				ExecutionDate:          defaultExecutionDate,
				Workers:                c.Int("workers"),
				Environment:            c.String("environment"),
				Force:                  c.Bool("force"),
				PushMetadata:           c.Bool("push-metadata"),
				NoLogFile:              c.Bool("no-log-file"),
				FullRefresh:            fullRefresh,
				Selector:               c.String("selector"),
				Tag:                    c.String("tag"),
				ExcludeTags:            c.StringSlice("exclude-tag"),
				Only:                   c.StringSlice("only"),
				Output:                 c.String("output"),
				ExpUseWingetForUv:      c.Bool("exp-use-winget-for-uv"),
				ConfigFilePath:         c.String("config-file"),
				SensorMode:             c.String("sensor-mode"),
				ApplyIntervalModifiers: applyIntervalModifiers,
				Annotations:            c.String("query-annotations"),
				VariableOverrides:      c.StringSlice("var"),
			}

			var startDate, endDate time.Time

			var err error
			startDate, endDate, inputPath, err := ValidateRunConfig(runConfig, c.Args().Get(0), logger)
			if err != nil {
				return err
			}
			var childLocation *time.Location
			if childTimezone != "" {
				childLocation, err = time.LoadLocation(childTimezone)
				if err != nil {
					return fmt.Errorf("invalid backfill timezone %q: %w", childTimezone, err)
				}
				startDate, endDate = startDate.In(childLocation), endDate.In(childLocation)
			}
			repoRoot, err := git.FindRepoFromPath(inputPath)
			if err != nil {
				errorPrinter.Printf("Failed to find the git repository root: %v\n", err)
				return cli.Exit("", 1)
			}

			configFilePath := runConfig.ConfigFilePath
			if configFilePath == "" {
				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}
			cm, err := loadConfig(afero.NewOsFs(), configFilePath, runConfig.ConfigFilePath != "")
			if err != nil {
				errorPrinter.Printf("Failed to load the config file at '%s': %v\n", configFilePath, err)
				return cli.Exit("", 1)
			}
			err = switchEnvironment(runConfig.Environment, runConfig.Force, cm, os.Stdin, runConfig.Only)
			if err != nil {
				return err
			}
			addEnvironmentRefreshRestriction(DefaultPipelineBuilder, cm.SelectedEnvironment)
			if prefix := cm.SelectedEnvironment.SchemaPrefix; prefix != "" {
				// Quality checks and upstream references must use the physical names during a run.
				DefaultPipelineBuilder.AddAssetMutator(func(_ context.Context, asset *pipeline.Asset, _ *pipeline.Pipeline) (*pipeline.Asset, error) {
					asset.PrefixSchema(prefix)
					asset.PrefixUpstreams(prefix)
					return asset, nil
				})
			}

			variantName := c.String("variant")
			if len(runConfig.VariableOverrides) > 0 || c.Bool("continue") {
				// The preview uses the invocation's variables. On --continue,
				// the full load below uses the saved run configuration.
				DefaultPipelineBuilder.AddPipelineMutator(func(ctx context.Context, p *pipeline.Pipeline) (*pipeline.Pipeline, error) {
					return variableOverridesMutator(runConfig.VariableOverrides)(ctx, p)
				})
			}
			if pythonImage := c.String("python-image"); pythonImage != "" {
				mutator, err := pythonImageMutator(pythonImage)
				if err != nil {
					printError(err, c.String("output"), "Invalid --python-image")
					return cli.Exit("", 1)
				}
				DefaultPipelineBuilder.AddAssetMutator(mutator)
			}
			variantOpts := []pipeline.CreatePipelineOption{}
			if variantName != "" {
				variantOpts = append(variantOpts, pipeline.WithVariant(variantName))
			}

			runID := NewRunID()
			backfillID := c.String("backfill-id")
			backfillTotal := c.Int("backfill-total")
			// The backfill id becomes part of the run id, which doubles as the
			// run-log filename, so reject path separators to prevent writing the
			// state file outside the logs directory via traversal.
			if err := validateBackfillID(backfillID); err != nil {
				errorPrinter.Println(err.Error())
				return cli.Exit("", 1)
			}
			// For a backfill chunk, derive a unique, backfill-scoped run id from
			// the backfill id and this chunk's start date (mirrors Bruin Cloud).
			// An explicit BRUIN_RUN_ID still takes precedence.
			if backfillID != "" && os.Getenv("BRUIN_RUN_ID") == "" {
				runID = BackfillRunID(backfillID, startDate)
			}
			runCtx := context.WithValue(ctx, pipeline.RunConfigFullRefresh, runConfig.FullRefresh)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigRefreshID, c.String("refresh-id"))
			runCtx = context.WithValue(runCtx, pipeline.RunConfigStartDate, startDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, endDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, runConfig.ExecutionDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigApplyIntervalModifiers, applyIntervalModifiers)
			runCtx = context.WithValue(runCtx, executor.KeyIsDebug, isDebug)
			runCtx = context.WithValue(runCtx, executor.KeyVerbose, c.Bool("verbose"))
			runCtx = context.WithValue(runCtx, python.CtxUseWingetForUv, runConfig.ExpUseWingetForUv) //nolint:staticcheck
			runCtx = context.WithValue(runCtx, python.LocalIngestr, c.String("debug-ingestr-src"))
			runCtx = context.WithValue(runCtx, config.EnvironmentContextKey, cm.SelectedEnvironment)
			runCtx = context.WithValue(runCtx, config.EnvironmentNameContextKey, cm.SelectedEnvironmentName)
			runCtx = context.WithValue(runCtx, config.ConfigFilePathContextKey, configFilePath)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigRunID, runID)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigQueryAnnotations, runConfig.Annotations)

			// Preview load uses WithOnlyPipeline so we can introspect the
			// pipeline.yml metadata (notably .Variants) before requiring the user
			// to pick one. The full load below passes WithVariant so the builder
			// materializes the right one.
			preview, err := GetPipeline(runCtx, inputPath, runConfig, logger, pipeline.WithOnlyPipeline())
			if err != nil {
				return err
			}

			if variantName == "" && len(preview.Pipeline.Variants) > 0 {
				printError(fmt.Errorf("pipeline %q declares variants %v; --variant is required", preview.Pipeline.Name, preview.Pipeline.Variants.Names()), c.String("output"), "Variant required")
				return cli.Exit("", 1)
			}
			if variantName != "" {
				if len(preview.Pipeline.Variants) == 0 {
					printError(fmt.Errorf("pipeline %q does not declare any variants but --variant=%q was provided", preview.Pipeline.Name, variantName), c.String("output"), "Variant not supported")
					return cli.Exit("", 1)
				}
				// --var may co-exist with --variant. When both target the same
				// variable, the variant's value wins (see variableOverridesMutator).
				// Materialize the preview pipeline too, so downstream code that
				// reads preview.Pipeline.Name (e.g. the state path) sees the
				// rendered name.
				if err := preview.Pipeline.MaterializeVariant(variantName, jinja.VariantRendererFactory); err != nil {
					printError(err, c.String("output"), "Failed to materialize variant")
					return cli.Exit("", 1)
				}
			}

			var task *pipeline.Asset
			if preview.RunningForAnAsset && c.Args().Len() == 1 {
				if preview.StandalonePythonScript {
					task = firstPipelineAsset(preview.Pipeline)
				} else {
					task, err = DefaultPipelineBuilder.CreateAssetFromFile(inputPath, preview.Pipeline)
					if err != nil {
						errorPrinter.Printf("Failed to build asset: %v\n", err)
						return cli.Exit("", 1)
					}
					task, err = DefaultPipelineBuilder.MutateAsset(runCtx, task, preview.Pipeline)
					if err != nil {
						errorPrinter.Printf("Failed to mutate asset: %v\n", err)
						return cli.Exit("", 1)
					}
					if task == nil {
						errorPrinter.Printf("Failed to create asset from file '%s'\n", inputPath)
						return cli.Exit("", 1)
					}
				}

				if preview.Pipeline.SelectedVariant != "" {
					render := jinja.VariantRendererFactory(preview.Pipeline.Variables.Value(), preview.Pipeline.SelectedVariant)
					if err := pipeline.RenderAssetTemplatedFields(task, render); err != nil {
						errorPrinter.Printf("Failed to render variant fields on asset: %v\n", err)
						return cli.Exit("", 1)
					}
				}

				if task == nil {
					errorPrinter.Printf("Failed to create asset from file '%s'\n", inputPath)
					return cli.Exit("", 1)
				}
			}

			// Streaming mode runs a single never-terminating CDC/broker asset in the
			// foreground until interrupted. Validate the invocation up front: it must
			// target exactly one streaming asset and cannot combine with flags that
			// assume a finite, multi-asset batch run.
			streamMode := c.Bool("stream")
			if streamMode {
				if err := validateStreamingRun(c, task, preview.RunningForAnAsset); err != nil {
					printError(err, c.String("output"), "Invalid --stream usage")
					return cli.Exit("", 1)
				}
				// A stream never "succeeds", so its column/custom checks and metadata
				// push would never run (or would run against a moving table). Restrict
				// the run to the main task only.
				runConfig.Only = []string{"main"}
			}

			statePath := filepath.Join(repoRoot.Path, "logs/runs", preview.Pipeline.Name)
			err = git.EnsureGivenPatternIsInGitignore(afero.NewOsFs(), repoRoot.Path, "logs/runs")
			if err != nil {
				errorPrinter.Printf("Failed to add the run state folder to .gitignore: %v\n", err)
				return cli.Exit("", 1)
			}

			// Initialize selectedAssets early (will be populated later if multiple assets are specified)
			var selectedAssets []*pipeline.Asset

			singleCheckID := c.String("single-check")
			filter := &Filter{
				IncludeTag:        runConfig.Tag,
				OnlyTaskTypes:     runConfig.Only,
				IncludeDownstream: preview.RunDownstreamTasks,
				PushMetaData:      runConfig.PushMetadata,
				SingleTask:        task,
				SelectedAssets:    selectedAssets,
				Selector:          runConfig.Selector,
				ExcludeTags:       runConfig.ExcludeTags,
				StreamMode:        streamMode,
				singleCheckID: scheduler.CheckUniqueID{
					ID:    singleCheckID,
					Asset: task,
				},
			}
			var pipelineState *scheduler.PipelineState
			if c.Bool("continue") {
				pipelineState, err = ReadState(afero.NewOsFs(), statePath, filter)
				if err != nil {
					errorPrinter.Printf("Failed to restore state: %v\n", err)
					return err
				}

				runConfig = &pipelineState.Parameters
				runConfig.Output = c.String("output")
				if runConfig.ExecutionDate.IsZero() {
					// State saved before execution timestamps were recorded.
					runConfig.ExecutionDate = defaultExecutionDate
				}
				runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, runConfig.ExecutionDate)
				if runConfig.VariableOverrides == nil {
					// Older state files omit variable overrides.
					runConfig.VariableOverrides = c.StringSlice("var")
				}

				parsedStartDate, parsedEndDate, err := ParseDate(runConfig.StartDate, runConfig.EndDate, logger)
				if err != nil {
					return cli.Exit("", 1)
				}
				startDate = parsedStartDate
				endDate = parsedEndDate
				if childLocation != nil {
					startDate, endDate = startDate.In(childLocation), endDate.In(childLocation)
				}
				runCtx = context.WithValue(runCtx, pipeline.RunConfigStartDate, startDate)
				runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, endDate)
				runCtx = context.WithValue(runCtx, pipeline.RunConfigFullRefresh, runConfig.FullRefresh)
				runCtx = context.WithValue(runCtx, pipeline.RunConfigApplyIntervalModifiers, runConfig.ApplyIntervalModifiers)
			}

			// Load macros from the pipeline's macros directory
			macroContent, err := jinja.LoadMacros(pipelineBuilderFs, preview.Pipeline.MacrosPath)
			if err != nil {
				logger.Error("Failed to load macros", "error", err)
				return cli.Exit("", 1)
			}

			renderer := jinja.NewRendererWithStartEndDatesAndMacros(&startDate, &endDate, &runConfig.ExecutionDate, preview.Pipeline.Name, runID, nil, macroContent)
			DefaultPipelineBuilder.AddAssetMutator(renderAssetParamsMutator(renderer))

			connectionOverride, err := continuedConnectionOverride(c.String("connection-override"), c.Bool("continue"), runConfig.ConnectionOverride)
			if err != nil {
				printError(err, c.String("output"), "Invalid --connection-override")
				return cli.Exit("", 1)
			}
			runConfig.ConnectionOverride = connectionOverride
			if connectionOverride != "" {
				// Only single-asset runs allow overrides. Infer the graph once
				// the selected asset has its effective destination connection.
				variantOpts = append(variantOpts, pipeline.WithoutSQLDependencyInference())
			}
			pipelineInfo, err := GetPipeline(runCtx, inputPath, runConfig, logger, variantOpts...)
			if err != nil {
				return err
			}
			applyEnvironmentRefreshRestriction(cm.SelectedEnvironment, pipelineInfo.Pipeline)
			if pipelineInfo.StandalonePythonScript {
				task = firstPipelineAsset(pipelineInfo.Pipeline)
				if task == nil {
					errorPrinter.Printf("Failed to create asset from file '%s'\n", inputPath)
					return cli.Exit("", 1)
				}
				filter.SingleTask = task
				filter.singleCheckID.Asset = task
			}
			applyEnvironmentRefreshRestrictionToAsset(cm.SelectedEnvironment, task)

			// Load assets from positional arguments
			// This allows: bruin run asset1.sql asset2.sql asset3.sql
			// Pipeline is inferred from the first asset file
			var assetPaths []string
			if c.Args().Len() > 1 && pipelineInfo.RunningForAnAsset {
				// Cannot use --single-check with multiple assets
				if singleCheckID != "" {
					errorPrinter.Printf("Cannot use --single-check flag when running multiple assets. --single-check can only be used with a single asset.\n")
					return cli.Exit("", 1)
				}
				assetPaths = c.Args().Slice()
				preview.RunningForAnAsset = false
				pipelineInfo.RunningForAnAsset = false
				task = nil
				filter.SingleTask = nil
				filter.singleCheckID = scheduler.CheckUniqueID{}
				// Clear local variable to prevent incorrect output formatting
				singleCheckID = ""
			}
			if len(assetPaths) > 0 {
				// Cannot use --single-check with multiple assets
				if singleCheckID != "" {
					errorPrinter.Printf("Cannot use --single-check flag when running multiple assets. --single-check can only be used with a single asset.\n")
					return cli.Exit("", 1)
				}
				// Get current working directory for path resolution
				cwd, err := os.Getwd()
				if err != nil {
					cwd = repoRoot.Path // Fallback to repo root
				}
				selectedAssets, err = loadAssetsFromPaths(assetPaths, pipelineInfo.Pipeline, repoRoot.Path, cwd)
				if err != nil {
					errorPrinter.Printf("Failed to load assets: %v\n", err)
					return cli.Exit("", 1)
				}

				if len(selectedAssets) == 0 {
					errorPrinter.Printf("No valid assets found from the provided paths\n")
					return cli.Exit("", 1)
				}

				// Update filter with loaded assets
				filter.SelectedAssets = selectedAssets
				// Clear local variable to prevent incorrect output formatting
				singleCheckID = ""
			}

			// Handle --modified flag: detect changed files and map to assets
			if c.Bool("modified") {
				if pipelineInfo.RunningForAnAsset {
					errorPrinter.Printf("Cannot use --modified when running a single asset file directly\n")
					return cli.Exit("", 1)
				}
				if len(filter.SelectedAssets) > 0 {
					errorPrinter.Printf("Cannot use --modified when specifying assets\n")
					return cli.Exit("", 1)
				}

				baseBranch, err := git.DefaultBranch(repoRoot.Path)
				if err != nil {
					errorPrinter.Printf("Failed to detect default branch: %v\n", err)
					return cli.Exit("", 1)
				}

				changedFiles, err := git.ChangedFilesFromBase(repoRoot.Path, baseBranch)
				if err != nil {
					errorPrinter.Printf("Failed to get changed files: %v\n", err)
					return cli.Exit("", 1)
				}

				if len(changedFiles) == 0 {
					infoPrinter.Printf("No files changed compared to '%s', nothing to run.\n", baseBranch)
					return nil
				}

				modifiedAssets := findAssetsFromChangedFiles(changedFiles, pipelineInfo.Pipeline, repoRoot.Path)
				if len(modifiedAssets) == 0 {
					infoPrinter.Printf("No assets matched the %d changed file(s) compared to '%s', nothing to run.\n", len(changedFiles), baseBranch)
					return nil
				}

				filter.ModifiedAssets = modifiedAssets
			}

			if filter.Selector != "" {
				switch {
				case preview.RunningForAnAsset:
					errorPrinter.Printf("Cannot use --selector when running a single asset file directly.\n")
					return cli.Exit("", 1)
				case len(assetPaths) > 0:
					errorPrinter.Printf("Cannot use --selector together with positional asset arguments.\n")
					return cli.Exit("", 1)
				case runConfig.Tag != "":
					errorPrinter.Printf("Cannot use --selector together with --tag. Use tag: selectors instead.\n")
					return cli.Exit("", 1)
				case runConfig.Downstream:
					errorPrinter.Printf("Cannot use --selector together with --downstream. Use +, n+, or @ in the selector instead.\n")
					return cli.Exit("", 1)
				case singleCheckID != "":
					errorPrinter.Printf("Cannot use --selector together with --single-check.\n")
					return cli.Exit("", 1)
				case c.Bool("modified"):
					errorPrinter.Printf("Cannot use --selector together with --modified.\n")
					return cli.Exit("", 1)
				}

				selectedAssets, err = pipeline.ResolveSelectorAssets(filter.Selector, pipelineInfo.Pipeline)
				if err != nil {
					errorPrinter.Printf("Failed to resolve selector: %v\n", err)
					return cli.Exit("", 1)
				}

				filter.SelectedAssets = selectedAssets
				filter.selectedBySelector = true
			}

			// Parse start date directly from CLI
			startDate, err = date.ParseTime(runConfig.StartDate)
			if err != nil {
				return err
			}

			// Parse end date directly from CLI
			endDate, err = date.ParseTime(runConfig.EndDate)
			if err != nil {
				return err
			}
			if childLocation != nil {
				startDate, endDate = startDate.In(childLocation), endDate.In(childLocation)
			}
			// Validate date range
			if err := ValidateDateRange(startDate, endDate); err != nil {
				return err
			}

			// Update renderer with the finalized start/end dates
			renderer = jinja.NewRendererWithStartEndDatesAndMacros(&startDate, &endDate, &runConfig.ExecutionDate, pipelineInfo.Pipeline.Name, runID, nil, macroContent)
			DefaultPipelineBuilder.AddAssetMutator(renderAssetParamsMutator(renderer))

			// Update context with the finalized dates
			runCtx = context.WithValue(runCtx, pipeline.RunConfigStartDate, startDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigEndDate, endDate)
			runCtx = context.WithValue(runCtx, pipeline.RunConfigExecutionDate, runConfig.ExecutionDate)

			// handle log files
			executionStartLog := "Starting execution..."
			if !c.Bool("minimal-logs") {
				infoPrinter.Printf("Analyzed the pipeline '%s' with %d assets.\n", pipelineInfo.Pipeline.Name, len(pipelineInfo.Pipeline.Assets))

				switch {
				case pipelineInfo.RunningForAnAsset:
					infoPrinter.Printf("Running only the asset '%s'\n", task.Name)
				case len(filter.ModifiedAssets) > 0:
					assetNames := make([]string, len(filter.ModifiedAssets))
					for i, asset := range filter.ModifiedAssets {
						assetNames[i] = asset.Name
					}
					msg := fmt.Sprintf("Running %d modified asset(s): %s", len(filter.ModifiedAssets), strings.Join(assetNames, ", "))
					if filter.IncludeDownstream {
						msg += " (with downstream)"
					}
					infoPrinter.Println(msg)
				case len(filter.SelectedAssets) > 0:
					assetNames := make([]string, len(filter.SelectedAssets))
					for i, asset := range filter.SelectedAssets {
						assetNames[i] = asset.Name
					}
					infoPrinter.Printf("Running selected assets: %s\n", strings.Join(assetNames, ", "))
				}
				executionStartLog = "Starting the pipeline execution..."
			}

			var connectionManager config.ConnectionAndDetailsGetter
			var errs []error

			// Errors are printed below, once credential masking is installed: a
			// connection error can echo the DSN or URI it failed on, password included.
			connectionManager, errs = connectionManagerFromConfig(runCtx, cm, logger)
			// A connection reported missing can then say that its secrets backend couldn't be read.
			if lookupErrors, ok := connectionManager.(config.ConnectionLookupErrors); ok {
				runCtx = context.WithValue(runCtx, config.ConnectionLookupErrorsContextKey, lookupErrors)
			}

			foundPipeline := pipelineInfo.Pipeline
			if connectionOverride != "" {
				var connectionTypes connectionTypeGetter
				if connectionManager != nil {
					connectionTypes = connectionManager
				}
				if err := applyConnectionOverride(foundPipeline, task, connectionOverride, connectionTypes); err != nil {
					printError(err, c.String("output"), "Invalid --connection-override")
					return cli.Exit("", 1)
				}
				DefaultPipelineBuilder.InferSQLDependencies(runCtx, foundPipeline)
			}
			if err := renderPipelineHooks(runCtx, foundPipeline, renderer); err != nil {
				errorPrinter.Printf("Failed to render hooks: %v\n", err)
				return cli.Exit("", 1)
			}
			// The pipeline was built before the connections were available, so infer the ingestr
			// destinations before anything reads them, credential masking included. Validation
			// lints this same pipeline.
			python.InferIngestrDestinations(foundPipeline, connectionManager)

			if runConfig.Downstream {
				infoPrinter.Println("The downstream tasks will be executed as well.")
				pipelineInfo.RunDownstreamTasks = true
			}

			minimalLogs := c.Bool("minimal-logs")

			// Detect the real terminal here, before logOutput swaps os.Stdout for
			// the tee writer below. Both interactive features below require a real
			// terminal with colored, non-JSON output.
			interactiveTerminal := term.IsTerminal(int(os.Stdout.Fd())) && //nolint:gosec // G115: safe uintptr->int for terminal check
				runConfig.Output != "json" &&
				!noColor

			// Use the interactive TUI only when explicitly requested via --interactive flag
			// A run with connection errors exits before the TUI starts, so keep the
			// terminal output for it: the TUI would discard the error printed below.
			useTUI := c.Bool("interactive") && interactiveTerminal && len(errs) == 0

			if filter.PushMetaData {
				foundPipeline.MetadataPush.Global = true
			}

			// Select the assets to run before building the masker, so it reads the
			// connections of those assets only.
			s := scheduler.NewScheduler(logger, foundPipeline, runID)
			var succeededEarlier []string
			if c.Bool("continue") {
				if err := s.RestoreState(pipelineState); err != nil {
					errorPrinter.Printf("Failed to restore state: %v\n", err)
					return cli.Exit("", 1)
				}
				for _, asset := range pipelineState.State {
					if asset.Status == scheduler.Succeeded.String() || asset.SucceededEarlier {
						succeededEarlier = append(succeededEarlier, asset.Name)
					}
				}
				if err := SkipDisabledAssets(context.Background(), filter, s, foundPipeline); err != nil { //nolint:contextcheck
					errorPrinter.Printf("Failed to skip disabled assets: %v\n", err)
					return cli.Exit("", 1)
				}
				if err := SkipStreamingAssets(context.Background(), filter, s, foundPipeline); err != nil { //nolint:contextcheck
					errorPrinter.Printf("Failed to skip streaming assets: %v\n", err)
					return cli.Exit("", 1)
				}
			} else {
				// Apply the filter to mark assets based on include/exclude tags
				if err := ApplyAllFilters(context.Background(), filter, s, foundPipeline); err != nil { //nolint:contextcheck
					errorPrinter.Printf("Failed to filter assets: %v\n", err)
					return cli.Exit("", 1)
				}
			}

			// Build the masker up front so both the log-file and no-log-file paths below
			// install it as the output sink.
			var masker *mask.Masker
			if c.Bool("mask-credentials") {
				secrets, unreadable := collectRunSecrets(foundPipeline, getPendingAssets(s), cm, connectionManager)
				for _, unreadablePath := range unreadable {
					warningPrinter.Printf("credential masking: cannot read %s; its contents will not be masked in logs\n", unreadablePath)
				}
				masker = mask.New(secrets)
			}
			// Connections read from a vault later in the run add their secrets as they are read.
			vaultSecrets, readsVault := connectionManager.(lazySecretMasker)
			if masker != nil && readsVault {
				vaultSecrets.MaskSecretsWith(masker)
			}
			maskingActive := !masker.Empty() || (masker != nil && readsVault)
			if !maskingActive {
				masker = nil
			}
			s.MaskError = masker.Mask

			// Pass ingestr output through verbatim (keeping \r) for live progress bars;
			// needs a bare terminal: single worker, no TUI/log-file/masking.
			interactivePythonLogs := interactiveTerminal &&
				c.Int("workers") == 1 &&
				!useTUI &&
				runConfig.NoLogFile &&
				!maskingActive

			// Save the real terminal fd BEFORE logOutput replaces os.Stdout
			var realTerminal *os.File
			if useTUI {
				realTerminal = os.Stdout
			}

			if !runConfig.NoLogFile {
				logFileName := fmt.Sprintf("%s__%s", runID, foundPipeline.Name)
				if pipelineInfo.RunningForAnAsset {
					logFileName = fmt.Sprintf("%s__%s__%s", runID, foundPipeline.Name, task.Name)
				} else if len(filter.SelectedAssets) > 0 {
					logFileName = generateLogFileName(runID, foundPipeline.Name, filter.SelectedAssets)
				}

				logPath, err := filepath.Abs(fmt.Sprintf("%s/%s/%s.log", repoRoot.Path, LogsFolder, logFileName))
				if err != nil {
					errorPrinter.Printf("Failed to create log file: %v\n", err)
					return cli.Exit("", 1)
				}

				// In TUI mode, worker output goes to log file only (TUI handles terminal display).
				// In legacy mode, worker output goes to both terminal and log file.
				var termWriter io.Writer
				if useTUI {
					termWriter = io.Discard
				}
				fn, err2 := logOutput(logPath, termWriter, masker)
				if err2 != nil {
					errorPrinter.Printf("Failed to create log file: %v\n", err2)
					return cli.Exit("", 1)
				}

				defer fn()
				color.Output = os.Stdout

				err = git.EnsureGivenPatternIsInGitignore(afero.NewOsFs(), repoRoot.Path, LogsFolder+"/*.log")
				if err != nil {
					errorPrinter.Printf("Failed to add the log file to .gitignore: %v\n", err)
					return cli.Exit("", 1)
				}
			} else if maskingActive {
				// No log file, but still redact credentials from terminal output.
				fn, err2 := logOutput("", nil, masker)
				if err2 != nil {
					errorPrinter.Printf("Failed to set up credential masking: %v\n", err2)
					return cli.Exit("", 1)
				}
				defer fn()
				color.Output = os.Stdout
			}

			if len(errs) > 0 {
				printErrors(errs, runConfig.Output, "Errors occurred while initializing connection manager")
				return cli.Exit("", 1)
			}

			err = ensurePythonCacheGitignore(afero.NewOsFs(), repoRoot.Path)
			if err != nil {
				errorPrinter.Printf("Failed to add Python cache patterns to .gitignore: %v\n", err)
				return cli.Exit("", 1)
			}

			if len(succeededEarlier) > 0 {
				slices.Sort(succeededEarlier)
				msg := fmt.Sprintf("--continue skips %d asset(s) that succeeded in an earlier run: %s\n", len(succeededEarlier), strings.Join(succeededEarlier, ", "))
				warningPrinter.Print(msg)
				// With a log file, the TUI sends regular output only to that file.
				if realTerminal != nil && !runConfig.NoLogFile {
					warningPrinter.Fprint(realTerminal, msg)
				}
			}

			connectionLimits, err := cm.SelectedEnvironment.Connections.ConnectionConcurrencyLimits()
			if err != nil {
				errorPrinter.Printf("Invalid connection concurrency limit: %v\n", err)
				return cli.Exit("", 1)
			}
			if err := s.SetConnectionLimitsFromDetails(connectionLimits, connectionManager); err != nil {
				errorPrinter.Printf("Failed to configure connection concurrency limits: %v\n", err)
				return cli.Exit("", 1)
			}

			if s.InstanceCountByStatus(scheduler.Pending) == 0 {
				warningPrinter.Println("No tasks to run.")
				return nil
			}

			shouldValidate := !c.Bool("no-validation")
			checkLint := CheckLint
			if pipelineInfo.ValidateOnlyAssetLevel {
				checkLint = CheckLintAssetOnly
			}
			assetsToValidate := getPendingAssets(s)
			validationCtx := context.WithValue(runCtx, lint.AssetsToValidateKey, assetsToValidate)
			validationCtx = context.WithValue(validationCtx, lint.AssetWithExcludeTagCountKey, len(foundPipeline.Assets)-len(assetsToValidate))
			if err := Validate(shouldValidate, s, checkLint, validationCtx, pipelineInfo.Pipeline, inputPath, logger); err != nil {
				return err
			}
			if !shouldValidate || pipelineInfo.ValidateOnlyAssetLevel {
				if err := s.CheckPendingCycles(); err != nil {
					errorPrinter.Printf("Cannot schedule tasks: %v\n", err)
					return err
				}
			}

			sendTelemetry(s, c)
			if !minimalLogs && !useTUI {
				infoPrinter.Printf("\nInterval: %s - %s\n", startDate.Format(time.RFC3339), endDate.Format(time.RFC3339))
				infoPrinter.Printf("\n%s\n\n", executionStartLog)
			}
			if runConfig.SensorMode != "" {
				if runConfig.SensorMode != "skip" && runConfig.SensorMode != "once" && runConfig.SensorMode != "wait" {
					errorPrinter.Printf("invalid value for '--mode' flag: '%s', valid options are --skip ,--once, --wait", runConfig.SensorMode)
					return cli.Exit("", 1)
				}
			}

			// Share the parser between hook hoisting and dev-mode rewriting.
			var parser *sqlparser.SQLParser
			var hoister pipeline.DeclareHoister
			if p, parserErr := sqlparser.NewSQLParser(false); parserErr == nil {
				defer p.Close()
				hoister = p
				if cm.SelectedEnvironment.SchemaPrefix != "" {
					parser = p
				}
			} else {
				printError(parserErr, c.String("output"), "Could not initialize sql parser")
			}

			mainExecutors, err := SetupExecutors(s, connectionManager, startDate, endDate, runConfig.ExecutionDate, foundPipeline.Name, runID, runConfig.FullRefresh, runConfig.SensorMode, renderer, parser, hoister, foundPipeline.Commit, cm.SelectedEnvironmentName)
			if err != nil {
				errorPrinter.Println(err.Error())
				return cli.Exit("", 1)
			}
			formatOpts := executor.FormattingOptions{
				DoNotLogTimestamp:     c.Bool("no-timestamp"),
				DoNotLogTaskName:      preview.RunningForAnAsset,
				NoColor:               noColor,
				MinimalLogs:           minimalLogs,
				InteractivePythonLogs: interactivePythonLogs,
			}

			var closeDuckDB func()
			runCtx, closeDuckDB = duck.WithConnectionReuse(runCtx)
			defer closeDuckDB()

			// Create a context with timeout. A streaming asset is meant to run
			// indefinitely, so skip the default timeout unless the user set one
			// explicitly; SIGINT/SIGTERM remains the way to stop it.
			timeoutCtx := runCtx
			if !streamMode || c.IsSet("timeout") {
				timeoutDuration := time.Duration(c.Int("timeout")) * time.Second
				var timeoutCancel context.CancelFunc
				timeoutCtx, timeoutCancel = context.WithTimeout(runCtx, timeoutDuration)
				defer timeoutCancel()
			}

			// Combine timeout context with signal handling
			exeCtx, cancel := signal.NotifyContext(timeoutCtx, syscall.SIGINT, syscall.SIGTERM)
			defer cancel()

			// Check ADC credentials for BigQuery connections used by pending assets
			pendingAssets := getPendingAssets(s)
			if err := bigquery.CheckADCCredentialsForPipeline(runCtx, foundPipeline, pendingAssets, connectionManager); err != nil {
				errorPrinter.Printf("Failed to verify BigQuery ADC credentials: %v\n", err)
				return cli.Exit("", 1)
			}

			// Read the columns of the tables that positional inserts write into, in the background, through the run's own clients.
			schemaCache := byname.NewTypedCache(tableColumnsFetcher(connectionManager))
			schemaCache.Describe = queryColumnsDescriber(connectionManager)
			exeCtx = byname.WithCache(exeCtx, schemaCache)
			byname.Prefetch(exeCtx, schemaCache, foundPipeline, pendingAssets)

			if useTUI {
				// === TUI mode ===
				tui := NewTUIRenderer(realTerminal, s, foundPipeline.Name)

				// Register scheduler status change callback
				s.SetOnStatusChange(func(event scheduler.StatusChangeEvent) {
					tui.OnStatusChange(event)
				})

				// Wire worker callbacks for precise timing
				formatOpts.TUIMode = true
				// In TUI mode, worker output goes to os.Stdout which is either:
				// - the pipe (when log file enabled) -> goes to log file only
				// - the real terminal (when --no-log-file) -> use io.Discard to avoid interference
				if runConfig.NoLogFile {
					formatOpts.LogOnlyWriter = io.Discard
				} else {
					formatOpts.LogOnlyWriter = os.Stdout
				}
				formatOpts.OnTaskStart = func(inst scheduler.TaskInstance) {
					tui.OnTaskStarted(inst)
				}
				formatOpts.OnTaskEnd = func(inst scheduler.TaskInstance, err error, dur time.Duration) {
					tui.OnTaskEnded(inst, err, dur)
				}

				ex, err := executor.NewConcurrent(logger, mainExecutors, c.Int("workers"), formatOpts)
				if err != nil {
					errorPrinter.Printf("Failed to create executor: %v\n", err)
					return cli.Exit("", 1)
				}

				tui.Start()
				defer tui.Stop() // safety net for early returns / panics

				ex.Start(exeCtx, s.WorkQueue, s.Results)

				start := time.Now()
				// Use the signal-aware exeCtx so the scheduler exits and surfaces
				// a partial summary when the user aborts with Ctrl+C.
				results := s.Run(exeCtx)
				duration := time.Since(start)

				// Stop the TUI before printing the summary so the render loop
				// cannot overwrite terminal output written by printTUISummary.
				tui.Stop()

				if err := s.SavePipelineState(afero.NewOsFs(), os.Args, runConfig, backfillID, backfillTotal, runID, statePath); err != nil {
					logger.Error("failed to save pipeline state", zap.Error(err))
				}
				stateFile = filepath.Join(statePath, runID+".json")

				errorsInTaskResults := make([]*scheduler.TaskExecutionResult, 0)
				for _, res := range results {
					if res.Error != nil {
						errorsInTaskResults = append(errorsInTaskResults, res)
					}
				}

				// Print summary to real terminal
				printTUISummary(realTerminal, results, s, duration, foundPipeline.Name)
				if len(errorsInTaskResults) > 0 && singleCheckID == "" {
					printTUIErrors(realTerminal, errorsInTaskResults)
				}

				// Also print summary to piped stdout (for log file)
				printExecutionSummary(results, s, duration, len(results))
				if len(errorsInTaskResults) > 0 {
					if singleCheckID != "" {
						printSingleCheckError(errorsInTaskResults[0])
						if _, ok := errorsInTaskResults[0].Error.(*ansisql.CheckError); ok { //nolint:errorlint
							return cli.Exit("", 1)
						}
						return cli.Exit("", 2)
					}
					printErrorsInResults(errorsInTaskResults, s)
					return cli.Exit("", 1)
				}

				if singleCheckID != "" && len(results) > 0 {
					printSingleCheckSuccess(results[0])
				}
			} else {
				// === Legacy mode (unchanged) ===
				ex, err := executor.NewConcurrent(logger, mainExecutors, c.Int("workers"), formatOpts)
				if err != nil {
					errorPrinter.Printf("Failed to create executor: %v\n", err)
					return cli.Exit("", 1)
				}

				ex.Start(exeCtx, s.WorkQueue, s.Results)

				start := time.Now()
				// Use the signal-aware exeCtx so the scheduler exits and surfaces
				// a partial summary when the user aborts with Ctrl+C.
				results := s.Run(exeCtx)
				duration := time.Since(start)

				if err := s.SavePipelineState(afero.NewOsFs(), os.Args, runConfig, backfillID, backfillTotal, runID, statePath); err != nil {
					logger.Error("failed to save pipeline state", zap.Error(err))
				}
				stateFile = filepath.Join(statePath, runID+".json")

				errorsInTaskResults := make([]*scheduler.TaskExecutionResult, 0)
				for _, res := range results {
					if res.Error != nil {
						errorsInTaskResults = append(errorsInTaskResults, res)
					}
				}

				if len(errorsInTaskResults) > 0 {
					if singleCheckID != "" {
						printSingleCheckError(errorsInTaskResults[0])
						if _, ok := errorsInTaskResults[0].Error.(*ansisql.CheckError); ok { //nolint:errorlint
							return cli.Exit("", 1)
						}
						return cli.Exit("", 2)
					}
					if minimalLogs {
						summaryPrinter.Printf("\n\nFailed %d tasks in %s\n", len(errorsInTaskResults), duration.Truncate(time.Millisecond).String())
						printErrorsMinimal(errorsInTaskResults)
					} else {
						printExecutionSummary(results, s, duration, len(results))
						printErrorsInResults(errorsInTaskResults, s)
					}
					return cli.Exit("", 1)
				}

				// Print single check success if running a single check
				if singleCheckID != "" && len(results) > 0 {
					printSingleCheckSuccess(results[0])
					return nil
				}

				// Print execution summary (unless minimal-logs is enabled)
				if minimalLogs {
					summaryPrinter.Printf("\n\nExecuted %d tasks in %s\n", len(results), duration.Truncate(time.Millisecond).String())
				} else {
					printExecutionSummary(results, s, duration, len(results))
				}
			}
			// Backfill parents must not record an incomplete child as successful.
			if backfillID != "" && exeCtx.Err() != nil {
				return exeCtx.Err()
			}
			return nil
		},
		Before: telemetry.BeforeCommand,
		After:  telemetry.AfterCommand,
	}
}

// printRunResultJSON prints the run state file, or an error when the run stopped before writing it.
func printRunResultJSON(stateFile string, runErr error, panicked bool) {
	if stateFile != "" {
		content, err := os.ReadFile(stateFile) //nolint:gosec // G304: the run's own state file.
		if err != nil {
			printErrorJSON(errors.Wrap(err, "the run finished but its result could not be read"))
			return
		}
		fmt.Println(string(content))
		return
	}
	if runErr == nil && !panicked {
		fmt.Println(`{"state": []}`) // nothing to run
		return
	}
	if runErr == nil || runErr.Error() == "" {
		runErr = errors.New("bruin run failed; the reason is printed on stderr")
	}
	printErrorJSON(runErr)
}

func ReadState(fs afero.Fs, statePath string, filter *Filter) (*scheduler.PipelineState, error) {
	pipelineState, err := scheduler.ReadState(fs, statePath)
	if err != nil {
		errorPrinter.Printf("Failed to restore state: %v\n", err)
		return nil, err
	}
	filter.IncludeTag = pipelineState.Parameters.Tag
	filter.OnlyTaskTypes = pipelineState.Parameters.Only
	filter.PushMetaData = pipelineState.Parameters.PushMetadata
	filter.Selector = pipelineState.Parameters.Selector
	filter.ExcludeTag = pipelineState.Parameters.ExcludeTag
	filter.ExcludeTags = pipelineState.Parameters.ExcludeTags
	return pipelineState, nil
}

func GetPipeline(ctx context.Context, inputPath string, runConfig *scheduler.RunConfig, log logger.Logger, opts ...pipeline.CreatePipelineOption) (*PipelineInfo, error) {
	pipelinePath := inputPath
	runningForAnAsset := isPathReferencingAsset(inputPath)
	if runningForAnAsset && runConfig.Tag != "" {
		errorPrinter.Printf("You cannot use the '--tag' flag when running a single asset.\n")
		return nil, errors.New("you cannot use the '--tag' flag when running a single asset")
	}

	var err error
	runDownstreamTasks := false

	if runningForAnAsset {
		pipelinePath, err = path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles)
		if err != nil {
			if isPythonScriptPath(inputPath) {
				foundPipeline, standaloneErr := buildStandalonePythonPipeline(ctx, inputPath)
				if standaloneErr != nil {
					errorPrinter.Printf("Failed to build standalone Python script asset: %v\n", standaloneErr)
					return &PipelineInfo{
						RunningForAnAsset:      runningForAnAsset,
						RunDownstreamTasks:     runDownstreamTasks,
						StandalonePythonScript: true,
						ValidateOnlyAssetLevel: true,
					}, standaloneErr
				}

				return &PipelineInfo{
					Pipeline:               foundPipeline,
					RunningForAnAsset:      true,
					RunDownstreamTasks:     runConfig.Downstream,
					StandalonePythonScript: true,
					ValidateOnlyAssetLevel: true,
				}, nil
			}
			errorPrinter.Printf("Failed to find the pipeline this task belongs to: '%s'\n", inputPath)
			return &PipelineInfo{
				RunningForAnAsset:  runningForAnAsset,
				RunDownstreamTasks: runDownstreamTasks,
			}, err
		}
	}

	opts = append(opts, pipeline.WithMutate(), pipeline.WithGitMetadata())
	foundPipeline, err := DefaultPipelineBuilder.CreatePipelineFromPath(ctx, pipelinePath, opts...)
	if err != nil {
		errorPrinter.Println("Failed to build pipeline: ", err.Error())
		errorPrinter.Println("\nHint: You need to run this command with a path to either the pipeline directory or the asset file itself directly.")

		return &PipelineInfo{
			Pipeline:           foundPipeline,
			RunningForAnAsset:  runningForAnAsset,
			RunDownstreamTasks: runDownstreamTasks,
		}, err
	}

	return &PipelineInfo{
		Pipeline:           foundPipeline,
		RunningForAnAsset:  runningForAnAsset,
		RunDownstreamTasks: runConfig.Downstream,
	}, nil
}

func isPythonScriptPath(inputPath string) bool {
	return strings.EqualFold(filepath.Ext(inputPath), ".py")
}

func firstPipelineAsset(p *pipeline.Pipeline) *pipeline.Asset {
	if p == nil || len(p.Assets) == 0 {
		return nil
	}

	return p.Assets[0]
}

func buildStandalonePythonPipeline(ctx context.Context, inputPath string) (*pipeline.Pipeline, error) {
	absPath, err := filepath.Abs(inputPath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to resolve Python script path '%s'", inputPath)
	}

	info, err := os.Stat(absPath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to inspect Python script '%s'", absPath)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("python script path '%s' is a directory", absPath)
	}

	scriptDir := filepath.Dir(absPath)
	pl := &pipeline.Pipeline{
		Name:        "standalone-python-" + standalonePythonAssetName(absPath),
		Assets:      make([]*pipeline.Asset, 0, 1),
		TasksByType: make(map[pipeline.AssetType][]*pipeline.Asset),
		DefinitionFile: pipeline.DefinitionFile{
			Name: "pipeline.yml",
			Path: filepath.Join(scriptDir, "pipeline.yml"),
		},
		MacrosPath: filepath.Join(scriptDir, "macros"),
	}
	// Set before mutation so rendered parameters see commit_hash; left empty when HEAD is unavailable.
	if commit, commitErr := git.CurrentCommit(scriptDir); commitErr == nil {
		pl.Commit = commit
	}

	pl, err = DefaultPipelineBuilder.MutatePipeline(ctx, pl)
	if err != nil {
		return nil, err
	}

	asset, err := DefaultPipelineBuilder.CreateAssetFromFile(absPath, pl)
	if err != nil {
		return nil, err
	}
	if asset == nil {
		asset, err = plainPythonScriptAsset(absPath)
		if err != nil {
			return nil, err
		}
	}

	if asset.Name == "" {
		asset.Name = standalonePythonAssetName(absPath)
	}
	if asset.ID == "" {
		asset.ID = standalonePythonAssetID(absPath)
	}
	if asset.Type == "" {
		asset.Type = pipeline.AssetTypePython
	}

	asset, err = DefaultPipelineBuilder.MutateAsset(ctx, asset, pl)
	if err != nil {
		return nil, err
	}

	pl.Assets = append(pl.Assets, asset)
	pl.TasksByType[asset.Type] = append(pl.TasksByType[asset.Type], asset)

	return pl, nil
}

func plainPythonScriptAsset(absPath string) (*pipeline.Asset, error) {
	content, err := os.ReadFile(absPath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to read Python script '%s'", absPath)
	}

	fileName := filepath.Base(absPath)
	assetName := standalonePythonAssetName(absPath)
	return &pipeline.Asset{
		ID:           standalonePythonAssetID(absPath),
		Name:         assetName,
		Type:         pipeline.AssetTypePython,
		Parameters:   pipeline.ParameterMap{},
		Columns:      []pipeline.Column{},
		CustomChecks: []pipeline.CustomCheck{},
		Secrets:      []pipeline.SecretMapping{},
		Upstreams:    []pipeline.Upstream{},
		ExecutableFile: pipeline.ExecutableFile{
			Name:    fileName,
			Path:    absPath,
			Content: strings.TrimSpace(string(content)),
		},
		DefinitionFile: pipeline.TaskDefinitionFile{
			Name: fileName,
			Path: absPath,
			Type: pipeline.CommentTask,
		},
	}, nil
}

func standalonePythonAssetName(absPath string) string {
	return strings.TrimSuffix(filepath.Base(absPath), filepath.Ext(absPath))
}

func standalonePythonAssetID(absPath string) string {
	hash := sha256.Sum256([]byte(absPath))
	return hex.EncodeToString(hash[:])
}

func ParseDate(startDateStr, endDateStr string, logger logger.Logger) (time.Time, time.Time, error) {
	startDate, err := date.ParseTime(startDateStr)
	logger.Debug("given start date: ", startDate)
	if err != nil {
		errorPrinter.Printf("Please give a valid start date: bruin run --start-date <start date>)\n")
		errorPrinter.Printf("A valid start date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats. \n")
		errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02"))
		errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02 15:04:05"))
		return time.Time{}, time.Time{}, err
	}

	endDate, err := date.ParseTime(endDateStr)
	logger.Debug("given end date: ", endDate)
	if err != nil {
		errorPrinter.Printf("Please give a valid end date: bruin run --end-date <end date>)\n")
		errorPrinter.Printf("A valid end date can be in the YYYY-MM-DD or YYYY-MM-DD HH:MM:SS formats. \n")
		errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02"))
		errorPrinter.Printf("    e.g. %s  \n", time.Now().AddDate(0, 0, -1).Format("2006-01-02 15:04:05"))
		return time.Time{}, time.Time{}, err
	}

	return startDate, endDate, nil
}

func ValidateDateRange(startDate, endDate time.Time) error {
	if startDate.After(endDate) {
		errorPrinter.Printf("Start date cannot be after end date. Given start date: %s, end date: %s\n", startDate.Format("2006-01-02 15:04:05"), endDate.Format("2006-01-02 15:04:05"))
		return fmt.Errorf("start date %s is after end date %s", startDate.Format("2006-01-02 15:04:05"), endDate.Format("2006-01-02 15:04:05"))
	}
	return nil
}

func ValidateRunConfig(runConfig *scheduler.RunConfig, inputPath string, logger logger.Logger) (time.Time, time.Time, string, error) {
	if inputPath == "" {
		inputPath = "."
	}

	startDate, endDate, err := ParseDate(runConfig.StartDate, runConfig.EndDate, logger)
	if err != nil {
		return time.Now(), time.Now(), "", err
	}

	return startDate, endDate, inputPath, nil
}

func CheckLint(ctx context.Context, foundPipeline *pipeline.Pipeline, pipelinePath string, logger logger.Logger, validateOnlyAssetLevel bool) error {
	rules, err := lint.GetRules(fs, &git.RepoFinder{}, true, nil, true)
	if err != nil {
		errorPrinter.Printf("An error occurred while linting the pipelines: %v\n", err)
		return err
	}
	rules = append(rules, SeedAssetsValidator)

	rules = lint.FilterRulesBySpeed(rules, true)
	if validateOnlyAssetLevel {
		rules = lint.FilterRulesByLevel(rules, lint.LevelAsset)
	}

	linter := lint.NewLinter(path.GetPipelinePaths, DefaultPipelineBuilder, rules, logger, nil)
	res, err := linter.LintPipelines(ctx, []*pipeline.Pipeline{foundPipeline})
	err = reportLintErrors(res, err, lint.Printer{RootCheckPath: pipelinePath}, "")
	if err != nil {
		return err
	}

	return nil
}

func CheckLintAssetOnly(ctx context.Context, foundPipeline *pipeline.Pipeline, pipelinePath string, logger logger.Logger, _ bool) error {
	return CheckLint(ctx, foundPipeline, pipelinePath, logger, true)
}

func printErrorsInResults(errorsInTaskResults []*scheduler.TaskExecutionResult, s *scheduler.Scheduler) { // nolint:unparam
	data := make(map[string][]*scheduler.TaskExecutionResult, len(errorsInTaskResults))
	for _, result := range errorsInTaskResults {
		assetName := result.Instance.GetAsset().Name
		data[assetName] = append(data[assetName], result)
	}

	fmt.Println()
	tree := treeprint.NewWithRoot(color.New(color.FgRed).Sprintf("%d assets failed", len(data)))
	for assetName, results := range data {
		assetBranch := tree.AddBranch(color.New(color.FgYellow).Sprint(assetName))

		for _, result := range results {
			switch instance := result.Instance.(type) {
			case *scheduler.ColumnCheckInstance:
				assetBranch.AddNode(fmt.Sprintf("%s.%s - %s",
					color.New(color.FgCyan).Sprint(instance.Column.Name),
					color.New(color.FgMagenta).Sprint(instance.Check.Name),
					color.New(color.FgRed).Sprintf("%s", result.Error)))

			case *scheduler.CustomCheckInstance:
				assetBranch.AddNode(fmt.Sprintf("%s %s - %s",
					color.New(color.FgMagenta).Sprint(instance.Check.Name),
					faint("custom check"),
					color.New(color.FgRed).Sprintf("%s", result.Error)))

			default:
				assetBranch.AddNode(color.New(color.FgRed).Sprintf("%s", result.Error))
			}
		}
	}
	fmt.Println()
	fmt.Println(tree.String())
}

// printErrorsMinimal prints each failed asset's error, followed by a failurereport line that says
// in a machine-readable way why it failed. Minimal logs are what Bruin Cloud runs with.
func printErrorsMinimal(errorsInTaskResults []*scheduler.TaskExecutionResult) {
	for _, result := range errorsInTaskResults {
		assetName := result.Instance.GetAsset().Name
		fmt.Printf("\n  %s: %s\n", assetName, result.Error)
		fmt.Println(failurereport.Line(assetName, result.Error))
	}
}

func printSingleCheckError(result *scheduler.TaskExecutionResult) {
	fmt.Println("\nCheck Failed")
	fmt.Println(strings.Repeat("-", 12))

	checkErr, ok := result.Error.(*ansisql.CheckError) //nolint:errorlint
	if ok {
		fmt.Printf("Error: %s\n\n", checkErr.Message)
		fmt.Printf("Result: %s (expected: %s)\n\n", checkErr.Result, checkErr.Expected)
		fmt.Println("Query:")
		fmt.Println(checkErr.Query + "\n")
	} else {
		fmt.Printf("Error: %s\n", result.Error)
	}
}

func printSingleCheckSuccess(result *scheduler.TaskExecutionResult) {
	fmt.Println("\nCheck Passed")
	fmt.Println(strings.Repeat("-", 12))

	switch instance := result.Instance.(type) {
	case *scheduler.ColumnCheckInstance:
		fmt.Printf("Check: %s.%s\n", instance.Column.Name, instance.Check.Name)
		fmt.Printf("Asset: %s\n\n", instance.GetAsset().Name)
		if instance.ExecutedQuery != "" {
			fmt.Println("Query:")
			fmt.Println(instance.ExecutedQuery)
		}
	case *scheduler.CustomCheckInstance:
		fmt.Printf("Check: %s (custom)\n", instance.Check.Name)
		fmt.Printf("Asset: %s\n\n", instance.GetAsset().Name)
		if instance.ExecutedQuery != "" {
			fmt.Println("Query:")
			fmt.Println(instance.ExecutedQuery)
		}
	}
}

type databricksExecutorSet struct {
	main        executor.Operator
	check       executor.Operator
	customCheck executor.Operator
	seed        executor.Operator
	querySensor executor.Operator
	tableSensor executor.Operator
}

func registerDatabricksExecutors(executors map[pipeline.AssetType]executor.Config, set databricksExecutorSet, registerPythonChecks bool) {
	executors[pipeline.AssetTypeDatabricksQuery][scheduler.TaskInstanceTypeMain] = set.main
	executors[pipeline.AssetTypeDatabricksQuery][scheduler.TaskInstanceTypeColumnCheck] = set.check
	executors[pipeline.AssetTypeDatabricksQuery][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck

	executors[pipeline.AssetTypeDatabricksSeed][scheduler.TaskInstanceTypeMain] = set.seed
	executors[pipeline.AssetTypeDatabricksSeed][scheduler.TaskInstanceTypeColumnCheck] = set.check
	executors[pipeline.AssetTypeDatabricksSeed][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck

	executors[pipeline.AssetTypeDatabricksSource][scheduler.TaskInstanceTypeColumnCheck] = set.check
	executors[pipeline.AssetTypeDatabricksSource][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck

	executors[pipeline.AssetTypeDatabricksQuerySensor][scheduler.TaskInstanceTypeMain] = set.querySensor
	executors[pipeline.AssetTypeDatabricksQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = set.check
	executors[pipeline.AssetTypeDatabricksQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck

	executors[pipeline.AssetTypeDatabricksTableSensor][scheduler.TaskInstanceTypeMain] = set.tableSensor
	executors[pipeline.AssetTypeDatabricksTableSensor][scheduler.TaskInstanceTypeColumnCheck] = set.check
	executors[pipeline.AssetTypeDatabricksTableSensor][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck

	if registerPythonChecks {
		executors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = set.check
		executors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = set.customCheck
	}
}

//nolint:maintidx
func SetupExecutors(
	s *scheduler.Scheduler,
	conn config.ConnectionAndDetailsGetter,
	startDate,
	endDate,
	executionDate time.Time,
	pipelineName string,
	runID string,
	fullRefresh bool,
	sensorMode string,
	renderer *jinja.Renderer,
	parser *sqlparser.SQLParser,
	hoister pipeline.DeclareHoister,
	commitHash string,
	environment string,
) (map[pipeline.AssetType]executor.Config, error) {
	mainExecutors := executor.DefaultExecutorsV2

	// this is a heuristic we apply to find what might be the most common type of custom check in the pipeline
	// this should go away once we incorporate URIs into the assets
	estimateCustomCheckType := s.FindMajorityOfTypes(pipeline.AssetTypeBigqueryQuery)

	seedOperator, err := ingestr.NewSeedOperator(conn, renderer)
	if err != nil {
		return nil, err
	}

	jinjaVariables := jinja.PythonEnvVariables(&startDate, &endDate, &executionDate, pipelineName, runID, fullRefresh, commitHash, environment)
	if s.WillRunTaskOfType(pipeline.AssetTypePython) {
		mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeMain] = python.NewLocalOperator(conn, jinjaVariables)
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeInference) {
		// Inference results land in the asset's warehouse, so checks run there, like for ingestr.
		mainExecutors[pipeline.AssetTypeInference][scheduler.TaskInstanceTypeMain] = inference.NewOperator(conn)
		mainExecutors[pipeline.AssetTypeInference][scheduler.TaskInstanceTypeColumnCheck] = ingestr.NewColumnCheckOperator(&mainExecutors)
		mainExecutors[pipeline.AssetTypeInference][scheduler.TaskInstanceTypeCustomCheck] = ingestr.NewCustomCheckOperator(&mainExecutors)
		mainExecutors[pipeline.AssetTypeInference][scheduler.TaskInstanceTypeMetadataPush] = ingestr.NewMetadataPushOperator(&mainExecutors, conn)
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeR) {
		rOperator, err := r.NewLocalOperator(conn, jinjaVariables)
		if err != nil {
			return nil, err
		}
		mainExecutors[pipeline.AssetTypeR][scheduler.TaskInstanceTypeMain] = rOperator
	}

	wholeFileExtractor := &query.WholeFileExtractor{
		Fs:       fs,
		Renderer: renderer,
	}
	customCheckRunner := ansisql.NewCustomCheckOperator(conn, renderer)
	if s.WillRunTaskOfType(pipeline.AssetTypeBigqueryQuery) || estimateCustomCheckType == pipeline.AssetTypeBigqueryQuery || s.WillRunTaskOfType(pipeline.AssetTypeBigquerySeed) || s.WillRunTaskOfType(pipeline.AssetTypeBigqueryQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeBigqueryTableSensor) {
		bqOperator := bigquery.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     bigquery.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		bqCheckRunner, err := bigquery.NewColumnCheckOperator(conn)
		if err != nil {
			return nil, err
		}

		metadataPushOperator := bigquery.NewMetadataPushOperator(conn)
		bqQuerySensor := bigquery.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		bqTableSensor := bigquery.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeBigqueryQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(bqOperator, conn)
		mainExecutors[pipeline.AssetTypeBigqueryQuery][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
		mainExecutors[pipeline.AssetTypeBigqueryQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeBigqueryQuery][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator

		mainExecutors[pipeline.AssetTypeBigquerySource][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator
		mainExecutors[pipeline.AssetTypeBigquerySource][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
		mainExecutors[pipeline.AssetTypeBigquerySource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeBigqueryTableSensor][scheduler.TaskInstanceTypeMain] = bqTableSensor
		mainExecutors[pipeline.AssetTypeBigqueryTableSensor][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator
		mainExecutors[pipeline.AssetTypeBigqueryTableSensor][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
		mainExecutors[pipeline.AssetTypeBigqueryTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeBigqueryQuerySensor][scheduler.TaskInstanceTypeMain] = bqQuerySensor
		mainExecutors[pipeline.AssetTypeBigqueryQuerySensor][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator
		mainExecutors[pipeline.AssetTypeBigqueryQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
		mainExecutors[pipeline.AssetTypeBigqueryQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeBigquerySeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeBigquerySeed][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
		mainExecutors[pipeline.AssetTypeBigquerySeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeBigquerySeed][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator
		// we set the Python runners to run the checks on BigQuery assuming that there won't be many usecases where a user has both BQ and Snowflake
		if estimateCustomCheckType == pipeline.AssetTypeBigqueryQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = bqCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeMetadataPush] = metadataPushOperator
		}
	}

	if s.WillRunTaskOfType(pipeline.AssetTypePostgresQuery) || estimateCustomCheckType == pipeline.AssetTypePostgresQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeRedshiftQuery) || estimateCustomCheckType == pipeline.AssetTypeRedshiftQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeRedshiftSeed) || s.WillRunTaskOfType(pipeline.AssetTypePostgresSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypePostgresQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeRedshiftQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypePostgresTableSensor) || s.WillRunTaskOfType(pipeline.AssetTypeRedshiftTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypePostgresSource) || s.WillRunTaskOfType(pipeline.AssetTypeRedshiftSource) {
		pgCheckRunner := postgres.NewColumnCheckOperator(conn)
		pgOperator := postgres.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     postgres.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		pgQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		pgTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		pgMetadataPushOperator := postgres.NewMetadataPushOperator(conn)
		rsTableSensor := redshift.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		pgMainOperator := autocreate.Wrap(pgOperator, conn)

		mainExecutors[pipeline.AssetTypeRedshiftQuery][scheduler.TaskInstanceTypeMain] = pgMainOperator
		mainExecutors[pipeline.AssetTypeRedshiftQuery][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypePostgresQuery][scheduler.TaskInstanceTypeMain] = pgMainOperator
		mainExecutors[pipeline.AssetTypePostgresQuery][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypePostgresQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypePostgresQuery][scheduler.TaskInstanceTypeMetadataPush] = pgMetadataPushOperator

		mainExecutors[pipeline.AssetTypePostgresSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypePostgresSeed][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypePostgresSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypePostgresSeed][scheduler.TaskInstanceTypeMetadataPush] = pgMetadataPushOperator

		mainExecutors[pipeline.AssetTypeRedshiftSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeRedshiftSeed][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypePostgresQuerySensor][scheduler.TaskInstanceTypeMain] = pgQuerySensor
		mainExecutors[pipeline.AssetTypePostgresQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypePostgresQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypePostgresQuerySensor][scheduler.TaskInstanceTypeMetadataPush] = pgMetadataPushOperator

		mainExecutors[pipeline.AssetTypePostgresTableSensor][scheduler.TaskInstanceTypeMain] = pgTableSensor
		mainExecutors[pipeline.AssetTypePostgresTableSensor][scheduler.TaskInstanceTypeMetadataPush] = pgMetadataPushOperator
		mainExecutors[pipeline.AssetTypePostgresTableSensor][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypePostgresTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeRedshiftQuerySensor][scheduler.TaskInstanceTypeMain] = pgQuerySensor
		mainExecutors[pipeline.AssetTypeRedshiftQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeRedshiftTableSensor][scheduler.TaskInstanceTypeMain] = rsTableSensor
		mainExecutors[pipeline.AssetTypeRedshiftTableSensor][scheduler.TaskInstanceTypeMetadataPush] = pgMetadataPushOperator
		mainExecutors[pipeline.AssetTypeRedshiftTableSensor][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypePostgresSource][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypePostgresSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftSource][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
		mainExecutors[pipeline.AssetTypeRedshiftSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// we set the Python runners to run the checks on Snowflake assuming that there won't be many usecases where a user has both BQ and Snowflake
		if estimateCustomCheckType == pipeline.AssetTypePostgresQuery || estimateCustomCheckType == pipeline.AssetTypeRedshiftQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = pgCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeTrinoQuery) || estimateCustomCheckType == pipeline.AssetTypeTrinoQuery || s.WillRunTaskOfType(pipeline.AssetTypeTrinoQuerySensor) {
		trinoFileExtractor := &query.FileQuerySplitterExtractor{
			Fs:       fs,
			Renderer: renderer,
		}
		trinoOperator := trino.NewBasicOperator(conn, trinoFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     trino.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		trinoCheckRunner := athena.NewColumnCheckOperator(conn)
		mainExecutors[pipeline.AssetTypeTrinoQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(trinoOperator, conn)
		mainExecutors[pipeline.AssetTypeTrinoQuery][scheduler.TaskInstanceTypeColumnCheck] = trinoCheckRunner
		mainExecutors[pipeline.AssetTypeTrinoQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		trinoQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		mainExecutors[pipeline.AssetTypeTrinoQuerySensor][scheduler.TaskInstanceTypeMain] = trinoQuerySensor
		mainExecutors[pipeline.AssetTypeTrinoQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = trinoCheckRunner
		mainExecutors[pipeline.AssetTypeTrinoQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeDremioQuery) || estimateCustomCheckType == pipeline.AssetTypeDremioQuery || s.WillRunTaskOfType(pipeline.AssetTypeDremioQuerySensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDremioSource) {
		dremioFileExtractor := &query.FileQuerySplitterExtractor{
			Fs:       fs,
			Renderer: renderer,
		}
		dremioOperator := dremio.NewBasicOperator(conn, dremioFileExtractor, fullRefresh, hoister, parser)
		dremioCheckRunner := athena.NewColumnCheckOperator(conn)
		mainExecutors[pipeline.AssetTypeDremioQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(dremioOperator, conn)
		mainExecutors[pipeline.AssetTypeDremioQuery][scheduler.TaskInstanceTypeColumnCheck] = dremioCheckRunner
		mainExecutors[pipeline.AssetTypeDremioQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		dremioQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		mainExecutors[pipeline.AssetTypeDremioQuerySensor][scheduler.TaskInstanceTypeMain] = dremioQuerySensor
		mainExecutors[pipeline.AssetTypeDremioQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = dremioCheckRunner
		mainExecutors[pipeline.AssetTypeDremioQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeDremioSource][scheduler.TaskInstanceTypeColumnCheck] = dremioCheckRunner
		mainExecutors[pipeline.AssetTypeDremioSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeSailQuery) || estimateCustomCheckType == pipeline.AssetTypeSailQuery || s.WillRunTaskOfType(pipeline.AssetTypeSailQuerySensor) {
		sailFileExtractor := &query.FileQuerySplitterExtractor{
			Fs:               fs,
			Renderer:         renderer,
			BackslashEscapes: true,
		}
		sailOperator := sail.NewBasicOperator(conn, sailFileExtractor, fullRefresh, hoister, parser)
		sailCheckRunner := sail.NewColumnCheckOperator(conn)
		mainExecutors[pipeline.AssetTypeSailQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(sailOperator, conn)
		mainExecutors[pipeline.AssetTypeSailQuery][scheduler.TaskInstanceTypeColumnCheck] = sailCheckRunner
		mainExecutors[pipeline.AssetTypeSailQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		sailQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		mainExecutors[pipeline.AssetTypeSailQuerySensor][scheduler.TaskInstanceTypeMain] = sailQuerySensor
		mainExecutors[pipeline.AssetTypeSailQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = sailCheckRunner
		mainExecutors[pipeline.AssetTypeSailQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeSparkQuery) || estimateCustomCheckType == pipeline.AssetTypeSparkQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeSparkSeed) || s.WillRunTaskOfType(pipeline.AssetTypeSparkSource) ||
		s.WillRunTaskOfType(pipeline.AssetTypeSparkQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeSparkTableSensor) {
		sparkFileExtractor := &query.FileQuerySplitterExtractor{
			Fs:                        fs,
			Renderer:                  renderer,
			PreserveSessionStatements: true,
			BackslashEscapes:          true,
		}
		sparkOperator := spark.NewBasicOperator(conn, sparkFileExtractor, fullRefresh, hoister, parser)
		sparkCheckRunner := spark.NewColumnCheckOperator(conn)
		sparkQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		sparkTableSensor := spark.NewTableSensor(conn, sensorMode)
		sparkSeedOperator := spark.NewSeedOperator(conn, renderer)

		mainExecutors[pipeline.AssetTypeSparkQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(sparkOperator, conn)
		mainExecutors[pipeline.AssetTypeSparkQuery][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
		mainExecutors[pipeline.AssetTypeSparkQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSparkSeed][scheduler.TaskInstanceTypeMain] = sparkSeedOperator
		mainExecutors[pipeline.AssetTypeSparkSeed][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
		mainExecutors[pipeline.AssetTypeSparkSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSparkSource][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
		mainExecutors[pipeline.AssetTypeSparkSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSparkQuerySensor][scheduler.TaskInstanceTypeMain] = sparkQuerySensor
		mainExecutors[pipeline.AssetTypeSparkQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
		mainExecutors[pipeline.AssetTypeSparkQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSparkTableSensor][scheduler.TaskInstanceTypeMain] = sparkTableSensor
		mainExecutors[pipeline.AssetTypeSparkTableSensor][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
		mainExecutors[pipeline.AssetTypeSparkTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeSparkQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = sparkCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeFabricSparkQuery) || estimateCustomCheckType == pipeline.AssetTypeFabricSparkQuery {
		fabricSparkConnections := fabric.NewSparkConnectionGetter(conn)
		fabricSparkFileExtractor := &query.FileQuerySplitterExtractor{
			Fs:                        fs,
			Renderer:                  renderer,
			PreserveSessionStatements: true,
			BackslashEscapes:          true,
		}
		fabricSparkOperator := spark.NewBasicOperator(fabricSparkConnections, fabricSparkFileExtractor, fullRefresh, hoister, parser)
		fabricSparkCheckRunner := spark.NewColumnCheckOperator(fabricSparkConnections)
		fabricSparkCustomCheckRunner := ansisql.NewCustomCheckOperator(fabricSparkConnections, renderer)

		mainExecutors[pipeline.AssetTypeFabricSparkQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(fabricSparkOperator, fabricSparkConnections)
		mainExecutors[pipeline.AssetTypeFabricSparkQuery][scheduler.TaskInstanceTypeColumnCheck] = fabricSparkCheckRunner
		mainExecutors[pipeline.AssetTypeFabricSparkQuery][scheduler.TaskInstanceTypeCustomCheck] = fabricSparkCustomCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeFabricSparkQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = fabricSparkCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = fabricSparkCustomCheckRunner
		}
	}
	if s.WillRunTaskOfType(pipeline.AssetTypeOracleQuery) || s.WillRunTaskOfType(pipeline.AssetTypeOracleSource) || estimateCustomCheckType == pipeline.AssetTypeOracleQuery {
		oracleFileExtractor := &query.OracleScriptExtractor{
			Fs:       fs,
			Renderer: renderer,
		}
		oracleCheckRunner := oracle.NewColumnCheckOperator(conn)
		oracleOperator := oracle.NewBasicOperator(conn, oracleFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     oracle.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		oracleMetadataPushOperator := postgres.NewMetadataPushOperator(conn) // using Postgres Metadata Push for Oracle if suitable, or skipping it

		mainExecutors[pipeline.AssetTypeOracleQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(oracleOperator, conn)
		mainExecutors[pipeline.AssetTypeOracleQuery][scheduler.TaskInstanceTypeColumnCheck] = oracleCheckRunner
		mainExecutors[pipeline.AssetTypeOracleQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeOracleQuery][scheduler.TaskInstanceTypeMetadataPush] = oracleMetadataPushOperator

		mainExecutors[pipeline.AssetTypeOracleSource][scheduler.TaskInstanceTypeMain] = executor.NoOpOperator{}
		mainExecutors[pipeline.AssetTypeOracleSource][scheduler.TaskInstanceTypeColumnCheck] = oracleCheckRunner
		mainExecutors[pipeline.AssetTypeOracleSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeOracleSource][scheduler.TaskInstanceTypeMetadataPush] = oracleMetadataPushOperator
	}
	shouldInitiateSnowflake := s.WillRunTaskOfType(pipeline.AssetTypeSnowflakeQuery) || s.WillRunTaskOfType(pipeline.AssetTypeSnowflakeQuerySensor) || estimateCustomCheckType == pipeline.AssetTypeSnowflakeQuery || s.WillRunTaskOfType(pipeline.AssetTypeSnowflakeSeed) || s.WillRunTaskOfType(pipeline.AssetTypeSnowflakeTableSensor) || s.WillRunTaskOfType(pipeline.AssetTypeSnowflakeSource)
	if shouldInitiateSnowflake {
		sfOperator := snowflake.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     snowflake.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)

		sfCheckRunner := snowflake.NewColumnCheckOperator(conn)

		sfQuerySensor := snowflake.NewQuerySensor(conn, wholeFileExtractor, 30)
		sfTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		sfMetadataPushOperator := snowflake.NewMetadataPushOperator(conn)

		mainExecutors[pipeline.AssetTypeSnowflakeQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(sfOperator, conn)
		mainExecutors[pipeline.AssetTypeSnowflakeQuery][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeQuerySensor][scheduler.TaskInstanceTypeMain] = sfQuerySensor
		mainExecutors[pipeline.AssetTypeSnowflakeQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeQuery][scheduler.TaskInstanceTypeMetadataPush] = sfMetadataPushOperator

		mainExecutors[pipeline.AssetTypeSnowflakeTableSensor][scheduler.TaskInstanceTypeMain] = sfTableSensor
		mainExecutors[pipeline.AssetTypeSnowflakeTableSensor][scheduler.TaskInstanceTypeMetadataPush] = sfMetadataPushOperator
		mainExecutors[pipeline.AssetTypeSnowflakeTableSensor][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSnowflakeSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeSnowflakeSeed][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeSeed][scheduler.TaskInstanceTypeMetadataPush] = sfMetadataPushOperator

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeSnowflakeSource][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
		mainExecutors[pipeline.AssetTypeSnowflakeSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// we set the Python runners to run the checks on Snowflake assuming that there won't be many usecases where a user has both BQ and Snowflake
		if estimateCustomCheckType == pipeline.AssetTypeSnowflakeQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = sfCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeMetadataPush] = sfMetadataPushOperator
		}
	}

	//nolint: dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeMsSQLQuery) || estimateCustomCheckType == pipeline.AssetTypeMsSQLQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeSynapseQuery) || estimateCustomCheckType == pipeline.AssetTypeSynapseQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeMsSQLSeed) || s.WillRunTaskOfType(pipeline.AssetTypeSynapseSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeMsSQLQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeSynapseQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeMsSQLTableSensor) || s.WillRunTaskOfType(pipeline.AssetTypeSynapseTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeMsSQLSource) || s.WillRunTaskOfType(pipeline.AssetTypeSynapseSource) {
		msOperator := mssql.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     mssql.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		synapseOperator := synapse.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializerList{
			Mat:     synapse.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)

		msCheckRunner := mssql.NewColumnCheckOperator(conn)
		synapseCheckRunner := synapse.NewColumnCheckOperator(conn)

		msQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		synapseQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)

		msTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		synapseTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeMsSQLQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(msOperator, conn)
		mainExecutors[pipeline.AssetTypeMsSQLQuery][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
		mainExecutors[pipeline.AssetTypeMsSQLQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSynapseQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(synapseOperator, conn)
		mainExecutors[pipeline.AssetTypeSynapseQuery][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMsSQLSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeMsSQLSeed][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
		mainExecutors[pipeline.AssetTypeMsSQLSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMsSQLQuerySensor][scheduler.TaskInstanceTypeMain] = msQuerySensor
		mainExecutors[pipeline.AssetTypeMsSQLQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
		mainExecutors[pipeline.AssetTypeMsSQLQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMsSQLTableSensor][scheduler.TaskInstanceTypeMain] = msTableSensor
		mainExecutors[pipeline.AssetTypeMsSQLTableSensor][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
		mainExecutors[pipeline.AssetTypeMsSQLTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSynapseTableSensor][scheduler.TaskInstanceTypeMain] = synapseTableSensor
		mainExecutors[pipeline.AssetTypeSynapseTableSensor][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeSynapseQuerySensor][scheduler.TaskInstanceTypeMain] = synapseQuerySensor
		mainExecutors[pipeline.AssetTypeSynapseQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeMsSQLSource][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
		mainExecutors[pipeline.AssetTypeMsSQLSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseSource][scheduler.TaskInstanceTypeColumnCheck] = synapseCheckRunner
		mainExecutors[pipeline.AssetTypeSynapseSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// we set the Python runners to run the checks on MsSQL
		if estimateCustomCheckType == pipeline.AssetTypeMsSQLQuery || estimateCustomCheckType == pipeline.AssetTypeSynapseQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = msCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeVerticaQuery) || estimateCustomCheckType == pipeline.AssetTypeVerticaQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeVerticaSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeVerticaQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeVerticaTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeVerticaSource) {
		verticaOperator := vertica.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     vertica.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		verticaCheckRunner := vertica.NewColumnCheckOperator(conn)
		verticaQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		verticaTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeVerticaQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(verticaOperator, conn)
		mainExecutors[pipeline.AssetTypeVerticaQuery][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
		mainExecutors[pipeline.AssetTypeVerticaQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeVerticaSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeVerticaSeed][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
		mainExecutors[pipeline.AssetTypeVerticaSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeVerticaQuerySensor][scheduler.TaskInstanceTypeMain] = verticaQuerySensor
		mainExecutors[pipeline.AssetTypeVerticaQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
		mainExecutors[pipeline.AssetTypeVerticaQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeVerticaTableSensor][scheduler.TaskInstanceTypeMain] = verticaTableSensor
		mainExecutors[pipeline.AssetTypeVerticaTableSensor][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
		mainExecutors[pipeline.AssetTypeVerticaTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeVerticaSource][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
		mainExecutors[pipeline.AssetTypeVerticaSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeVerticaQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = verticaCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}

	//nolint: dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeFabricQuery) || s.WillRunTaskOfType(pipeline.AssetTypeFabricQueryLegacy) ||
		estimateCustomCheckType == pipeline.AssetTypeFabricQuery || estimateCustomCheckType == pipeline.AssetTypeFabricQueryLegacy ||
		s.WillRunTaskOfType(pipeline.AssetTypeFabricSeed) || s.WillRunTaskOfType(pipeline.AssetTypeFabricSeedLegacy) ||
		s.WillRunTaskOfType(pipeline.AssetTypeFabricQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeFabricQuerySensorLegacy) ||
		s.WillRunTaskOfType(pipeline.AssetTypeFabricTableSensor) || s.WillRunTaskOfType(pipeline.AssetTypeFabricTableSensorLegacy) ||
		s.WillRunTaskOfType(pipeline.AssetTypeFabricSource) {
		fabricOperator := autocreate.Wrap(fabric.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     fabric.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser), conn)

		fabricCheckRunner := fabric.NewColumnCheckOperator(conn)

		fabricQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		fabricTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeFabricQuery][scheduler.TaskInstanceTypeMain] = fabricOperator
		mainExecutors[pipeline.AssetTypeFabricQuery][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQueryLegacy][scheduler.TaskInstanceTypeMain] = fabricOperator
		mainExecutors[pipeline.AssetTypeFabricQueryLegacy][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQueryLegacy][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeFabricSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeFabricSeed][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeFabricSeedLegacy][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeFabricSeedLegacy][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricSeedLegacy][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeFabricQuerySensor][scheduler.TaskInstanceTypeMain] = fabricQuerySensor
		mainExecutors[pipeline.AssetTypeFabricQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQuerySensorLegacy][scheduler.TaskInstanceTypeMain] = fabricQuerySensor
		mainExecutors[pipeline.AssetTypeFabricQuerySensorLegacy][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricQuerySensorLegacy][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeFabricTableSensor][scheduler.TaskInstanceTypeMain] = fabricTableSensor
		mainExecutors[pipeline.AssetTypeFabricTableSensor][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		mainExecutors[pipeline.AssetTypeFabricTableSensorLegacy][scheduler.TaskInstanceTypeMain] = fabricTableSensor
		mainExecutors[pipeline.AssetTypeFabricTableSensorLegacy][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricTableSensorLegacy][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeFabricSource][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
		mainExecutors[pipeline.AssetTypeFabricSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeFabricQuery || estimateCustomCheckType == pipeline.AssetTypeFabricQueryLegacy {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = fabricCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}

	//nolint:dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeDatabricksQuery) || estimateCustomCheckType == pipeline.AssetTypeDatabricksQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeDatabricksSeed) || s.WillRunTaskOfType(pipeline.AssetTypeDatabricksSource) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDatabricksQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeDatabricksTableSensor) {
		databricksOperator := databricks.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializerList{
			Mat:     databricks.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		databricksCheckRunner := databricks.NewColumnCheckOperator(conn)
		databricksQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		databricksTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		registerDatabricksExecutors(mainExecutors, databricksExecutorSet{
			main:        autocreate.Wrap(databricksOperator, conn),
			check:       databricksCheckRunner,
			customCheck: customCheckRunner,
			seed:        seedOperator,
			querySensor: databricksQuerySensor,
			tableSensor: databricksTableSensor,
		}, estimateCustomCheckType == pipeline.AssetTypeDatabricksQuery)
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeIngestr) || estimateCustomCheckType == pipeline.AssetTypeIngestr {
		ingestrOperator, err := ingestr.NewBasicOperator(conn, renderer)
		if err != nil {
			return nil, err
		}
		ingestrCheckRunner := ingestr.NewColumnCheckOperator(&mainExecutors)
		ingestrCustomCheckRunner := ingestr.NewCustomCheckOperator(&mainExecutors)
		ingestrMetadataPushRunner := ingestr.NewMetadataPushOperator(&mainExecutors, conn)

		mainExecutors[pipeline.AssetTypeIngestr][scheduler.TaskInstanceTypeMain] = ingestrOperator
		mainExecutors[pipeline.AssetTypeIngestr][scheduler.TaskInstanceTypeColumnCheck] = ingestrCheckRunner
		mainExecutors[pipeline.AssetTypeIngestr][scheduler.TaskInstanceTypeCustomCheck] = ingestrCustomCheckRunner
		mainExecutors[pipeline.AssetTypeIngestr][scheduler.TaskInstanceTypeMetadataPush] = ingestrMetadataPushRunner
	}

	//nolint:dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeAthenaQuery) || estimateCustomCheckType == pipeline.AssetTypeAthenaQuery || s.WillRunTaskOfType(pipeline.AssetTypeAthenaSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeAthenaTableSensor) || s.WillRunTaskOfType(pipeline.AssetTypeAthenaSQLSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeAthenaSource) {
		athenaOperator := athena.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializerListWithLocation{
			Mat:     athena.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		athenaCheckRunner := athena.NewColumnCheckOperator(conn)
		athenaCustomCheckRunner := athena.NewCustomCheckOperator(conn, renderer)
		athenaTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		athenaQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)

		mainExecutors[pipeline.AssetTypeAthenaQuery][scheduler.TaskInstanceTypeMain] = athena.WrapAutocreate(athenaOperator, conn)
		mainExecutors[pipeline.AssetTypeAthenaQuery][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
		mainExecutors[pipeline.AssetTypeAthenaQuery][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner

		mainExecutors[pipeline.AssetTypeAthenaSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeAthenaSeed][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
		mainExecutors[pipeline.AssetTypeAthenaSeed][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner

		mainExecutors[pipeline.AssetTypeAthenaTableSensor][scheduler.TaskInstanceTypeMain] = athenaTableSensor
		mainExecutors[pipeline.AssetTypeAthenaTableSensor][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
		mainExecutors[pipeline.AssetTypeAthenaTableSensor][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner

		mainExecutors[pipeline.AssetTypeAthenaSQLSensor][scheduler.TaskInstanceTypeMain] = athenaQuerySensor
		mainExecutors[pipeline.AssetTypeAthenaSQLSensor][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
		mainExecutors[pipeline.AssetTypeAthenaSQLSensor][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeAthenaSource][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
		mainExecutors[pipeline.AssetTypeAthenaSource][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeAthenaQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = athenaCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = athenaCustomCheckRunner
		}
	}

	//nolint:dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeDuckDBQuery) || estimateCustomCheckType == pipeline.AssetTypeDuckDBQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeDuckDBSeed) || s.WillRunTaskOfType(pipeline.AssetTypeDuckDBQuerySensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDuckDBSource) {
		// The DuckDB materializer wraps hooks itself so they run after the
		// asset's session setup (extensions, settings, attach).
		duckDBMaterializer := duck.NewMaterializer(fullRefresh)
		duckDBMaterializer.Hoister = hoister
		duckDBOperator := duck.NewBasicOperator(conn, wholeFileExtractor, duckDBMaterializer, parser)
		// Checks run with the asset's duckdb session setup so they can see attached databases.
		duckDBCheckRunner := duck.WithAssetSession(duck.NewColumnCheckOperator(conn))
		duckDBCustomCheckRunner := duck.WithAssetSession(customCheckRunner)
		duckDBQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)

		mainExecutors[pipeline.AssetTypeDuckDBQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(duckDBOperator, conn)
		mainExecutors[pipeline.AssetTypeDuckDBQuery][scheduler.TaskInstanceTypeColumnCheck] = duckDBCheckRunner
		mainExecutors[pipeline.AssetTypeDuckDBQuery][scheduler.TaskInstanceTypeCustomCheck] = duckDBCustomCheckRunner

		mainExecutors[pipeline.AssetTypeDuckDBSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeDuckDBSeed][scheduler.TaskInstanceTypeColumnCheck] = duckDBCheckRunner
		mainExecutors[pipeline.AssetTypeDuckDBSeed][scheduler.TaskInstanceTypeCustomCheck] = duckDBCustomCheckRunner

		mainExecutors[pipeline.AssetTypeDuckDBQuerySensor][scheduler.TaskInstanceTypeMain] = duckDBQuerySensor
		mainExecutors[pipeline.AssetTypeDuckDBQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = duckDBCheckRunner
		mainExecutors[pipeline.AssetTypeDuckDBQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = duckDBCustomCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeDuckDBSource][scheduler.TaskInstanceTypeColumnCheck] = duckDBCheckRunner
		mainExecutors[pipeline.AssetTypeDuckDBSource][scheduler.TaskInstanceTypeCustomCheck] = duckDBCustomCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeDuckDBQuery {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = duckDBCheckRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = duckDBCustomCheckRunner
		}
	}

	//nolint:dupl
	if s.WillRunTaskOfType(pipeline.AssetTypeClickHouse) || estimateCustomCheckType == pipeline.AssetTypeClickHouse ||
		s.WillRunTaskOfType(pipeline.AssetTypeClickHouseSeed) || s.WillRunTaskOfType(pipeline.AssetTypeClickHouseQuerySensor) || s.WillRunTaskOfType(pipeline.AssetTypeClickHouseTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeClickHouseSource) {
		clickHouseOperator := clickhouse.NewBasicOperator(conn, wholeFileExtractor, fullRefresh, hoister, parser)
		checkRunner := clickhouse.NewColumnCheckOperator(conn)
		clickHouseQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		clickHouseTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeClickHouse][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(clickHouseOperator, conn)
		mainExecutors[pipeline.AssetTypeClickHouse][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
		mainExecutors[pipeline.AssetTypeClickHouse][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeClickHouseSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeClickHouseSeed][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
		mainExecutors[pipeline.AssetTypeClickHouseSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeClickHouseQuerySensor][scheduler.TaskInstanceTypeMain] = clickHouseQuerySensor
		mainExecutors[pipeline.AssetTypeClickHouseQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
		mainExecutors[pipeline.AssetTypeClickHouseQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeClickHouseTableSensor][scheduler.TaskInstanceTypeMain] = clickHouseTableSensor
		mainExecutors[pipeline.AssetTypeClickHouseTableSensor][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
		mainExecutors[pipeline.AssetTypeClickHouseTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeClickHouseSource][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
		mainExecutors[pipeline.AssetTypeClickHouseSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		if estimateCustomCheckType == pipeline.AssetTypeClickHouse {
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeColumnCheck] = checkRunner
			mainExecutors[pipeline.AssetTypePython][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
		}
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeTableauDatasource) {
		tableauOperator := tableau.NewBasicOperator(conn)
		mainExecutors[pipeline.AssetTypeTableauDatasource][scheduler.TaskInstanceTypeMain] = tableauOperator
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeTableauWorkbook) {
		tableauOperator := tableau.NewBasicOperator(conn)
		mainExecutors[pipeline.AssetTypeTableauWorkbook][scheduler.TaskInstanceTypeMain] = tableauOperator
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeTableau) {
		tableauOperator := tableau.NewBasicOperator(conn)
		mainExecutors[pipeline.AssetTypeTableau][scheduler.TaskInstanceTypeMain] = tableauOperator
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeQuicksightDataset) || s.WillRunTaskOfType(pipeline.AssetTypeQuicksightDashboard) {
		qsOperator := qs.NewBasicOperator(conn)
		mainExecutors[pipeline.AssetTypeQuicksightDataset][scheduler.TaskInstanceTypeMain] = qsOperator
		mainExecutors[pipeline.AssetTypeQuicksightDashboard][scheduler.TaskInstanceTypeMain] = qsOperator
	}

	emrServerlessAssetTypes := []pipeline.AssetType{
		pipeline.AssetTypeEMRServerlessSpark,
		pipeline.AssetTypeEMRServerlessPyspark,
	}

	for _, typ := range emrServerlessAssetTypes {
		if s.WillRunTaskOfType(typ) {
			emrServerlessOperator, err := emr_serverless.NewBasicOperator(conn, jinjaVariables)
			emrCheckRunner := emr_serverless.NewColumnCheckOperator(conn)
			emrCustomCheckRunner := emr_serverless.NewCustomCheckOperator(conn, renderer)
			if err != nil {
				return nil, err
			}
			mainExecutors[typ][scheduler.TaskInstanceTypeMain] = emrServerlessOperator
			mainExecutors[typ][scheduler.TaskInstanceTypeColumnCheck] = emrCheckRunner
			mainExecutors[typ][scheduler.TaskInstanceTypeCustomCheck] = emrCustomCheckRunner
		}
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeDataprocServerlessPyspark) {
		dataprocServerlessOperator, err := dataprocserverless.NewBasicOperator(conn, jinjaVariables)
		if err != nil {
			return nil, err
		}
		mainExecutors[pipeline.AssetTypeDataprocServerlessPyspark][scheduler.TaskInstanceTypeMain] = dataprocServerlessOperator
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeS3KeySensor) {
		s3KeySensor := s3.NewKeySensor(conn, sensorMode)
		mainExecutors[pipeline.AssetTypeS3KeySensor][scheduler.TaskInstanceTypeMain] = s3KeySensor
	}

	gcsSensorTypes := []pipeline.AssetType{
		pipeline.AssetTypeGCSObjectSensor,
		pipeline.AssetTypeGCSPrefixSensor,
		pipeline.AssetTypeGCSPrefixSensorLegacy,
	}
	for _, typ := range gcsSensorTypes {
		if s.WillRunTaskOfType(typ) {
			mainExecutors[typ][scheduler.TaskInstanceTypeMain] = gcs.NewObjectSensor(conn, sensorMode)
		}
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeMySQLQuery) ||
		estimateCustomCheckType == pipeline.AssetTypeMySQLQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeMySQLSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeMySQLQuerySensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeMySQLTableSensor) {
		mysqlOperator := mysql.NewBasicOperator(conn, wholeFileExtractor, pipeline.HookWrapperMaterializer{
			Mat:     mysql.NewMaterializer(fullRefresh),
			Hoister: hoister,
		}, parser)
		mysqlCheckRunner := mysql.NewColumnCheckOperator(conn)
		mysqlQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		mysqlTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)

		mainExecutors[pipeline.AssetTypeMySQLQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(mysqlOperator, conn)
		mainExecutors[pipeline.AssetTypeMySQLQuery][scheduler.TaskInstanceTypeColumnCheck] = mysqlCheckRunner
		mainExecutors[pipeline.AssetTypeMySQLQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMySQLSeed][scheduler.TaskInstanceTypeMain] = seedOperator
		mainExecutors[pipeline.AssetTypeMySQLSeed][scheduler.TaskInstanceTypeColumnCheck] = mysqlCheckRunner
		mainExecutors[pipeline.AssetTypeMySQLSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMySQLQuerySensor][scheduler.TaskInstanceTypeMain] = mysqlQuerySensor
		mainExecutors[pipeline.AssetTypeMySQLQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = mysqlCheckRunner
		mainExecutors[pipeline.AssetTypeMySQLQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeMySQLTableSensor][scheduler.TaskInstanceTypeMain] = mysqlTableSensor
		mainExecutors[pipeline.AssetTypeMySQLTableSensor][scheduler.TaskInstanceTypeColumnCheck] = mysqlCheckRunner
		mainExecutors[pipeline.AssetTypeMySQLTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeDorisQuery) ||
		estimateCustomCheckType == pipeline.AssetTypeDorisQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeDorisSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDorisQuerySensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDorisTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeDorisSource) {
		dorisOperator := doris.NewBasicOperator(conn, wholeFileExtractor, fullRefresh, hoister, parser)
		dorisCheckRunner := doris.NewColumnCheckOperator(conn)
		dorisQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		dorisTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		dorisSeedOperator := doris.NewSeedOperator(conn, renderer)

		mainExecutors[pipeline.AssetTypeDorisQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(dorisOperator, conn)
		mainExecutors[pipeline.AssetTypeDorisQuery][scheduler.TaskInstanceTypeColumnCheck] = dorisCheckRunner
		mainExecutors[pipeline.AssetTypeDorisQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeDorisSeed][scheduler.TaskInstanceTypeMain] = dorisSeedOperator
		mainExecutors[pipeline.AssetTypeDorisSeed][scheduler.TaskInstanceTypeColumnCheck] = dorisCheckRunner
		mainExecutors[pipeline.AssetTypeDorisSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeDorisQuerySensor][scheduler.TaskInstanceTypeMain] = dorisQuerySensor
		mainExecutors[pipeline.AssetTypeDorisQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = dorisCheckRunner
		mainExecutors[pipeline.AssetTypeDorisQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeDorisTableSensor][scheduler.TaskInstanceTypeMain] = dorisTableSensor
		mainExecutors[pipeline.AssetTypeDorisTableSensor][scheduler.TaskInstanceTypeColumnCheck] = dorisCheckRunner
		mainExecutors[pipeline.AssetTypeDorisTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeDorisSource][scheduler.TaskInstanceTypeColumnCheck] = dorisCheckRunner
		mainExecutors[pipeline.AssetTypeDorisSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeStarRocksQuery) ||
		estimateCustomCheckType == pipeline.AssetTypeStarRocksQuery ||
		s.WillRunTaskOfType(pipeline.AssetTypeStarRocksSeed) ||
		s.WillRunTaskOfType(pipeline.AssetTypeStarRocksQuerySensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeStarRocksTableSensor) ||
		s.WillRunTaskOfType(pipeline.AssetTypeStarRocksSource) {
		starRocksOperator := starrocks.NewBasicOperator(conn, wholeFileExtractor, fullRefresh, hoister, parser)
		starRocksCheckRunner := starrocks.NewColumnCheckOperator(conn)
		starRocksQuerySensor := ansisql.NewQuerySensor(conn, wholeFileExtractor, sensorMode)
		starRocksTableSensor := ansisql.NewTableSensor(conn, sensorMode, wholeFileExtractor)
		starRocksSeedOperator := starrocks.NewSeedOperator(conn, renderer)

		mainExecutors[pipeline.AssetTypeStarRocksQuery][scheduler.TaskInstanceTypeMain] = autocreate.Wrap(starRocksOperator, conn)
		mainExecutors[pipeline.AssetTypeStarRocksQuery][scheduler.TaskInstanceTypeColumnCheck] = starRocksCheckRunner
		mainExecutors[pipeline.AssetTypeStarRocksQuery][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeStarRocksSeed][scheduler.TaskInstanceTypeMain] = starRocksSeedOperator
		mainExecutors[pipeline.AssetTypeStarRocksSeed][scheduler.TaskInstanceTypeColumnCheck] = starRocksCheckRunner
		mainExecutors[pipeline.AssetTypeStarRocksSeed][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeStarRocksQuerySensor][scheduler.TaskInstanceTypeMain] = starRocksQuerySensor
		mainExecutors[pipeline.AssetTypeStarRocksQuerySensor][scheduler.TaskInstanceTypeColumnCheck] = starRocksCheckRunner
		mainExecutors[pipeline.AssetTypeStarRocksQuerySensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		mainExecutors[pipeline.AssetTypeStarRocksTableSensor][scheduler.TaskInstanceTypeMain] = starRocksTableSensor
		mainExecutors[pipeline.AssetTypeStarRocksTableSensor][scheduler.TaskInstanceTypeColumnCheck] = starRocksCheckRunner
		mainExecutors[pipeline.AssetTypeStarRocksTableSensor][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner

		// Source assets don't execute, but their checks still query the existing table.
		mainExecutors[pipeline.AssetTypeStarRocksSource][scheduler.TaskInstanceTypeColumnCheck] = starRocksCheckRunner
		mainExecutors[pipeline.AssetTypeStarRocksSource][scheduler.TaskInstanceTypeCustomCheck] = customCheckRunner
	}

	if s.WillRunTaskOfType(pipeline.AssetTypeAgentClaudeCode) {
		claudeCodeOperator := claudecode.NewClaudeCodeOperator(renderer)
		mainExecutors[pipeline.AssetTypeAgentClaudeCode][scheduler.TaskInstanceTypeMain] = claudeCodeOperator
	}

	return mainExecutors, nil
}

func isPathReferencingAsset(p string) bool {
	// Check if the path matches any of the pipeline definition file names
	for _, pipelineDefinitionfile := range PipelineDefinitionFiles {
		if strings.HasSuffix(p, pipelineDefinitionfile) {
			return false
		}
	}

	// Return true only if it's not a directory
	return !isDir(p)
}

func isDir(path string) bool {
	fileInfo, err := os.Stat(path)
	if err != nil {
		return false
	}

	return fileInfo.IsDir()
}

type clearFileWriter struct {
	file *os.File
	m    sync.Mutex
}

func (c *clearFileWriter) Write(p []byte) (int, error) {
	c.m.Lock()
	defer c.m.Unlock()
	_, err := c.file.Write([]byte(Clean(string(p))))
	return len(p), err
}

// generateLogFileName creates a log file name for multiple selected assets.
// If the combined name would exceed filesystem limits (255 bytes), it uses a hash instead.
func generateLogFileName(runID, pipelineName string, assets []*pipeline.Asset) string {
	const maxFileNameLength = 196 // 200 - 4 for ".log" extension

	assetNames := make([]string, len(assets))
	for i, asset := range assets {
		assetNames[i] = asset.Name
	}

	// Try the full name first
	fullName := fmt.Sprintf("%s__%s__%s", runID, pipelineName, strings.Join(assetNames, "_"))
	if len(fullName) <= maxFileNameLength {
		return fullName
	}

	// If too long, use a hash of the asset names with a count indicator
	hash := sha256.Sum256([]byte(strings.Join(assetNames, "_")))
	shortHash := hex.EncodeToString(hash[:8]) // 16 hex chars
	return fmt.Sprintf("%s__%s__%d_assets_%s", runID, pipelineName, len(assets), shortHash)
}

// lazySecretMasker is a connection manager that masks each vault connection's
// secrets as it reads them, so they need not be read before the run starts.
type lazySecretMasker interface {
	MaskSecretsWith(masker *mask.Masker)
}

// collectRunSecrets collects inline secrets from every configured connection, plus
// full secrets (incl. credential-file contents) for each connection the given assets
// use, so other connections' files are never read. When connMgr masks vault
// connections itself, those are left to it: reading them here would contact the
// vault for connections the run may never open.
// unreadable lists set-but-unreadable files.
func collectRunSecrets(p *pipeline.Pipeline, assets []*pipeline.Asset, cfg *config.Config, connMgr config.ConnectionDetailsGetter) (secrets, unreadable []string) {
	if cfg != nil && cfg.SelectedEnvironment != nil {
		secrets = append(secrets, mask.InlineSensitiveValues(cfg.SelectedEnvironment.Connections)...)
	}
	if p == nil || connMgr == nil {
		return secrets, unreadable
	}
	_, masksVaultLazily := connMgr.(lazySecretMasker)
	seen := map[string]bool{}
	for _, asset := range assets {
		names, err := p.GetAllConnectionNamesForAsset(asset)
		if err != nil {
			continue
		}
		for _, name := range names {
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			if masksVaultLazily && cfg != nil && cfg.UsesExternalVault(name) {
				continue
			}
			v, u := mask.SensitiveValues(connMgr.GetConnectionDetails(name))
			secrets = append(secrets, v...)
			unreadable = append(unreadable, u...)
		}
	}
	return secrets, unreadable
}

// logOutput redirects os.Stdout/os.Stderr through a masking sink; a non-empty logPath
// also tees to that file. terminalWriter: nil = os.Stdout, io.Discard = suppress (TUI).
func logOutput(logPath string, terminalWriter io.Writer, masker *mask.Masker) (func(), error) {
	if terminalWriter == nil {
		terminalWriter = os.Stdout
	}

	var f *os.File
	sinkTarget := terminalWriter
	if logPath != "" {
		if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil { //nolint:gosec // G703: local CLI log path derives from the caller-owned environment and pipeline.
			return nil, errors.Wrap(err, "failed to create log directory")
		}
		// open read/write | create if not exist | truncate at open
		var err error
		f, err = os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644) //nolint:gosec // G703: local CLI log path derives from the caller-owned environment and pipeline.
		if err != nil {
			return nil, errors.Wrap(err, "failed to open log file")
		}
		// tee terminal output and the log file
		sinkTarget = io.MultiWriter(terminalWriter, &clearFileWriter{f, sync.Mutex{}})
	}

	// when masking is enabled, redact credentials before they reach the terminal
	// or the log file; everything written during the run funnels through this sink.
	sink := sinkTarget
	var lineMasker *mask.LineWriter
	if masker != nil {
		lineMasker = masker.Writer(sinkTarget)
		sink = lineMasker
	}

	// get pipe reader and writer | writes to pipe writer come out pipe reader
	r, w, err := os.Pipe()
	if err != nil {
		return nil, errors.Wrap(err, "failed to create log pipe")
	}

	// replace stdout,stderr with pipe writer | all writes to stdout, stderr will go through pipe instead (fmt.print, log)
	os.Stdout = w
	os.Stderr = w

	// writes with log.Print should also write through the (masked) sink
	log.SetOutput(sink)

	// create channel to control exit | will block until all copies are finished
	exit := make(chan bool)

	go func() {
		// copy all reads from pipe to the sink, which writes to stdout and file
		_, err := io.Copy(sink, r)
		if err != nil {
			panic(err)
		}
		// emit any buffered partial line before signaling exit
		if lineMasker != nil {
			_ = lineMasker.Flush()
		}
		// when r or w is closed copy will finish and true will be sent to channel
		exit <- true
	}()

	// function to be deferred in main until program exits
	return func() {
		// close writer then block on exit channel | lets the sink finish writing before exit
		_ = w.Close()
		<-exit
		// close file after all writes have finished
		if f != nil {
			_ = f.Close()
		}
	}, nil
}

const ansi = "[\u001B\u009B][[\\]()#;?]*(?:(?:(?:[a-zA-Z\\d]*(?:;[a-zA-Z\\d]*)*)?\u0007)|(?:(?:\\d{1,4}(?:;\\d{0,4})*)?[\\dA-PRZcf-ntqry=><~]))"

var re = regexp.MustCompile(ansi)

func Clean(str string) string {
	return re.ReplaceAllString(str, "")
}

func sendTelemetry(s *scheduler.Scheduler, c *cli.Command) {
	assetStats := make(map[string]int)
	for _, asset := range s.GetTaskInstancesByStatus(scheduler.Pending) {
		_, ok := assetStats[string(asset.GetAsset().Type)]
		if !ok {
			assetStats[string(asset.GetAsset().Type)] = 0
		}
		assetStats[string(asset.GetAsset().Type)]++
	}

	telemetry.SendEventWithAssetStats("run_assets", assetStats, c)
}

type Filter struct {
	IncludeTag         string   // Tag to include assets (from `--tag`)
	OnlyTaskTypes      []string // Task types to include (from `--only`)
	IncludeDownstream  bool     // Whether to include downstream tasks (from `--downstream`)
	PushMetaData       bool
	SingleTask         *pipeline.Asset   // Single asset (from running asset file directly)
	SelectedAssets     []*pipeline.Asset // Multiple assets specified as positional arguments
	ModifiedAssets     []*pipeline.Asset // Assets whose files have been modified vs default branch (from `--modified`)
	Selector           string
	ExcludeTag         string
	ExcludeTags        []string
	StreamMode         bool // Whether this is a streaming run (from `--stream`)
	selectedBySelector bool
	singleCheckID      scheduler.CheckUniqueID // ID of the single check to run, if any
}

func SkipAllTasksIfSingleCheck(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.singleCheckID.ID == "" {
		return nil
	}
	s.MarkAll(scheduler.Skipped)
	err := s.MarkCheckInstancesByID(f.singleCheckID.ID, f.singleCheckID.Asset, scheduler.Pending)
	if err != nil {
		return err
	}
	return nil
}

func HandleModifiedAssets(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if len(f.ModifiedAssets) == 0 {
		return nil
	}

	// Cannot use with single asset mode
	if f.SingleTask != nil {
		return errors.New("cannot use --modified when running a single asset file directly")
	}

	// Cannot use with tags
	if f.IncludeTag != "" {
		return errors.New("cannot use --modified with --tag flag")
	}

	// Cannot use with selected assets
	if len(f.SelectedAssets) > 0 {
		return errors.New("cannot use --modified when specifying assets")
	}

	// Mark all as skipped first
	s.MarkAll(scheduler.Skipped)

	// Mark modified assets as pending
	for _, asset := range f.ModifiedAssets {
		s.MarkAsset(asset, scheduler.Pending, f.IncludeDownstream)
	}

	// Handle exclude-tag if specified
	excludeTags, missingExcludeTags := existingExcludeTags(f.excludeTags(), p)
	warnMissingExcludeTags(missingExcludeTags)
	for _, tag := range excludeTags {
		s.MarkByTag(tag, scheduler.Skipped, false)
	}

	return nil
}

func HandleMultipleAssets(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if len(f.SelectedAssets) == 0 {
		return nil
	}

	// Cannot use with single asset mode
	if f.SingleTask != nil {
		return errors.New("cannot specify multiple assets when running a single asset file directly")
	}

	// Cannot use with tags
	if f.IncludeTag != "" {
		return errors.New("cannot specify assets with --tag flag")
	}

	// Mark all as skipped first
	s.MarkAll(scheduler.Skipped)

	// Mark selected assets as pending
	for _, asset := range f.SelectedAssets {
		s.MarkAsset(asset, scheduler.Pending, f.IncludeDownstream)
	}

	// Handle exclude-tag if specified
	excludeTags, missingExcludeTags := existingExcludeTags(f.excludeTags(), p)
	if len(excludeTags) > 0 {
		if !f.IncludeDownstream && !f.selectedBySelector {
			return errors.New("when specifying assets with --exclude-tag, you must also use --downstream flag")
		}
		warnMissingExcludeTags(missingExcludeTags)
		for _, tag := range excludeTags {
			s.MarkByTag(tag, scheduler.Skipped, false)
		}
	} else {
		warnMissingExcludeTags(missingExcludeTags)
	}

	return nil
}

func HandleSingleTask(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.SingleTask == nil {
		// Allow downstream with selected assets or modified assets, but not for whole pipeline
		if f.IncludeDownstream && len(f.SelectedAssets) == 0 && len(f.ModifiedAssets) == 0 {
			return errors.New("cannot use the --downstream flag when running the whole pipeline")
		}
		return nil
	}

	// Cannot use with multiple assets
	if len(f.SelectedAssets) > 0 {
		return errors.New("cannot specify multiple assets when running a single asset file directly")
	}

	s.MarkAll(scheduler.Skipped)
	found := s.MarkAsset(f.SingleTask, scheduler.Pending, f.IncludeDownstream)
	if !found {
		return fmt.Errorf("asset '%s' was not found among the pipeline's scheduled task instances; the asset name in the file may have been transformed differently during pipeline construction", f.SingleTask.Name)
	}
	if f.IncludeTag != "" {
		return errors.New("you cannot use the '--tag' flag when running a single asset")
	}
	excludeTags, missingExcludeTags := existingExcludeTags(f.excludeTags(), p)
	if len(excludeTags) > 0 {
		if !f.IncludeDownstream {
			return errors.New("when running a single asset with '--exclude-tag', you must also use the '--downstream' flag")
		}
		warnMissingExcludeTags(missingExcludeTags)
		for _, tag := range excludeTags {
			s.MarkByTag(tag, scheduler.Skipped, false)
		}
	} else {
		warnMissingExcludeTags(missingExcludeTags)
	}
	return nil
}

func HandleIncludeTags(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.IncludeTag == "" {
		return nil
	}

	// Cannot use with multiple assets
	if len(f.SelectedAssets) > 0 {
		return errors.New("cannot use --tag flag when specifying assets")
	}

	s.MarkAll(scheduler.Skipped)
	includedAssets := p.GetAssetsByTag(f.IncludeTag)
	if len(includedAssets) == 0 {
		return fmt.Errorf("no assets found with include tag '%s'", f.IncludeTag)
	}
	s.MarkByTag(f.IncludeTag, scheduler.Pending, false)

	return nil
}

func HandleExcludeTags(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.SingleTask != nil || len(f.SelectedAssets) > 0 || len(f.ModifiedAssets) > 0 {
		return nil
	}
	excludeTags, missingExcludeTags := existingExcludeTags(f.excludeTags(), p)
	warnMissingExcludeTags(missingExcludeTags)
	for _, tag := range excludeTags {
		s.MarkByTag(tag, scheduler.Skipped, false)
	}

	return nil
}

func (f *Filter) excludeTags() []string {
	tags := make([]string, 0, len(f.ExcludeTags)+1)
	if f.ExcludeTag != "" {
		tags = append(tags, f.ExcludeTag)
	}
	tags = append(tags, f.ExcludeTags...)

	seen := make(map[string]struct{}, len(tags))
	unique := make([]string, 0, len(tags))
	for _, tag := range tags {
		if tag == "" {
			continue
		}
		if _, ok := seen[tag]; ok {
			continue
		}
		seen[tag] = struct{}{}
		unique = append(unique, tag)
	}
	return unique
}

func existingExcludeTags(tags []string, p *pipeline.Pipeline) ([]string, []string) {
	existing := make([]string, 0, len(tags))
	missing := make([]string, 0, len(tags))
	for _, tag := range tags {
		excludedAssets := p.GetAssetsByTag(tag)
		if len(excludedAssets) > 0 {
			existing = append(existing, tag)
			continue
		}
		missing = append(missing, tag)
	}
	return existing, missing
}

func warnMissingExcludeTags(tags []string) {
	for _, tag := range tags {
		warningPrinter.Printf("Warning: no assets found with exclude tag '%s'; continuing without excluding any assets.\n", tag)
	}
}

func FilterTaskTypes(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.PushMetaData {
		p.MetadataPush.Global = true
	}
	if len(f.OnlyTaskTypes) > 0 {
		for _, taskType := range f.OnlyTaskTypes {
			if taskType != "main" && taskType != "checks" && taskType != "push-metadata" {
				return fmt.Errorf("invalid value for '--only' flag: '%s', available values are 'main', 'checks', and 'push-metadata'", taskType)
			}
		}

		runMain := slices.Contains(f.OnlyTaskTypes, "main")
		runChecks := slices.Contains(f.OnlyTaskTypes, "checks")
		runPushMetadata := slices.Contains(f.OnlyTaskTypes, "push-metadata")

		if !runMain {
			s.MarkPendingInstancesByType(scheduler.TaskInstanceTypeMain, scheduler.Skipped)
		}
		if !runChecks {
			s.MarkPendingInstancesByType(scheduler.TaskInstanceTypeColumnCheck, scheduler.Skipped)
			s.MarkPendingInstancesByType(scheduler.TaskInstanceTypeCustomCheck, scheduler.Skipped)
		}
		if !runPushMetadata {
			s.MarkPendingInstancesByType(scheduler.TaskInstanceTypeMetadataPush, scheduler.Skipped)
		}
	}
	return nil
}

func SkipDisabledAssets(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	for _, asset := range p.Assets {
		enabled, err := asset.EnabledValue()
		if err != nil {
			return errors.Wrapf(err, "failed to resolve enabled for asset %q", asset.Name)
		}

		if enabled {
			continue
		}

		s.MarkAsset(asset, scheduler.Skipped, false)
	}

	return nil
}

// SkipStreamingAssets keeps continuously-running streaming assets out of a normal
// batch run: they never terminate, so a batch run that included one would hang.
// They are launched instead with `bruin run --stream <asset>`. In streaming mode
// this is a no-op, since the single streaming asset is the intended target.
func SkipStreamingAssets(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	if f.StreamMode {
		return nil
	}

	skipped := 0
	for _, asset := range p.Assets {
		if !ingestr.IsStreamingAsset(asset) {
			continue
		}
		if s.MarkAsset(asset, scheduler.Skipped, false) {
			skipped++
		}
	}

	if skipped > 0 {
		warningPrinter.Printf("Excluded %d streaming asset(s) from this run; launch one with `bruin run --stream <asset>`.\n", skipped)
	}

	return nil
}

type FilterMutator func(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error

func ApplyAllFilters(ctx context.Context, f *Filter, s *scheduler.Scheduler, p *pipeline.Pipeline) error {
	s.MarkAll(scheduler.Pending)

	funcs := []FilterMutator{
		HandleModifiedAssets, // Check for modified assets first
		HandleMultipleAssets, // Check for multiple assets
		HandleSingleTask,     // Then single asset
		HandleIncludeTags,    // Then tags
		HandleExcludeTags,
		FilterTaskTypes,
		SkipAllTasksIfSingleCheck,
		SkipDisabledAssets,
		SkipStreamingAssets,
	}

	for _, filterFunc := range funcs {
		if err := filterFunc(ctx, f, s, p); err != nil {
			return err
		}
	}
	return nil
}

type assetCounter interface {
	GetAssetCountWithTasksPending() int
}

type lintChecker func(ctx context.Context, foundPipeline *pipeline.Pipeline, pipelinePath string, logger logger.Logger, validateOnlyAssetLevel bool) error

func Validate(shouldvalidate bool, assetCounter assetCounter, lintChecker lintChecker, ctx context.Context, foundPipeline *pipeline.Pipeline, pipelinePath string, logger logger.Logger) error {
	if !shouldvalidate {
		return nil
	}

	if assetCounter.GetAssetCountWithTasksPending() > 0 {
		return lintChecker(ctx, foundPipeline, pipelinePath, logger, false)
	}

	return lintChecker(ctx, foundPipeline, pipelinePath, logger, true)
}

// getPendingAssets extracts unique assets from pending task instances in the scheduler.
func getPendingAssets(s *scheduler.Scheduler) []*pipeline.Asset {
	pendingInstances := s.GetTaskInstancesByStatus(scheduler.Pending)
	seen := make(map[string]bool)
	assets := make([]*pipeline.Asset, 0)

	for _, instance := range pendingInstances {
		asset := instance.GetAsset()
		if seen[asset.Name] {
			continue
		}
		seen[asset.Name] = true
		assets = append(assets, asset)
	}

	return assets
}

func ensurePythonCacheGitignore(fs afero.Fs, repoRoot string) error {
	for _, pattern := range pythonCacheGitignorePatterns {
		if err := git.EnsureGivenPatternIsInGitignore(fs, repoRoot, pattern); err != nil {
			return fmt.Errorf("failed to add %s: %w", pattern, err)
		}
	}
	return nil
}

// Apply refresh restrictions before the pipeline builder infers dependencies.
func addEnvironmentRefreshRestriction(builder *pipeline.Builder, env *config.Environment) {
	if env == nil || env.Config == nil || !env.Config.RefreshRestricted {
		return
	}
	builder.AddAssetMutator(func(_ context.Context, asset *pipeline.Asset, _ *pipeline.Pipeline) (*pipeline.Asset, error) {
		applyEnvironmentRefreshRestrictionToAsset(env, asset)
		return asset, nil
	})
}

func applyEnvironmentRefreshRestriction(env *config.Environment, p *pipeline.Pipeline) {
	if p == nil {
		return
	}

	for _, asset := range p.Assets {
		applyEnvironmentRefreshRestrictionToAsset(env, asset)
	}
}

func applyEnvironmentRefreshRestrictionToAsset(env *config.Environment, asset *pipeline.Asset) {
	if env == nil || env.Config == nil || !env.Config.RefreshRestricted || asset == nil {
		return
	}

	refreshRestricted := true
	asset.RefreshRestricted = &refreshRestricted
}

// loadAssetsFromPaths loads assets from a list of paths or names.
// It tries to find assets by path first, then by name if path lookup fails.
// All assets must belong to the same pipeline.
func loadAssetsFromPaths(assetPaths []string, p *pipeline.Pipeline, repoRoot, cwd string) ([]*pipeline.Asset, error) {
	assets := make([]*pipeline.Asset, 0, len(assetPaths))
	notFound := make([]string, 0)

	// Get pipeline directory for path resolution
	pipelineDir := filepath.Dir(p.DefinitionFile.Path)

	for _, assetPath := range assetPaths {
		if assetPath == "" {
			continue
		}

		var asset *pipeline.Asset

		// Try multiple base paths for relative paths
		basePaths := []string{cwd, repoRoot, pipelineDir}

		// First, try as absolute path
		if filepath.IsAbs(assetPath) {
			absPath, err := filepath.Abs(assetPath)
			if err == nil {
				asset = p.GetAssetByPath(absPath)
				if asset == nil {
					asset = findAssetByExecutablePath(p, absPath)
				}
			}
		}

		// If not found, try relative to each base path
		if asset == nil && !filepath.IsAbs(assetPath) {
			for _, base := range basePaths {
				relativePath := filepath.Join(base, assetPath)
				absPath, err := filepath.Abs(relativePath)
				if err == nil {
					asset = p.GetAssetByPath(absPath)
					if asset == nil {
						asset = findAssetByExecutablePath(p, absPath)
					}
					if asset != nil {
						break
					}
				}
			}
		}

		// If still not found, try by asset name
		if asset == nil {
			// Try with the path as-is (might be just the name)
			asset = p.GetAssetByName(assetPath)
		}

		// Try without file extension
		if asset == nil {
			nameWithoutExt := strings.TrimSuffix(filepath.Base(assetPath), filepath.Ext(assetPath))
			asset = p.GetAssetByName(nameWithoutExt)
		}

		// Try case-insensitive name lookup
		if asset == nil {
			asset = p.GetAssetByNameCaseInsensitive(assetPath)
		}

		// Try case-insensitive without extension
		if asset == nil {
			nameWithoutExt := strings.TrimSuffix(filepath.Base(assetPath), filepath.Ext(assetPath))
			asset = p.GetAssetByNameCaseInsensitive(nameWithoutExt)
		}

		if asset == nil {
			notFound = append(notFound, assetPath)
			continue
		}

		assets = append(assets, asset)
	}

	if len(notFound) > 0 {
		return nil, fmt.Errorf("assets not found: %s. Make sure the asset paths or names are correct and belong to the pipeline", strings.Join(notFound, ", "))
	}

	if len(assets) == 0 {
		return nil, errors.New("no valid assets found")
	}

	return assets, nil
}

// findAssetsFromChangedFiles maps changed file paths (relative to repo root) to pipeline assets.
func findAssetsFromChangedFiles(changedFiles []string, p *pipeline.Pipeline, repoRoot string) []*pipeline.Asset {
	seen := make(map[string]bool)
	var assets []*pipeline.Asset

	for _, relPath := range changedFiles {
		absPath := filepath.Join(repoRoot, relPath)

		// Try matching by definition file path
		asset := p.GetAssetByPath(absPath)
		if asset == nil {
			// Try matching by executable file path
			asset = findAssetByExecutablePath(p, absPath)
		}

		if asset != nil && !seen[asset.Name] {
			seen[asset.Name] = true
			assets = append(assets, asset)
		}
	}

	return assets
}

// findAssetByExecutablePath finds an asset by its executable file path.
func findAssetByExecutablePath(p *pipeline.Pipeline, absPath string) *pipeline.Asset {
	absPath, err := filepath.Abs(absPath)
	if err != nil {
		return nil
	}

	for _, asset := range p.Assets {
		if asset.ExecutableFile.Path == absPath {
			return asset
		}
	}

	return nil
}
