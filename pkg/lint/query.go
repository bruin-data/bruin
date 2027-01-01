package lint

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

type queryValidator interface {
	IsValid(ctx context.Context, query *query.Query) (bool, error)
}

type connectionManager interface {
	GetConnection(conn string) any
}

type queryExtractor interface {
	ExtractQueriesFromString(content string) ([]*query.Query, error)
	CloneForAsset(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset) (query.QueryExtractor, error)
}

type materializer interface {
	Render(task *pipeline.Asset, query string) (string, error)
}

type QueryValidatorRule struct {
	Identifier   string
	Fast         bool
	TaskType     pipeline.AssetType
	Connections  connectionManager
	Extractor    queryExtractor
	Materializer materializer
	HookRenderer jinja.RendererInterface
	HookHoister  pipeline.DeclareHoister
	WorkerCount  int
	Logger       logger.Logger
	// ExcludeWarnings drops the by-name check's warnings, as --exclude-warnings drops warning rules.
	ExcludeWarnings bool
	// ByNameOnly: the platform can't check a query without running it (ClickHouse), so only the by-name check runs.
	ByNameOnly bool
}

func (q *QueryValidatorRule) Name() string {
	return q.Identifier
}

func (q *QueryValidatorRule) IsFast() bool {
	return false
}

func (q *QueryValidatorRule) GetApplicableLevels() []Level {
	// we need to implement this rule for asset level as well
	return []Level{LevelPipeline, LevelAsset}
}

func (q *QueryValidatorRule) GetSeverity() ValidatorSeverity {
	return ValidatorSeverityCritical
}

func (q *QueryValidatorRule) wrapRenderedHooks(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset, sql string) (string, error) {
	if q.HookRenderer == nil || asset.Hooks.IsZero() {
		return sql, nil
	}

	assetRenderer, err := q.HookRenderer.CloneForAsset(ctx, p, asset)
	if err != nil {
		return "", fmt.Errorf("failed to create hook renderer: %w", err)
	}

	renderedHooks, err := pipeline.ResolveHookTemplatesToNew(asset.Hooks, assetRenderer)
	if err != nil {
		return "", err
	}

	return pipeline.WrapHooks(sql, renderedHooks, q.HookHoister, asset.Type), nil
}

// withRenderedIncrementalPredicate returns a copy of the asset whose
// incremental_predicate is rendered with the asset's Jinja context, so the
// materializer sees the same predicate a run would.
func (q *QueryValidatorRule) withRenderedIncrementalPredicate(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset) (*pipeline.Asset, error) {
	if q.HookRenderer == nil || strings.TrimSpace(asset.Materialization.IncrementalPredicate) == "" {
		return asset, nil
	}

	assetRenderer, err := q.HookRenderer.CloneForAsset(ctx, p, asset)
	if err != nil {
		return nil, fmt.Errorf("failed to create incremental_predicate renderer: %w", err)
	}

	rendered, err := assetRenderer.Render(asset.Materialization.IncrementalPredicate)
	if err != nil {
		return nil, fmt.Errorf("failed to render incremental_predicate: %w", err)
	}

	copied := *asset
	copied.Materialization.IncrementalPredicate = strings.TrimSpace(rendered)
	return &copied, nil
}

func (q *QueryValidatorRule) ValidateAsset(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset) ([]*Issue, error) {
	issues := make([]*Issue, 0)
	if asset.Type != q.TaskType {
		q.Logger.Debug("Skipping task, task type not matched")
		return issues, nil
	}

	extractor, err := q.Extractor.CloneForAsset(ctx, p, asset)
	if err != nil {
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("failed to extract queries from asset '%s': %s", asset.Name, err),
			Context: []string{
				err.Error(),
			},
		})
		return issues, nil
	}

	queries, err := extractor.ExtractQueriesFromString(asset.ExecutableFile.Content)
	if err != nil {
		q.Logger.Debugf("failed to extract the queries from pipeline '%s' task '%s'", p.Name, asset.Name)
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("Cannot read executable file '%s'", asset.ExecutableFile.Path),
			Context: []string{
				err.Error(),
			},
		})

		return issues, nil //nolint:nilerr
	}

	if main, ok := query.MainQueryWithUse(queries); ok && q.ByNameOnly && len(queries) > 1 {
		queries = []*query.Query{{Query: main}} // SET/USE kept for the session (Spark): check the main query after its USE
	}

	if len(queries) == 0 {
		if q.ByNameOnly {
			return issues, nil // nothing to insert by name, e.g. a ddl asset built from its columns
		}
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("No queries found in executable file '%s'", asset.ExecutableFile.Path),
		})

		return issues, nil
	} else if len(queries) > 1 {
		// this has to be the case until we find a nicer solution for no-dry-run databases
		// remember that BigQuery or others that support dry-run already return a single query as part of the queryExtractor implementations
		// which means the only scenario where there are multiple queries returned is the no-dry-run databases
		q.Logger.Warnf("Found %d queries in file '%s', we cannot validate script assets, skipping query validation", len(queries), asset.ExecutableFile.Path)
		return issues, nil
	}

	foundQuery := queries[0]

	if q.Materializer != nil {
		materializedAsset, err := q.withRenderedIncrementalPredicate(ctx, p, asset)
		if err != nil {
			issues = append(issues, &Issue{
				Task:        asset,
				Description: fmt.Sprintf("Failed to materialize query: %s", err),
			})
			return issues, nil
		}
		renderAsset, issue, plain := q.byName(ctx, p, asset, q.assetForRender(p, materializedAsset), foundQuery.Query)
		if issue != nil {
			issues = append(issues, issue)
			if issue.warning == nil {
				return issues, nil
			}
		}
		materialized, err := q.Materializer.Render(renderAsset, foundQuery.Query)
		if err != nil {
			issues = append(issues, &Issue{
				Task:        asset,
				Description: fmt.Sprintf("Failed to materialize query: %s", err),
			})
		}
		if !plain { // plain: the run adds columns first, so the dry run checks the query alone
			foundQuery.Query = materialized
		}
	} else if _, issue, _ := q.byName(ctx, p, asset, asset, foundQuery.Query); issue != nil {
		// no materializer (DuckDB, Snowflake): the dry run checks the plain query, the run's by-name check still applies
		issues = append(issues, issue)
		if issue.warning == nil {
			return issues, nil
		}
	}
	if q.ByNameOnly {
		return issues, nil
	}

	queryWithHooks, err := q.wrapRenderedHooks(ctx, p, asset, foundQuery.Query)
	if err != nil {
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("Failed to render hooks: %s", err),
		})
		return issues, nil
	}
	foundQuery.Query = queryWithHooks

	assetConnectionName, err := p.GetConnectionNameForAsset(asset)
	if err != nil {
		q.Logger.Debugf("failed to get connection name for asset '%s'", asset.Name)
		return issues, nil //nolint:nilerr
	}

	q.Logger.Debugw("The connection will be used for asset", "asset", asset.Name, "connection", assetConnectionName)

	validator := q.Connections.GetConnection(assetConnectionName)
	if validator == nil {
		q.Logger.Debugf("failed to get connection instance for asset '%s'", asset.Name)
		return issues, nil //nolint:nilerr
	}
	validatorInstance, ok := validator.(queryValidator)
	if !ok {
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("Query validator '%s' is not a valid instance", assetConnectionName),
		})

		return issues, nil
	}
	valid, err := validatorInstance.IsValid(query.WithQueryType(ctx, query.QueryTypeDryRun), foundQuery)
	if tableNotBuiltYet(err, p, asset, renderWith(extractor)) {
		return issues, nil
	}
	if err != nil {
		issues = append(issues, &Issue{
			Task:        asset,
			Description: fmt.Sprintf("Failed to validate query: %s", err),
		})
	} else if !valid {
		issues = append(issues, &Issue{
			Task:        asset,
			Description: "Query is invalid: " + foundQuery.Query,
		})
	}

	return issues, nil
}

// assetForRender lets the asset's connection fill in connection-level settings the materialized query
// needs, such as the storage URI of a BigQuery Iceberg table.
func (q *QueryValidatorRule) assetForRender(p *pipeline.Pipeline, asset *pipeline.Asset) *pipeline.Asset {
	if q.Connections == nil {
		return asset
	}
	connName, err := p.GetConnectionNameForAsset(asset)
	if err != nil {
		return asset
	}
	preparer, ok := q.Connections.GetConnection(connName).(interface {
		PrepareAssetForRender(asset *pipeline.Asset) *pipeline.Asset
	})
	if !ok {
		return asset
	}
	return preparer.PrepareAssetForRender(asset)
}

// insertByNameWarning groups the by-name check's warnings (flag off) apart from the dry-run errors.
var insertByNameWarning = &SimpleRule{Identifier: "insert-by-name", Severity: ValidatorSeverityWarning}

// byName runs the run's by-name check. Flag on: the asset gets the names to insert by, so the dry run checks the
// same INSERT, and a failing check is the run's error. Flag off: the run's warning, and the INSERT stays positional.
func (q *QueryValidatorRule) byName(ctx context.Context, p *pipeline.Pipeline, asset, renderAsset *pipeline.Asset, rawQuery string) (*pipeline.Asset, *Issue, bool) {
	if !byname.Switches(asset.Type) || !byname.AppliesTo(asset) && !byname.Evolving(ctx, asset) {
		return renderAsset, nil, false
	}
	if !asset.Materialization.SchemaEvolution.IsEnabled() {
		if q.ExcludeWarnings {
			return renderAsset, nil, false // flag off, the check only warns
		}
		// a column without a name or a name twice: already reported by insert-by-name-columns
		if dialect, err := sqlparser.AssetTypeToDialect(asset.Type); err != nil || byname.NameProblem(rawQuery, dialect) != nil {
			return renderAsset, nil, false
		}
	}
	connName, err := p.GetConnectionNameForAsset(asset)
	if err != nil {
		return renderAsset, nil, false
	}
	var warning bytes.Buffer
	names, err := query.CheckByName(ctx, &warning, q.Extractor, nil, p, asset, connName, rawQuery)
	if err != nil {
		return nil, &Issue{Task: asset, Description: err.Error()}, false
	}
	if warning.Len() > 0 {
		text := oneLine(strings.TrimPrefix(strings.TrimSpace(warning.String()), "warning: "))
		return renderAsset, &Issue{Task: asset, Description: text, warning: insertByNameWarning}, false
	}
	added, addIssue := newColumns(ctx, asset, connName)
	widened, widenIssue := widenedColumns(ctx, asset, connName)
	if added || widened {
		// still rendered, for its errors; the table has the columns and types only once the run changes them, so
		// the dry run checks the query alone
		issue := addIssue
		switch {
		case issue == nil || issue.warning != nil && widenIssue != nil && widenIssue.warning == nil:
			issue = widenIssue // an error wins over a warning
		case issue.warning != nil && widenIssue != nil && widenIssue.warning != nil:
			both := *issue // both run warnings: report the added columns and the widened ones
			both.Description += " " + widenIssue.Description
			issue = &both
		}
		if issue != nil && issue.warning != nil && q.ExcludeWarnings {
			issue = nil
		}
		return renderAsset.WithInsertColumns(names), issue, true
	}
	return renderAsset.WithInsertColumns(names), nil, false
}

// newColumnsReport lists the columns a run adds to the table (schema evolution on); validate never adds them.
var newColumnsReport = &SimpleRule{Identifier: "schema-evolution-new-columns", Severity: ValidatorSeverityWarning}

// newColumns reports the query's columns the run would add to the asset's table, or why it can't (no type).
func newColumns(ctx context.Context, asset *pipeline.Asset, connName string) (bool, *Issue) {
	if !asset.Materialization.SchemaEvolution.IsEnabled() {
		return false, nil // the check keeps new columns only with the setting on
	}
	c := byname.CacheFromContext(ctx)
	stmts, err := byname.AddColumns(c, connName, asset)
	if err != nil {
		return true, &Issue{Task: asset, Description: err.Error()}
	}
	if len(stmts) == 0 {
		return false, nil
	}
	cols, _ := c.NewColumns(connName, asset.Name)
	list := make([]string, len(cols))
	for i, col := range cols {
		list[i] = fmt.Sprintf("%q %s", col.Name, col.Type)
	}
	return true, &Issue{
		Task:        asset,
		Description: "The run will add the query's new columns to the table (schema evolution): " + strings.Join(list, ", ") + ".",
		warning:     newColumnsReport,
	}
}

// typeChangesReport lists the column types a run widens (schema evolution on); validate never changes them.
var typeChangesReport = &SimpleRule{Identifier: "schema-evolution-type-changes", Severity: ValidatorSeverityWarning}

// widenedColumns reports the table's columns whose type the run would change, or whose values it converts, or why
// it can't.
func widenedColumns(ctx context.Context, asset *pipeline.Asset, connName string) (bool, *Issue) {
	if !asset.Materialization.SchemaEvolution.IsEnabled() {
		return false, nil
	}
	c := byname.CacheFromContext(ctx)
	if _, err := byname.WidenColumns(c, connName, asset); err != nil {
		return true, &Issue{Task: asset, Description: err.Error()}
	}
	changes := c.TypeChanges(connName, asset.Name)
	if len(changes) == 0 {
		return false, nil
	}
	list := make([]string, len(changes))
	for i, ch := range changes {
		switch ch.Action {
		case byname.ChangeCast:
			list[i] = fmt.Sprintf("%q converted from %s to %s", ch.Column, ch.Query, ch.To)
		default:
			list[i] = fmt.Sprintf("%q %s to %s", ch.Column, ch.From, ch.To)
		}
	}
	return true, &Issue{
		Task:        asset,
		Description: "The run will change the table's column types (schema evolution): " + strings.Join(list, ", ") + ".",
		warning:     typeChangesReport,
	}
}

// oneLine fits a run warning in one validate line; its "  - " list becomes a comma-separated one.
func oneLine(text string) string {
	var parts, list []string
	flush := func() {
		if len(list) > 0 && len(parts) > 0 {
			parts[len(parts)-1] += " " + strings.Join(list, ", ") + "."
		}
		list = nil
	}
	for _, l := range strings.Split(text, "\n") {
		if item, ok := strings.CutPrefix(l, "  - "); ok {
			list = append(list, item)
			continue
		}
		flush()
		parts = append(parts, l)
	}
	flush()
	return strings.Join(parts, " ")
}

func (q *QueryValidatorRule) validateTask(ctx context.Context, p *pipeline.Pipeline, task *pipeline.Asset, done chan<- []*Issue) {
	issues := make([]*Issue, 0)

	extractor, err := q.Extractor.CloneForAsset(ctx, p, task)
	if err != nil {
		issues = append(issues, &Issue{
			Task:        task,
			Description: fmt.Sprintf("failed to extract queries from asset '%s': %s", task.Name, err),
			Context: []string{
				err.Error(),
			},
		})
		done <- issues
		return
	}
	q.Logger.Debugf("validating pipeline '%s' task '%s'", p.Name, task.Name)
	queries, err := extractor.ExtractQueriesFromString(task.ExecutableFile.Content)
	q.Logger.Debugf("got the query extract results from file for pipeline '%s' task '%s'", p.Name, task.Name)

	if err != nil {
		q.Logger.Debugf("failed to extract the queries from pipeline '%s' task '%s'", p.Name, task.Name)
		issues = append(issues, &Issue{
			Task:        task,
			Description: fmt.Sprintf("Cannot read executable file '%s'", task.ExecutableFile.Path),
			Context: []string{
				err.Error(),
			},
		})

		done <- issues
		q.Logger.Debugf("pushed the error for failed to extract the queries from pipeline '%s' task '%s'", p.Name, task.Name)
		return
	}

	q.Logger.Debugf("Found %d queries in file '%s'", len(queries), task.ExecutableFile.Path)

	if main, ok := query.MainQueryWithUse(queries); ok && q.ByNameOnly && len(queries) > 1 {
		queries = []*query.Query{{Query: main}} // SET/USE kept for the session (Spark): check the main query after its USE
	}

	if len(queries) == 0 {
		if q.ByNameOnly {
			done <- issues // nothing to insert by name, e.g. a ddl asset built from its columns
			return
		}
		issues = append(issues, &Issue{
			Task:        task,
			Description: fmt.Sprintf("No queries found in executable file '%s'", task.ExecutableFile.Path),
		})

		done <- issues
		return
	} else if len(queries) > 1 {
		// this has to be the case until we find a nicer solution for no-dry-run databases
		q.Logger.Warnf("Found %d queries in file '%s', we cannot validate script assets, skipping query validation", len(queries), task.ExecutableFile.Path)
		done <- issues
		return
	}

	materializedTask := task
	if q.Materializer != nil {
		materializedTask, err = q.withRenderedIncrementalPredicate(ctx, p, task)
		if err != nil {
			done <- append(issues, &Issue{
				Task:        task,
				Description: fmt.Sprintf("Failed to materialize query: %s", err),
			})
			return
		}
	}

	var mu sync.Mutex
	var wg sync.WaitGroup

	q.Logger.Debugf("Going into the query loop for asset '%s'", task.Name)

	for index, foundQuery := range queries {
		wg.Add(1)
		q.Logger.Debugf("Spawning the %dth index validation for asset '%s'", index, task.Name)
		go func(foundQuery *query.Query) {
			defer wg.Done()

			q.Logger.Debugw("Checking if a query is valid", "path", task.ExecutableFile.Path)
			start := time.Now()

			if q.Materializer != nil {
				renderAsset, issue, plain := q.byName(ctx, p, task, q.assetForRender(p, materializedTask), foundQuery.Query)
				if issue != nil {
					mu.Lock()
					issues = append(issues, issue)
					mu.Unlock()
					if issue.warning == nil {
						return
					}
				}
				materialized, err := q.Materializer.Render(renderAsset, foundQuery.Query)
				if err != nil {
					issues = append(issues, &Issue{
						Task:        task,
						Description: fmt.Sprintf("Failed to materialize query: %s", err),
					})
				}
				if !plain { // plain: the run adds columns first, so the dry run checks the query alone
					foundQuery.Query = materialized
				}
			} else if _, issue, _ := q.byName(ctx, p, task, task, foundQuery.Query); issue != nil {
				mu.Lock()
				issues = append(issues, issue)
				mu.Unlock()
				if issue.warning == nil {
					return
				}
			}
			if q.ByNameOnly {
				return
			}

			queryWithHooks, err := q.wrapRenderedHooks(ctx, p, task, foundQuery.Query)
			if err != nil {
				mu.Lock()
				issues = append(issues, &Issue{
					Task:        task,
					Description: fmt.Sprintf("Failed to render hooks: %s", err),
				})
				mu.Unlock()
				return
			}
			foundQuery.Query = queryWithHooks

			assetConnectionName, err := p.GetConnectionNameForAsset(task)
			if err != nil {
				q.Logger.Debugf("failed to get connection name for asset '%s'", task.Name)
				return
			}

			q.Logger.Debugw("The connection will be used for asset", "asset", task.Name, "connection", assetConnectionName)

			validator := q.Connections.GetConnection(assetConnectionName)
			if validator == nil {
				q.Logger.Debugf("failed to get connection instance for asset '%s'", task.Name)
				return
			}
			valll, ok := validator.(queryValidator)
			if !ok {
				mu.Lock()
				issues = append(issues, &Issue{
					Task:        task,
					Description: fmt.Sprintf("Query validator '%s' is not a valid instance", assetConnectionName),
				})
				mu.Unlock()

				return
			}
			valid, err := valll.IsValid(query.WithQueryType(ctx, query.QueryTypeDryRun), foundQuery)
			if tableNotBuiltYet(err, p, task, renderWith(extractor)) {
				q.Logger.Debugf("skipping query validation for asset '%s', it reads a table that has not been built yet", task.Name)
				return
			}
			if err != nil {
				mu.Lock()
				issues = append(issues, &Issue{
					Task:        task,
					Description: fmt.Sprintf("Invalid query found: %s", err),
				})
				mu.Unlock()
			} else if !valid {
				mu.Lock()
				issues = append(issues, &Issue{
					Task:        task,
					Description: fmt.Sprintf("Query '%s' is invalid", foundQuery.Query),
				})
				mu.Unlock()
			}

			duration := time.Since(start)
			q.Logger.Debugw("Finished with query checking", "path", task.ExecutableFile.Path, "duration", duration)
		}(foundQuery)
	}
	q.Logger.Debugf("Waiting for all workers to finish for task '%s'", task.Name)
	wg.Wait()
	q.Logger.Debugf("Workers finished for task '%s'", task.Name)
	done <- issues
	q.Logger.Debugf("Pushed issues to the done channel for task '%s'", task.Name)
}

// missingTableError matches DuckDB's error for a table that does not exist.
var missingTableError = regexp.MustCompile(`Table with name (.+?) does not exist`)

// tableNotBuiltYet reports whether err is about a missing table that the pipeline creates before
// this asset runs, as opposed to a misspelled name: another asset that builds it on the same
// connection, or a pre-hook of this asset that creates it.
// render resolves the Jinja in a hook with the asset's context, as a run does.
func tableNotBuiltYet(err error, p *pipeline.Pipeline, asset *pipeline.Asset, render func(string) (string, error)) bool {
	if err == nil {
		return false
	}
	match := missingTableError.FindStringSubmatch(err.Error())
	if match == nil {
		return false
	}
	missing := strings.ToLower(strings.Trim(match[1], `"`))
	createsMissing := regexp.MustCompile(`(?is)\bcreate\b[^;]*\b` + regexp.QuoteMeta(missing) + `\b`)
	for _, hook := range asset.Hooks.Pre {
		hookQuery, renderErr := render(hook.Query)
		if renderErr != nil {
			hookQuery = hook.Query
		}
		if createsMissing.MatchString(hookQuery) {
			return true
		}
	}
	connName, connErr := p.GetConnectionNameForAsset(asset)
	if connErr != nil {
		return false
	}
	for _, builder := range p.Assets {
		name := strings.ToLower(builder.Name)
		if name != missing && !strings.HasSuffix(name, "."+missing) {
			continue
		}
		// Source assets describe tables that already exist; they do not build them.
		if strings.HasSuffix(string(builder.Type), ".source") {
			continue
		}
		if builderConn, err := p.GetConnectionNameForAsset(builder); err == nil && builderConn == connName {
			return true
		}
	}
	return false
}

// renderWith renders text through an asset's query extractor, which applies its Jinja context.
func renderWith(extractor query.QueryExtractor) func(string) (string, error) {
	return func(text string) (string, error) {
		queries, err := extractor.ExtractQueriesFromString(text)
		if err != nil || len(queries) == 0 {
			return text, err
		}
		return queries[0].Query, nil
	}
}

func (q *QueryValidatorRule) bufferSize() int {
	return 256
}

func (q *QueryValidatorRule) Validate(ctx context.Context, p *pipeline.Pipeline) ([]*Issue, error) {
	issues := make([]*Issue, 0)

	excludeTag, ok := ctx.Value(excludeTagKey).(string)
	if !ok {
		excludeTag = ""
	}

	// skip if there are no workers defined
	if q.WorkerCount == 0 {
		return issues, nil
	}

	q.Logger.Debugf("Starting validation with %d workers for task type '%s'", q.WorkerCount, q.TaskType)

	taskChannel := make(chan *pipeline.Asset, q.bufferSize())
	results := make(chan []*Issue, q.bufferSize())

	// start the workers
	for range q.WorkerCount {
		go func(taskChannel <-chan *pipeline.Asset, results chan<- []*Issue) {
			for task := range taskChannel {
				q.validateTask(ctx, p, task, results)
			}
		}(taskChannel, results)
	}

	processedTaskCount := 0
	for _, task := range p.Assets {
		if task.Type != q.TaskType {
			q.Logger.Debug("Skipping task, task type not matched")
			continue
		}
		if ContainsTag(task.Tags, excludeTag) {
			continue
		}
		q.Logger.Debugf("Processing task type: %s", task.Type)

		processedTaskCount++
		taskChannel <- task
		q.Logger.Debugf("Pushed a task to the taskChannel")
	}
	q.Logger.Debugf("Processed %d tasks at path '%s', closing channel", processedTaskCount, p.DefinitionFile.Path)

	for i := range processedTaskCount {
		q.Logger.Debugf("Waiting for results for i = %d", i)
		foundIssues := <-results
		q.Logger.Debugf("Received issues: %d/%d", i+1, processedTaskCount)
		issues = append(issues, foundIssues...)
	}

	close(taskChannel)
	q.Logger.Debugf("Closed the channel")

	return issues, nil
}

func (q *QueryValidatorRule) ValidateCrossPipeline(ctx context.Context, pipelines []*pipeline.Pipeline) ([]*Issue, error) {
	// This rule doesn't need cross-pipeline validation
	return []*Issue{}, nil
}
