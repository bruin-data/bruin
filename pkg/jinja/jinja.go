package jinja

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/date"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/nikolalohinski/gonja/v2"
	"github.com/nikolalohinski/gonja/v2/exec"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
)

type Renderer struct {
	context         *exec.Context
	queryRenderLock *sync.Mutex
	macroContent    string
	repositoryRoot  string
	sourceMap       *SourceMap
}

func init() { //nolint: gochecknoinits
	gonja.DefaultConfig.StrictUndefined = true
}

var (
	missingVariableRegex = regexp.MustCompile(`name\s+"([^"]+)"`)
	locationRegex        = regexp.MustCompile(`\(Line: \d+ Col: \d+, near ".*?"\)`)
	notCallableRegex     = regexp.MustCompile(`^(\S+) is not callable$`)
	unknownMethodRegex   = regexp.MustCompile(`^unknown method '[^']+' for .+$`)
)

const macroOutputBoundary = "__BRUIN_INTERNAL_MACRO_OUTPUT_BOUNDARY__"

type Context map[string]any

// LoadMacros loads all macro files from the given directory and returns them as a single string.
func LoadMacros(fs afero.Fs, macrosPath string) (string, error) {
	macros, err := pipeline.LoadMacros(fs, macrosPath, false)
	if err != nil {
		return "", errors.Wrapf(err, "failed to load macros from %s", macrosPath)
	}

	var macroContent strings.Builder
	for _, macro := range macros {
		macroContent.WriteString(string(macro))
		macroContent.WriteString("\n")
	}

	return macroContent.String(), nil
}

func pipelineMacroContent(pipe *pipeline.Pipeline) string {
	if pipe == nil || len(pipe.Macros) == 0 {
		return ""
	}

	var macroContent strings.Builder
	for _, macro := range pipe.Macros {
		macroContent.WriteString(string(macro))
		macroContent.WriteString("\n")
	}

	return macroContent.String()
}

func NewRenderer(context Context) *Renderer {
	addBuiltinFunctions(context)
	return &Renderer{
		context:         exec.NewContext(context),
		queryRenderLock: &sync.Mutex{},
		macroContent:    "",
	}
}

// addBuiltinFunctions ensures built-in SQL helper functions are available in the given context if not already set.
func addBuiltinFunctions(ctx Context) {
	if _, ok := ctx["bruin"]; !ok {
		ctx["bruin"] = BuiltinFunctions()
	}
}

// NewRendererWithMacros creates a new Renderer with the given context and macro content.
func NewRendererWithMacros(context Context, macroContent string) *Renderer {
	addBuiltinFunctions(context)
	return &Renderer{
		context:         exec.NewContext(context),
		queryRenderLock: &sync.Mutex{},
		macroContent:    macroContent,
	}
}

func PythonEnvVariables(startDate, endDate, executionDate *time.Time, pipelineName, runID string, fullRefresh bool, commitHash, environment string) map[string]string {
	vars := map[string]string{
		"BRUIN_START_DATE":          startDate.Format("2006-01-02"),
		"BRUIN_START_DATETIME":      startDate.Format("2006-01-02T15:04:05"),
		"BRUIN_START_TIMESTAMP":     startDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"BRUIN_END_DATE":            endDate.Format("2006-01-02"),
		"BRUIN_END_DATETIME":        endDate.Format("2006-01-02T15:04:05"),
		"BRUIN_END_TIMESTAMP":       endDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"BRUIN_EXECUTION_DATE":      executionDate.Format("2006-01-02"),
		"BRUIN_EXECUTION_DATETIME":  executionDate.Format("2006-01-02T15:04:05"),
		"BRUIN_EXECUTION_TIMESTAMP": executionDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"BRUIN_RUN_ID":              runID,
		"BRUIN_PIPELINE":            pipelineName,
		"BRUIN_ENVIRONMENT":         environment,
		"BRUIN_FULL_REFRESH":        "",
		"BRUIN_COMMIT_HASH":         commitHash,
		"PYTHONUNBUFFERED":          "1",
	}

	if fullRefresh {
		vars["BRUIN_FULL_REFRESH"] = "1"
	}

	return vars
}

func NewRendererWithStartEndDates(startDate, endDate, executionDate *time.Time, pipelineName, runID string, vars Context) *Renderer {
	ctx := defaultContext(startDate, endDate, executionDate, pipelineName, runID, false)
	ctx["var"] = vars
	return &Renderer{
		context:         exec.NewContext(ctx),
		queryRenderLock: &sync.Mutex{},
		macroContent:    "",
	}
}

// SetContextValue sets a top-level variable in the Jinja rendering context.
// Note: values set this way are NOT preserved across CloneForAsset calls;
// callers must re-apply them on the cloned renderer.
func (r *Renderer) SetContextValue(key string, value any) {
	r.context.Set(key, value)
}

// CloneForWorker keeps the template inputs but gives each worker its own render lock.
func (r *Renderer) CloneForWorker() *Renderer {
	clone := *r
	clone.context = exec.EmptyContext().Update(r.context)
	clone.queryRenderLock = &sync.Mutex{}
	return &clone
}

// WithRepositoryRoot returns a copy scoped to a trusted checkout root; without one, template file access is denied.
func (r *Renderer) WithRepositoryRoot(root string) *Renderer {
	clone := *r
	clone.repositoryRoot = root
	return &clone
}

// WithPipelineMacros loads the macro preamble for analysis outside a pipeline run.
func (r *Renderer) WithPipelineMacros(pipe *pipeline.Pipeline) *Renderer {
	clone := *r
	clone.macroContent = pipelineMacroContent(pipe)
	return &clone
}

// NewRendererWithStartEndDatesAndMacros creates a new Renderer with the given dates, context, and macro content.
func NewRendererWithStartEndDatesAndMacros(startDate, endDate, executionDate *time.Time, pipelineName, runID string, vars Context, macroContent string) *Renderer {
	ctx := defaultContext(startDate, endDate, executionDate, pipelineName, runID, false)
	ctx["var"] = vars
	return &Renderer{
		context:         exec.NewContext(ctx),
		queryRenderLock: &sync.Mutex{},
		macroContent:    macroContent,
	}
}

func defaultContext(startDate, endDate, executionDate *time.Time, pipelineName, runID string, fullRefresh bool) map[string]any {
	return map[string]any{
		"start_date":            startDate.Format("2006-01-02"),
		"start_date_nodash":     startDate.Format("20060102"),
		"start_datetime":        startDate.Format("2006-01-02T15:04:05"),
		"start_timestamp":       startDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"end_date":              endDate.Format("2006-01-02"),
		"end_date_nodash":       endDate.Format("20060102"),
		"end_datetime":          endDate.Format("2006-01-02T15:04:05"),
		"end_timestamp":         endDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"execution_date":        executionDate.Format("2006-01-02"),
		"execution_date_nodash": executionDate.Format("20060102"),
		"execution_datetime":    executionDate.Format("2006-01-02T15:04:05"),
		"execution_timestamp":   executionDate.Format("2006-01-02T15:04:05.000000Z07:00"),
		"pipeline":              pipelineName,
		"run_id":                runID,
		"full_refresh":          fullRefresh,
		"commit_hash":           "",
		"schema_prefix":         "",
		"table_prefix":          "",
		"bruin":                 BuiltinFunctions(),
	}
}

func NewRendererWithYesterday(pipelineName, runID string) *Renderer {
	startDate := date.StartOfYesterdayUTC(time.Now())
	endDate := time.Date(startDate.Year(), startDate.Month(), startDate.Day(), 23, 59, 59, 999999999, time.UTC)
	now := time.Now().UTC()
	ctx := defaultContext(&startDate, &endDate, &now, pipelineName, runID, false)
	ctx["var"] = nil
	return &Renderer{
		context:         exec.NewContext(ctx),
		queryRenderLock: &sync.Mutex{},
	}
}

func (r *Renderer) Render(query string) (string, error) {
	var root *os.Root
	if r.repositoryRoot != "" {
		// An unavailable or symlinked root disables file access but must still render inline SQL.
		root, _ = openRepositoryRoot(r.repositoryRoot)
		if root != nil {
			defer root.Close()
		}
	}
	r.queryRenderLock.Lock()

	// Prepend macro content so its definitions are available to the query, separated
	// by a marker. Cutting the rendered output at the marker discards whatever the
	// macro preamble emitted without changing any whitespace intentionally produced
	// by the requested template.
	fullQuery := query
	outputMarker := ""
	if r.macroContent != "" {
		var preamble string
		preamble, outputMarker = macroPreamble(r.macroContent)
		fullQuery = preamble + query
	}

	tpl, err := templateFromString(fullQuery, root)
	if err != nil {
		customError := findParserErrorType(err)
		if customError != "" && outputMarker != "" {
			// Gonja reports locations relative to the combined macro preamble and query.
			// Parse the query by itself after a recognized EOF error so the location we
			// return refers to the template the user supplied. If the query parses on its
			// own, keep the original error because it came from the macro preamble.
			if _, queryErr := templateFromString(query, root); queryErr != nil {
				if queryCustomError := findParserErrorType(queryErr); queryCustomError != "" {
					customError = queryCustomError
				}
			}
		}
		r.queryRenderLock.Unlock()
		if customError == "" {
			return "", errors.Wrap(hideMacroOutputMarker(err, outputMarker), "you have found a bug in the jinja parser, please report it")
		}

		return "", errors.New(customError)
	}
	r.queryRenderLock.Unlock()

	if r.sourceMap != nil {
		*r.sourceMap = SourceMap{preamble: len(fullQuery) - len(query)}
		r.sourceMap.trace(tpl.Root().Nodes)
	}
	out, err := tpl.ExecuteToString(r.context)
	if err != nil {
		customError := findRenderErrorType(err)
		if customError == "" {
			return "", errors.Wrap(hideMacroOutputMarker(err, outputMarker), "you have found a bug in the jinja renderer, please report it")
		}

		return "", errors.New(customError)
	}

	if outputMarker != "" {
		_, renderedQuery, found := strings.Cut(out, outputMarker)
		if !found {
			return "", errors.New("failed to isolate the rendered query from the macro output, please ensure every block opened in your macros is also closed there")
		}

		if r.sourceMap != nil {
			r.sourceMap.skipped = len(out) - len(renderedQuery)
		}
		out = renderedQuery
	}

	if r.sourceMap != nil {
		r.sourceMap.Rendered = out
	}
	return out, nil
}

// macroPreamble returns the macro content followed by the marker that separates it
// from the query, along with the marker itself. The marker is preceded by a newline so
// that it cannot be matched across the junction with the macro content, and it is
// directly followed by the query so that nothing sits between the two: whitespace there
// would be eaten by a query that opens with jinja whitespace control, which would leave
// us unable to tell our own whitespace apart from the query's.
func macroPreamble(macroContent string) (string, string) {
	// Growing the marker past the length of the macro content is guaranteed to terminate
	// the loop, and it makes the marker we insert the first occurrence in the output.
	marker := macroOutputBoundary
	for strings.Contains(macroContent, marker) {
		marker += "_"
	}

	if !strings.HasSuffix(macroContent, "\n") {
		macroContent += "\n"
	}

	return macroContent + marker, marker
}

// hideMacroOutputMarker keeps the internal marker out of the errors we surface, since
// gonja quotes the template we handed it rather than the query the user wrote.
func hideMacroOutputMarker(err error, marker string) error {
	if marker == "" || !strings.Contains(err.Error(), marker) {
		return err
	}

	return errors.New(strings.ReplaceAll(err.Error(), marker, ""))
}

// RestrictTemplateFilesystemEnv is retained for source compatibility.
//
// Deprecated: template file access is always repository-scoped, regardless of this environment variable.
const RestrictTemplateFilesystemEnv = "BRUIN_RESTRICT_TEMPLATE_FILESYSTEM"

// NewSQLDependencyRenderer uses the asset's run variables when available.
// Commands that inspect a pipeline without a run use yesterday's interval.
//
//nolint:ireturn
func NewSQLDependencyRenderer(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset) (RendererInterface, error) {
	if prefix, _ := ctx.Value(pipeline.RunConfigValidationNamePrefix).(pipeline.NamePrefix); !prefix.IsZero() {
		// Validation keeps the logical names for non-SQL parameters such as input_asset.
		ctx = context.WithValue(ctx, config.EnvironmentContextKey, &config.Environment{SchemaPrefix: prefix.Schema, TablePrefix: prefix.Table})
	}
	return (&Renderer{}).cloneForAsset(ctx, p, a, true)
}

//nolint:ireturn
func (r *Renderer) CloneForAsset(ctx context.Context, pipe *pipeline.Pipeline, asset *pipeline.Asset) (RendererInterface, error) {
	return r.cloneForAsset(ctx, pipe, asset, false)
}

// ModifyInterval shifts the start and end dates by the asset's interval modifiers.
// Templated modifiers are rendered against the unmodified interval first, the
// same way the SQL renderer does it, so non-SQL assets get the same window.
func ModifyInterval(pipe *pipeline.Pipeline, asset *pipeline.Asset, startDate, endDate, executionDate time.Time, runID string, fullRefresh bool) (time.Time, time.Time, error) {
	return modifyInterval(pipe, asset, startDate, endDate, executionDate, runID, fullRefresh, pipelineMacroContent(pipe), pipelineRepositoryRoot(pipe))
}

// pipelineRepositoryRoot returns the repository of the pipeline; only it grants file access.
func pipelineRepositoryRoot(pipe *pipeline.Pipeline) string {
	if pipe.DefinitionFile.Path == "" {
		return ""
	}
	repo, err := git.FindRepoFromPath(filepath.Dir(pipe.DefinitionFile.Path))
	if err != nil {
		return ""
	}
	return repo.Path
}

func modifyInterval(pipe *pipeline.Pipeline, asset *pipeline.Asset, startDate, endDate, executionDate time.Time, runID string, fullRefresh bool, macroContent, repositoryRoot string) (time.Time, time.Time, error) {
	tempContext := defaultContext(&startDate, &endDate, &executionDate, pipe.Name, runID, fullRefresh)
	tempContext["this"] = asset.Name
	tempContext["var"] = pipe.Variables.Value()
	if pipe.SelectedVariant != "" {
		tempContext["variant"] = pipe.SelectedVariant
	}
	tempRenderer := &Renderer{
		context:         exec.NewContext(tempContext),
		queryRenderLock: &sync.Mutex{},
		macroContent:    macroContent,
		repositoryRoot:  repositoryRoot,
	}
	// Use non-mutating template resolution to avoid modifying the original asset
	resolvedStartModifier, err := asset.IntervalModifiers.Start.ResolveTemplateToNew(tempRenderer)
	if err != nil {
		return startDate, endDate, errors.Wrapf(err, "failed to resolve start interval modifier template for asset %s", asset.Name)
	}
	resolvedEndModifier, err := asset.IntervalModifiers.End.ResolveTemplateToNew(tempRenderer)
	if err != nil {
		return startDate, endDate, errors.Wrapf(err, "failed to resolve end interval modifier template for asset %s", asset.Name)
	}

	return pipeline.ModifyDate(startDate, resolvedStartModifier), pipeline.ModifyDate(endDate, resolvedEndModifier), nil
}

//nolint:ireturn
func (r *Renderer) cloneForAsset(ctx context.Context, pipe *pipeline.Pipeline, asset *pipeline.Asset, defaultInterval bool) (RendererInterface, error) {
	// Only the current pipeline grants file access, never a reused clone's prior repository.
	repositoryRoot := pipelineRepositoryRoot(pipe)

	startDate, hasStart := ctx.Value(pipeline.RunConfigStartDate).(time.Time)
	endDate, hasEnd := ctx.Value(pipeline.RunConfigEndDate).(time.Time)
	executionDate, hasExecution := ctx.Value(pipeline.RunConfigExecutionDate).(time.Time)
	if !hasStart || !hasEnd || !hasExecution {
		if !defaultInterval {
			return r.WithRepositoryRoot(repositoryRoot), nil
		}
		executionDate = time.Now().UTC()
		startDate = date.StartOfYesterdayUTC(executionDate)
		endDate = startDate.Add(24*time.Hour - time.Nanosecond)
	}
	runID, _ := ctx.Value(pipeline.RunConfigRunID).(string)
	runFullRefresh, _ := ctx.Value(pipeline.RunConfigFullRefresh).(bool)
	fullRefresh := asset.FullRefreshEnabled(runFullRefresh)
	macroContent := r.macroContent
	if macroContent == "" {
		macroContent = pipelineMacroContent(pipe)
	}

	applyModifiers, ok := ctx.Value(pipeline.RunConfigApplyIntervalModifiers).(bool)
	if ok && applyModifiers {
		var err error
		startDate, endDate, err = modifyInterval(pipe, asset, startDate, endDate, executionDate, runID, fullRefresh, macroContent, repositoryRoot)
		if err != nil {
			return nil, err
		}
	}

	jinjaContext := defaultContext(&startDate, &endDate, &executionDate, pipe.Name, runID, fullRefresh)
	jinjaContext["this"] = asset.Name
	jinjaContext["var"] = pipe.Variables.Value()
	if pipe.SelectedVariant != "" {
		jinjaContext["variant"] = pipe.SelectedVariant
	}
	jinjaContext["commit_hash"] = pipe.Commit
	if env, ok := ctx.Value(config.EnvironmentContextKey).(*config.Environment); ok && env != nil {
		jinjaContext["schema_prefix"] = env.SchemaPrefix
		jinjaContext["table_prefix"] = env.TablePrefix
	}

	// Override built-in functions with platform-specific variants for this asset.
	jinjaContext["bruin"] = BuiltinFunctions(PlatformForAssetType(asset.Type))

	return &Renderer{
		context:         exec.NewContext(jinjaContext),
		queryRenderLock: &sync.Mutex{},
		macroContent:    macroContent,
		repositoryRoot:  repositoryRoot,
	}, nil
}

func findRenderErrorType(err error) string {
	message := err.Error()
	errorBits := strings.Split(message, ": ")
	innermostErr := errorBits[len(errorBits)-1]

	if strings.HasPrefix(innermostErr, "filter '") && strings.HasSuffix(innermostErr, "' not found") {
		return innermostErr
	} else if strings.HasPrefix(innermostErr, "Unable to evaluate name ") {
		match := missingVariableRegex.FindStringSubmatch(innermostErr)
		if len(match) <= 2 {
			return "missing variable '" + match[1] + "'"
		}

		return innermostErr
	} else if match := notCallableRegex.FindStringSubmatch(innermostErr); match != nil {
		// Gonja reports both undefined names and defined non-callable values this way.
		return "'" + match[1] + "' is not callable, make sure it is a defined macro or function"
	} else if unknownMethodRegex.MatchString(innermostErr) {
		return innermostErr
	}

	return ""
}

func findParserErrorType(err error) string {
	message := err.Error()

	if strings.Contains(message, "Unexpected EOF, expected tag else or endfor") {
		match := locationRegex.FindString(message)
		return "missing 'endfor' at " + match
	} else if strings.Contains(message, "Unexpected EOF, expected tag elif or else or endif") {
		match := locationRegex.FindString(message)
		return "missing end of the 'if' condition at " + match + ", did you forget to add 'endif'?"
	}

	return ""
}

// assetTypePlatform maps asset types directly to their SQL generation platform.
var assetTypePlatform = map[pipeline.AssetType]Platform{
	pipeline.AssetTypeBigqueryQuery:       PlatformBigQuery,
	pipeline.AssetTypeBigqueryTableSensor: PlatformBigQuery,
	pipeline.AssetTypeBigquerySeed:        PlatformBigQuery,
	pipeline.AssetTypeBigquerySource:      PlatformBigQuery,
	pipeline.AssetTypeBigqueryQuerySensor: PlatformBigQuery,

	pipeline.AssetTypeSnowflakeQuery:       PlatformSnowflake,
	pipeline.AssetTypeSnowflakeQuerySensor: PlatformSnowflake,
	pipeline.AssetTypeSnowflakeTableSensor: PlatformSnowflake,
	pipeline.AssetTypeSnowflakeSeed:        PlatformSnowflake,
	pipeline.AssetTypeSnowflakeSource:      PlatformSnowflake,

	pipeline.AssetTypePostgresQuery:       PlatformPostgres,
	pipeline.AssetTypePostgresSeed:        PlatformPostgres,
	pipeline.AssetTypePostgresQuerySensor: PlatformPostgres,
	pipeline.AssetTypePostgresTableSensor: PlatformPostgres,
	pipeline.AssetTypePostgresSource:      PlatformPostgres,

	pipeline.AssetTypeRedshiftQuery:       PlatformRedshift,
	pipeline.AssetTypeRedshiftSeed:        PlatformRedshift,
	pipeline.AssetTypeRedshiftQuerySensor: PlatformRedshift,
	pipeline.AssetTypeRedshiftSource:      PlatformRedshift,
	pipeline.AssetTypeRedshiftTableSensor: PlatformRedshift,

	pipeline.AssetTypeMySQLQuery:       PlatformMySQL,
	pipeline.AssetTypeMySQLSeed:        PlatformMySQL,
	pipeline.AssetTypeMySQLQuerySensor: PlatformMySQL,
	pipeline.AssetTypeMySQLTableSensor: PlatformMySQL,

	pipeline.AssetTypeDorisQuery:       PlatformDoris,
	pipeline.AssetTypeDorisSeed:        PlatformDoris,
	pipeline.AssetTypeDorisQuerySensor: PlatformDoris,
	pipeline.AssetTypeDorisTableSensor: PlatformDoris,
	pipeline.AssetTypeDorisSource:      PlatformDoris,

	pipeline.AssetTypeStarRocksQuery:       PlatformStarRocks,
	pipeline.AssetTypeStarRocksSeed:        PlatformStarRocks,
	pipeline.AssetTypeStarRocksQuerySensor: PlatformStarRocks,
	pipeline.AssetTypeStarRocksTableSensor: PlatformStarRocks,
	pipeline.AssetTypeStarRocksSource:      PlatformStarRocks,

	pipeline.AssetTypeDuckDBQuery:       PlatformDuckDB,
	pipeline.AssetTypeDuckDBSeed:        PlatformDuckDB,
	pipeline.AssetTypeDuckDBQuerySensor: PlatformDuckDB,
	pipeline.AssetTypeDuckDBSource:      PlatformDuckDB,
	pipeline.AssetTypeMotherduckQuery:   PlatformDuckDB,

	pipeline.AssetTypeDatabricksQuery:       PlatformDatabricks,
	pipeline.AssetTypeDatabricksSeed:        PlatformDatabricks,
	pipeline.AssetTypeDatabricksQuerySensor: PlatformDatabricks,
	pipeline.AssetTypeDatabricksSource:      PlatformDatabricks,
	pipeline.AssetTypeDatabricksTableSensor: PlatformDatabricks,

	pipeline.AssetTypeSparkQuery:       PlatformSpark,
	pipeline.AssetTypeFabricSparkQuery: PlatformSpark,
	pipeline.AssetTypeSparkSeed:        PlatformSpark,
	pipeline.AssetTypeSparkQuerySensor: PlatformSpark,
	pipeline.AssetTypeSparkSource:      PlatformSpark,
	pipeline.AssetTypeSparkTableSensor: PlatformSpark,

	pipeline.AssetTypeMsSQLQuery:       PlatformMSSQL,
	pipeline.AssetTypeMsSQLSeed:        PlatformMSSQL,
	pipeline.AssetTypeMsSQLQuerySensor: PlatformMSSQL,
	pipeline.AssetTypeMsSQLTableSensor: PlatformMSSQL,
	pipeline.AssetTypeMsSQLSource:      PlatformMSSQL,

	pipeline.AssetTypeClickHouse:            PlatformClickhouse,
	pipeline.AssetTypeClickHouseSeed:        PlatformClickhouse,
	pipeline.AssetTypeClickHouseQuerySensor: PlatformClickhouse,
	pipeline.AssetTypeClickHouseTableSensor: PlatformClickhouse,
	pipeline.AssetTypeClickHouseSource:      PlatformClickhouse,

	pipeline.AssetTypeAthenaQuery:       PlatformAthena,
	pipeline.AssetTypeAthenaSeed:        PlatformAthena,
	pipeline.AssetTypeAthenaSQLSensor:   PlatformAthena,
	pipeline.AssetTypeAthenaTableSensor: PlatformAthena,
	pipeline.AssetTypeAthenaSource:      PlatformAthena,

	pipeline.AssetTypeTrinoQuery:       PlatformTrino,
	pipeline.AssetTypeTrinoQuerySensor: PlatformTrino,

	pipeline.AssetTypeSynapseQuery:       PlatformSynapse,
	pipeline.AssetTypeSynapseSeed:        PlatformSynapse,
	pipeline.AssetTypeSynapseQuerySensor: PlatformSynapse,
	pipeline.AssetTypeSynapseSource:      PlatformSynapse,

	pipeline.AssetTypeOracleQuery:  PlatformOracle,
	pipeline.AssetTypeOracleSource: PlatformOracle,

	pipeline.AssetTypeFabricQuery:             PlatformFabric,
	pipeline.AssetTypeFabricSource:            PlatformFabric,
	pipeline.AssetTypeFabricSeed:              PlatformFabric,
	pipeline.AssetTypeFabricQuerySensor:       PlatformFabric,
	pipeline.AssetTypeFabricTableSensor:       PlatformFabric,
	pipeline.AssetTypeFabricQueryLegacy:       PlatformFabric,
	pipeline.AssetTypeFabricSeedLegacy:        PlatformFabric,
	pipeline.AssetTypeFabricQuerySensorLegacy: PlatformFabric,
	pipeline.AssetTypeFabricTableSensorLegacy: PlatformFabric,

	pipeline.AssetTypeVerticaQuery:       PlatformVertica,
	pipeline.AssetTypeVerticaSeed:        PlatformVertica,
	pipeline.AssetTypeVerticaQuerySensor: PlatformVertica,
	pipeline.AssetTypeVerticaTableSensor: PlatformVertica,
	pipeline.AssetTypeVerticaSource:      PlatformVertica,
}

// PlatformForAssetType resolves the SQL generation platform for the given asset type.
func PlatformForAssetType(assetType pipeline.AssetType) Platform {
	if p, ok := assetTypePlatform[assetType]; ok {
		return p
	}
	return PlatformDefault
}

// this ugly interface is needed to avoid circular dependencies and the ability to create different renderer instances per asset.
type RendererInterface interface {
	Render(query string) (string, error)
	CloneForAsset(ctx context.Context, pipeline *pipeline.Pipeline, asset *pipeline.Asset) (RendererInterface, error)
}
