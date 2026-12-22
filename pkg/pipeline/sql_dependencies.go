package pipeline

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// SQLAssetDialects maps executable SQL asset types to their parser dialect.
var SQLAssetDialects = map[AssetType]string{
	AssetTypeBigqueryQuery:     "bigquery",
	AssetTypeSnowflakeQuery:    "snowflake",
	AssetTypePostgresQuery:     "postgres",
	AssetTypeMySQLQuery:        "mysql",
	AssetTypeDorisQuery:        "doris",
	AssetTypeStarRocksQuery:    "starrocks",
	AssetTypeRedshiftQuery:     "redshift",
	AssetTypeAthenaQuery:       "athena",
	AssetTypeTrinoQuery:        "trino",
	AssetTypeDremioQuery:       "dremio",
	AssetTypeSailQuery:         "spark",
	AssetTypeSparkQuery:        "spark",
	AssetTypeFabricSparkQuery:  "spark",
	AssetTypeClickHouse:        "clickhouse",
	AssetTypeDatabricksQuery:   "databricks",
	AssetTypeMsSQLQuery:        "tsql",
	AssetTypeSynapseQuery:      "synapse",
	AssetTypeDuckDBQuery:       "duckdb",
	AssetTypeMotherduckQuery:   "duckdb",
	AssetTypeOracleQuery:       "oracle",
	AssetTypeFabricQuery:       "fabric",
	AssetTypeFabricQueryLegacy: "fabric",
	AssetTypeVerticaQuery:      "vertica",
}

// declaredUpstreams returns the dependencies that belong in the asset definition.
func (a *Asset) declaredUpstreams() []Upstream {
	var declared []Upstream
	for _, dep := range a.Upstreams {
		if !dep.Implicit {
			declared = append(declared, dep)
		}
	}
	return declared
}

// JSONPatchContext supplies pipeline-derived upstreams so ApplyJSONPatch can
// avoid persisting inherited defaults or unchanged SQL-inferred dependencies
// even when the caller omits the `implicit` flag. HasInferredSet distinguishes
// an asset whose inferred set was resolved (possibly empty) from calls with no
// pipeline context.
type JSONPatchContext struct {
	DefaultUpstreams  []Upstream
	InferredUpstreams []Upstream
	HasInferredSet    bool
}

// ApplyJSONPatch applies the editor's partial asset payload. Removing the last
// declaration opts out of inference. A patch targeting just upstreams declares
// the non-default entries it sends, so an empty result opts out. A full
// metadata round trip of an asset with no declarations preserves omission even
// if the caller strips `implicit` from unchanged derived upstreams.
func (a *Asset) ApplyJSONPatch(body []byte, patchCtx ...JSONPatchContext) error {
	var patch map[string]json.RawMessage
	if err := json.Unmarshal(body, &patch); err != nil {
		return err
	}
	preDeclared := a.declaredUpstreams()
	hadDeclarations := len(preDeclared) > 0
	// A supplied list replaces the old one. Reusing slice elements during
	// unmarshalling can carry a previous edge's mode or provenance into a new one.
	upstreams, present := patch["upstreams"]
	if present {
		a.Upstreams = nil
	}
	if err := json.Unmarshal(body, a); err != nil {
		return err
	}
	var ctx JSONPatchContext
	if len(patchCtx) > 0 {
		ctx = patchCtx[0]
	}
	isInheritedDefault := func(u Upstream) bool {
		return containsMatchingUpstream(ctx.DefaultUpstreams, u) && !containsMatchingUpstream(preDeclared, u)
	}
	if present {
		for i := range a.Upstreams {
			u := &a.Upstreams[i]
			if isInheritedDefault(*u) {
				u.Implicit = true
			} else if hadDeclarations || a.explicitEmptyDepends || (u.Type == "uri" && len(ctx.DefaultUpstreams) > 0) {
				// Only unchanged defaults can be implicit when SQL inference
				// is disabled. SQL inference never produces a URI.
				u.Implicit = false
			}
		}
	}
	if mode, hasMode := patch["explicit_empty_depends"]; hasMode {
		return json.Unmarshal(mode, &a.explicitEmptyDepends)
	}
	if !present {
		return nil
	}
	isNull := string(bytes.TrimSpace(upstreams)) == "null"
	if len(patch) == 1 {
		for i := range a.Upstreams {
			if !isInheritedDefault(a.Upstreams[i]) {
				a.Upstreams[i].Implicit = false
			}
		}
	} else if !hadDeclarations && !isNull {
		// Use the graph the editor saw. Older clients can omit the snapshot,
		// in which case the freshly resolved graph is the best comparison.
		if snapshot, ok := patch["inferred_upstreams"]; ok && !a.explicitEmptyDepends {
			var names []string
			if err := json.Unmarshal(snapshot, &names); err != nil {
				return err
			}
			if names != nil {
				ctx.HasInferredSet = true
				ctx.InferredUpstreams = make([]Upstream, 0, len(names))
				for _, name := range names {
					ctx.InferredUpstreams = append(ctx.InferredUpstreams, Upstream{Type: selectorAssetDependencyType, Value: name, Mode: UpstreamModeFull})
				}
			}
		}
		var submittedNonDefault []Upstream
		for _, u := range a.Upstreams {
			if !isInheritedDefault(u) {
				submittedNonDefault = append(submittedNonDefault, u)
			}
		}
		if ctx.HasInferredSet {
			var expectedInferred []Upstream
			for _, u := range ctx.InferredUpstreams {
				if !isInheritedDefault(u) {
					expectedInferred = append(expectedInferred, u)
				}
			}
			if UpstreamsMatchSet(submittedNonDefault, expectedInferred) {
				for i := range a.Upstreams {
					a.Upstreams[i].Implicit = true
				}
			} else {
				// The submitted non-default list differs from the inferred set
				// (entries were added, modified, or cleared), so persist the edit.
				for i := range a.Upstreams {
					if !isInheritedDefault(a.Upstreams[i]) {
						a.Upstreams[i].Implicit = false
					}
				}
				if len(a.declaredUpstreams()) == 0 {
					a.explicitEmptyDepends = true
				}
			}
		} else if len(a.declaredUpstreams()) > 0 {
			for i := range a.Upstreams {
				if !isInheritedDefault(a.Upstreams[i]) {
					a.Upstreams[i].Implicit = false
				}
			}
		}
	}
	if hadDeclarations || len(patch) == 1 || isNull {
		a.explicitEmptyDepends = !isNull && len(a.declaredUpstreams()) == 0
	}
	return nil
}

func upstreamMatches(a, b Upstream) bool {
	typeA := a.Type
	if typeA == "" {
		typeA = selectorAssetDependencyType
	}
	typeB := b.Type
	if typeB == "" {
		typeB = selectorAssetDependencyType
	}
	modeA := a.Mode
	if !modeA.IsValid() {
		modeA = UpstreamModeFull
	}
	modeB := b.Mode
	if !modeB.IsValid() {
		modeB = UpstreamModeFull
	}
	return typeA == typeB &&
		a.Value == b.Value &&
		modeA == modeB &&
		maps.Equal(a.Metadata, b.Metadata)
}

func containsMatchingUpstream(list []Upstream, target Upstream) bool {
	return slices.ContainsFunc(list, func(u Upstream) bool {
		return upstreamMatches(u, target)
	})
}

// UpstreamsMatchSet reports whether two upstream slices contain the same set
// of dependencies. Column lineage enriches Columns during parse-asset without
// changing the declaration. Ignore those annotations, order, duplicates and Implicit.
func UpstreamsMatchSet(candidates, expected []Upstream) bool {
	if len(candidates) == 0 && len(expected) == 0 {
		return true
	}
	if len(expected) == 0 || len(candidates) == 0 {
		return false
	}
	for _, c := range candidates {
		if !containsMatchingUpstream(expected, c) {
			return false
		}
	}
	for _, e := range expected {
		if !containsMatchingUpstream(candidates, e) {
			return false
		}
	}
	return true
}

type sqlAssetIndex struct {
	pipeline *Pipeline
	byName   map[string]*Asset
	// Validation indexes physical table names while keeping the logical
	// asset names used by policies and explicit dependencies.
	validationPrefix NamePrefix
}

func (p *Pipeline) sqlAssetIndex(ctx context.Context) sqlAssetIndex {
	validationPrefix, _ := ctx.Value(RunConfigValidationNamePrefix).(NamePrefix)
	index := make(map[string]*Asset, len(p.Assets))
	for _, a := range p.Assets {
		key := strings.ToLower(validationPrefix.Apply(a.Name))
		if _, exists := index[key]; exists {
			// Two assets differing only by case cannot be resolved unambiguously.
			index[key] = nil
		} else {
			index[key] = a
		}
	}
	return sqlAssetIndex{pipeline: p, byName: index, validationPrefix: validationPrefix}
}

// A connectionless asset can still represent a table. Only discard a match
// when both assets have known, different destination connections.
func (p *Pipeline) differentSQLConnections(reader, source *Asset) bool {
	if source.Connection == "" && (source.Type == AssetTypeEmpty || source.Type == AssetTypePython && source.Materialization.Type == "") {
		return false
	}
	from, _ := p.GetConnectionNameForAsset(source)
	to, _ := p.GetConnectionNameForAsset(reader)
	return from != "" && to != "" && from != to
}

// OptsOutOfSQLDependencies reports whether the asset sets `depends: []`.
func (a *Asset) OptsOutOfSQLDependencies() bool {
	return a.explicitEmptyDepends && len(a.declaredUpstreams()) == 0
}

// sources returns the names of the assets the rendered query reads. Callers
// can ignore syntax errors, since validation reports them.
func (idx sqlAssetIndex) sources(a *Asset, query string) ([]string, error) {
	names, err := sqlengine.SourceTables(query, SQLAssetDialects[a.Type])
	if err != nil {
		return nil, err
	}
	var result []string
	prefix := cmp.Or(idx.validationPrefix, a.namePrefix)
	for _, name := range names {
		up := idx.byName[strings.ToLower(prefix.Apply(name))]
		if up == nil && !prefix.IsZero() {
			up = idx.byName[strings.ToLower(name)]
		}
		if up != nil && !strings.EqualFold(up.Name, a.Name) && !idx.pipeline.differentSQLConnections(a, up) {
			result = append(result, up.Name)
		}
	}
	return result, nil
}

// NeedsSQLDependencyInference reports whether resolving this asset's upstreams
// requires the rest of the pipeline. Raw assets can inherit their SQL type.
func (a *Asset) NeedsSQLDependencyInference(defaults *DefaultValues) bool {
	if a == nil || a.explicitEmptyDepends || !strings.HasSuffix(a.ExecutableFile.Path, ".sql") {
		return false
	}
	typ := a.Type
	if typ == "" && defaults != nil {
		typ = AssetType(defaults.Type)
	}
	return IsSQLAssetType(typ) && !slices.ContainsFunc(a.Upstreams, func(u Upstream) bool { return !u.Implicit })
}

func isTemplatedSQL(sql string) bool {
	return containsTemplate(sql) || strings.Contains(sql, "{#")
}

// resolve returns the assets read by any query the asset may execute. A query
// that fails to render or parse contributes nothing, so it cannot fail a load.
func (idx sqlAssetIndex) resolve(ctx context.Context, p *Pipeline, a *Asset, render SQLDependencyRenderer) []string {
	renderAsset := a
	if !idx.validationPrefix.IsZero() {
		// The SQL template's "this" value uses the physical table name.
		physical := *a
		physical.Name = idx.validationPrefix.Apply(a.Name)
		renderAsset = &physical
	}
	deps := idx.customCheckSources(ctx, p, renderAsset, a, render)

	script, found, err := idx.scriptSources(ctx, p, renderAsset, a, render)
	if err != nil && len(a.Hooks.Post) > 0 {
		// Don't lose the main query's sources to a post-hook that can't be analyzed.
		withoutPost := *renderAsset
		withoutPost.Hooks.Post = nil
		script, found, _ = idx.scriptSources(ctx, p, &withoutPost, a, render)
	}
	deps = append(deps, found...)
	runFullRefresh, _ := ctx.Value(RunConfigFullRefresh).(bool)
	if a.FullRefreshEnabled(runFullRefresh) || !a.Materialization.LoadsExistingTable() {
		return deps
	}
	deps = append(deps, idx.materializationSources(ctx, p, renderAsset, a, render)...)
	if render == nil || !isTemplatedSQL(a.ExecutableFile.Content) {
		return deps
	}
	// The runtime can switch to the bootstrap query after scheduling, even
	// when full refresh is restricted.
	firstRun, err := render(ctx, p, renderAsset, true)
	if err == nil && firstRun != "" && firstRun != script {
		found, _ := idx.sources(a, firstRun)
		deps = append(deps, found...)
	}
	return deps
}

// materializationSources analyzes the SQL expressions that the materializer adds
// to the statements it generates.
func (idx sqlAssetIndex) materializationSources(ctx context.Context, p *Pipeline, renderAsset, a *Asset, render SQLDependencyRenderer) []string {
	var expressions []string
	switch a.Materialization.Strategy { //nolint:exhaustive // Other strategies don't use these expressions.
	case MaterializationStrategyMerge:
		for _, column := range a.Columns {
			if !column.PrimaryKey && usesMergeSQL(a.Type) { // Keys are never updated.
				expressions = append(expressions, column.MergeSQL)
			}
		}
		if a.Type != AssetTypeStarRocksQuery { // Its merge is a plain INSERT.
			expressions = append(expressions, a.Materialization.IncrementalPredicate)
		}
	case MaterializationStrategyDeleteInsert:
		expressions = append(expressions, a.Materialization.IncrementalPredicate)
	}
	var deps []string
	for _, expression := range expressions {
		if strings.TrimSpace(expression) == "" {
			continue
		}
		// The new line ends a trailing comment.
		statement := *renderAsset
		statement.ExecutableFile.Content = "SELECT 1 WHERE (" + expression + "\n)"
		statement.Hooks = Hooks{Pre: a.Hooks.Pre}
		_, found, _ := idx.scriptSources(ctx, p, &statement, a, render)
		deps = append(deps, found...)
	}
	return deps
}

// usesMergeSQL reports whether the platform's merge applies `merge_sql`.
func usesMergeSQL(t AssetType) bool {
	switch t { //nolint:exhaustive // The other platforms apply it or have no merge.
	case AssetTypeSynapseQuery, AssetTypeFabricQuery, AssetTypeFabricQueryLegacy, AssetTypeClickHouse:
		return false
	default:
		return true
	}
}

// scriptSources analyzes the asset's hooks and main query as one script, so
// that a temporary table created by one statement stays local to the asset.
func (idx sqlAssetIndex) scriptSources(ctx context.Context, p *Pipeline, renderAsset, a *Asset, render SQLDependencyRenderer) (string, []string, error) {
	templatedHook := func(h Hook) bool { return isTemplatedSQL(h.Query) }
	var script string
	if !isTemplatedSQL(renderAsset.ExecutableFile.Content) && !slices.ContainsFunc(renderAsset.Hooks.Pre, templatedHook) && !slices.ContainsFunc(renderAsset.Hooks.Post, templatedHook) {
		script = WrapHooks(renderAsset.ExecutableFile.Content, renderAsset.Hooks, nil, a.Type)
	} else {
		if render == nil {
			return "", nil, errors.New("no renderer for templated SQL")
		}
		var err error
		if script, err = render(ctx, p, renderAsset, false); err != nil {
			return "", nil, err
		}
	}
	found, err := idx.sources(a, script)
	return script, found, err
}

// customCheckSources returns the assets that custom checks read, since checks
// run after the asset and need those tables in place.
func (idx sqlAssetIndex) customCheckSources(ctx context.Context, p *Pipeline, renderAsset, a *Asset, render SQLDependencyRenderer) []string {
	var deps []string
	for _, check := range a.CustomChecks {
		sql := check.Query
		if strings.TrimSpace(sql) == "" {
			continue
		}
		if isTemplatedSQL(sql) {
			if render == nil {
				continue
			}
			checkAsset := *renderAsset
			checkAsset.ExecutableFile.Content = sql
			checkAsset.Hooks = Hooks{}
			rendered, err := render(ctx, p, &checkAsset, false)
			if err != nil {
				continue
			}
			sql = rendered
		}
		found, _ := idx.sources(a, sql)
		deps = append(deps, found...)
	}
	return deps
}

// DisableSQLDependencyInferenceEnv turns inference off for every pipeline, so a
// bad inference can be worked around without editing assets or downgrading.
const DisableSQLDependencyInferenceEnv = "BRUIN_DISABLE_SQL_DEPENDENCY_INFERENCE"

// InferSQLDependencies adds SQL edges to a pipeline with its configured
// dependencies already linked and its destination connections resolved.
//
// It only touches assets without declared dependencies, and never adds an edge
// that is part of a cycle: a pipeline that loads and runs without inference
// must keep doing so with it.
func (b *Builder) InferSQLDependencies(ctx context.Context, p *Pipeline) {
	if disabled, _ := strconv.ParseBool(os.Getenv(DisableSQLDependencyInferenceEnv)); disabled {
		return
	}
	idx := p.sqlAssetIndex(ctx)
	inferred := make(map[*Asset][]string)
	graph := make(map[string][]string, len(p.Assets))
	for _, a := range p.Assets {
		for _, u := range a.Upstreams {
			// Symbolic edges don't affect scheduling, but validation and lineage follow them.
			if u.Type == "" || u.Type == selectorAssetDependencyType {
				graph[a.Name] = append(graph[a.Name], u.Value)
			}
		}
		if !a.NeedsSQLDependencyInference(nil) {
			continue
		}
		deps := idx.resolve(ctx, p, a, b.config.RenderSQL)
		slices.Sort(deps)
		deps = slices.DeleteFunc(slices.Compact(deps), func(name string) bool {
			return slices.Contains(graph[a.Name], name) // A pipeline default already covers it.
		})
		inferred[a] = deps
		graph[a.Name] = append(graph[a.Name], deps...)
	}
	component := stronglyConnectedComponents(graph)
	for _, a := range p.Assets {
		for _, dep := range inferred[a] {
			// Skipping every inferred edge of a cycle, instead of just enough of
			// them to break it, keeps the result independent of the asset order.
			if component[dep] == component[a.Name] {
				continue
			}
			a.Upstreams = append(a.Upstreams, Upstream{Type: selectorAssetDependencyType, Value: dep, Mode: UpstreamModeFull, Columns: []DependsColumn{}, Implicit: true})
			up := p.GetAssetByName(dep)
			a.AddUpstream(up)
			up.AddDownstream(a)
		}
	}
}

// stronglyConnectedComponents maps each node to its component (Tarjan's
// algorithm). Two nodes share a component exactly when each can reach the other.
func stronglyConnectedComponents(graph map[string][]string) map[string]int {
	order := make(map[string]int, len(graph))
	low := make(map[string]int, len(graph))
	component := make(map[string]int, len(graph))
	var stack []string
	components := 0
	var visit func(string)
	visit = func(node string) {
		order[node] = len(order) + 1
		low[node] = order[node]
		stack = append(stack, node)
		for _, next := range graph[node] {
			if order[next] == 0 {
				visit(next)
				low[node] = min(low[node], low[next])
			} else if component[next] == 0 {
				low[node] = min(low[node], order[next])
			}
		}
		if low[node] != order[node] {
			return
		}
		components++
		for {
			last := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			component[last] = components
			if last == node {
				return
			}
		}
	}
	for node := range graph {
		if order[node] == 0 {
			visit(node)
		}
	}
	return component
}
