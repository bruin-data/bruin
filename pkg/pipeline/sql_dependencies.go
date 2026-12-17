package pipeline

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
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
	validationPrefix string
	// Record physical reads only when checking names before writing a variant.
	reads map[string]bool
}

func (p *Pipeline) sqlAssetIndex(ctx context.Context) sqlAssetIndex {
	prefix, _ := ctx.Value(RunConfigValidationSchemaPrefix).(string)
	return p.newSQLAssetIndex(prefix)
}

func (p *Pipeline) newSQLAssetIndex(validationPrefix string) sqlAssetIndex {
	index := make(map[string]*Asset, len(p.Assets))
	for _, a := range p.Assets {
		key := strings.ToLower(prefixSchemaComponent(a.Name, validationPrefix))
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

// MissingSQLDependencies matches read tables in the rendered query to pipeline assets.
// Assets that opted out of SQL inference with `depends: []` have none.
func (p *Pipeline) MissingSQLDependencies(a *Asset, renderedSQL string) ([]string, error) {
	if !a.CheckSQLDependencies() {
		return []string{}, nil
	}
	return p.newSQLAssetIndex("").missing(a, renderedSQL)
}

// CheckSQLDependencies reports whether dependency checking or filling applies.
func (a *Asset) CheckSQLDependencies() bool {
	return a != nil && a.IsSQLAsset() && (!a.explicitEmptyDepends || len(a.declaredUpstreams()) > 0)
}

// InvalidQueryError distinguishes render and syntax errors from incomplete dependency analysis.
type InvalidQueryError struct{ Err error }

func (e *InvalidQueryError) Error() string { return e.Err.Error() }
func (e *InvalidQueryError) Unwrap() error { return e.Err }

func (idx sqlAssetIndex) missing(a *Asset, query string) ([]string, error) {
	names, err := sqlengine.SourceTables(query, SQLAssetDialects[a.Type])
	if err != nil {
		err = fmt.Errorf("failed to get used tables: %w", err)
		if sqlengine.IsSyntaxError(err) {
			err = &InvalidQueryError{Err: err}
		}
		return []string{}, err
	}
	seen := map[string]bool{strings.ToLower(a.Name): true}
	for _, dep := range a.Upstreams {
		if dep.Type == selectorAssetDependencyType {
			seen[strings.ToLower(dep.Value)] = true
		}
	}
	result := []string{}
	prefix := cmp.Or(idx.validationPrefix, a.schemaPrefix)
	for _, name := range names {
		if idx.reads != nil {
			idx.reads[strings.ToLower(name)] = true
		}
		up := idx.byName[strings.ToLower(prefixSchemaComponent(name, prefix))]
		if up == nil && prefix != "" {
			up = idx.byName[strings.ToLower(name)]
		}
		if up == nil || idx.pipeline.differentSQLConnections(a, up) {
			continue
		}
		key := strings.ToLower(up.Name)
		if !seen[key] {
			result = append(result, up.Name)
			seen[key] = true
		}
	}
	slices.Sort(result)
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

// MissingSQLDependenciesForAsset renders the queries the asset may execute and
// returns their missing dependencies. A persisted declaration must cover both
// refresh modes and respect the same declared execution order as inference.
func (p *Pipeline) MissingSQLDependenciesForAsset(ctx context.Context, a *Asset, render SQLDependencyRenderer, forDeclaration bool) ([]string, error) {
	if !a.CheckSQLDependencies() {
		return nil, nil
	}
	return p.sqlAssetIndex(ctx).dependenciesForAsset(ctx, p, a, render, forDeclaration)
}

// SQLDependenciesForFill verifies that the declaration can be resolved without
// defaults a run can override. A variant's own values take precedence over --var.
func (p *Pipeline) SQLDependenciesForFill(ctx context.Context, a *Asset, render SQLDependencyRenderer, factory VariantRendererFactory) ([]string, error) {
	pinned := p.Variants[p.SelectedVariant]
	if !a.CheckSQLDependencies() || len(pinned) == len(p.Variables) {
		return p.MissingSQLDependenciesForAsset(ctx, a, render, true)
	}
	idx := p.sqlAssetIndex(ctx)
	if p.SelectedVariant != "" {
		idx.reads = make(map[string]bool)
	}
	deps, err := idx.dependenciesForAsset(ctx, p, a, render, true)
	if err != nil || len(deps) == 0 {
		return deps, err
	}
	if len(idx.reads) > 0 {
		renderName := factory(pinned, p.SelectedVariant)
		for _, source := range p.Assets {
			if source.nameTemplate == "" || source == a || p.differentSQLConnections(a, source) {
				continue
			}
			if name, err := renderName(source.nameTemplate); err == nil && name == source.Name {
				continue
			}
			// An external table today may match a local asset after --var.
			// Literal text outside the template limits which reads can match.
			template := strings.ToLower(source.nameTemplate)
			prefix := template[:strings.IndexByte(template, '{')]
			suffix := template[strings.LastIndexByte(template, '}')+1:]
			for name := range idx.reads {
				if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix) {
					return nil, fmt.Errorf("cannot verify upstream %q of asset %q without runtime variables; keep SQL inference or declare the intended upstreams", source.nameTemplate, a.Name)
				}
			}
		}
	}
	if p.readsRunVariables(a, pinned) {
		return nil, fmt.Errorf("cannot verify dependencies for asset %q without runtime variables; keep SQL inference or declare the intended upstreams", a.Name)
	}
	if a.hasSQLDependencyTemplates() || a.hasCustomCheckTemplates() {
		// Templates can still reach variables indirectly.
		fixed := *p
		fixed.Variables = make(Variables, len(pinned))
		for name := range pinned {
			fixed.Variables[name] = p.Variables[name]
		}
		stable, err := idx.dependenciesForAsset(ctx, &fixed, a, render, true)
		if err != nil || !slices.Equal(deps, stable) {
			return nil, fmt.Errorf("cannot verify dependencies for asset %q without runtime variables; keep SQL inference or declare the intended upstreams", a.Name)
		}
	}
	return deps, nil
}

func (idx sqlAssetIndex) dependenciesForAsset(ctx context.Context, p *Pipeline, a *Asset, render SQLDependencyRenderer, forDeclaration bool) ([]string, error) {
	if !forDeclaration {
		return idx.resolve(ctx, p, a, render)
	}
	blocked := reachableDeclaredDownstream(a.Name, buildDeclaredDownstreamGraph(p.Assets))
	resolve := func(ctx context.Context, asset *Asset) ([]string, error) {
		deps, err := idx.resolve(ctx, p, asset, render)
		return slices.DeleteFunc(deps, func(name string) bool { return blocked[name] }), err
	}
	if !a.FullRefreshEnabled(true) || !a.hasSQLDependencyTemplates() && !a.hasCustomCheckTemplates() {
		return resolve(ctx, a)
	}
	// An environment can restrict even an asset-level full_refresh request.
	// Compare both possible queries without changing the loaded asset.
	ordinaryAsset := *a
	restricted := true
	ordinaryAsset.RefreshRestricted = &restricted
	ordinary, err := resolve(context.WithValue(ctx, RunConfigFullRefresh, false), &ordinaryAsset)
	if err != nil {
		return nil, err
	}
	full, err := resolve(context.WithValue(ctx, RunConfigFullRefresh, true), a)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(ordinary, full) {
		return nil, fmt.Errorf("asset %q needs different dependencies on ordinary and full-refresh runs; keep SQL inference or declare the intended upstreams", a.Name)
	}
	return ordinary, nil
}

var (
	templateTag      = regexp.MustCompile(`(?s)\{\{.*?\}\}|\{%.*?%\}`)
	variableAccess   = regexp.MustCompile(`\bvar\b(\s*\.\s*([A-Za-z_]\w*)|\s*\[\s*["']([^"']+)["']\s*\])?`)
	variableAccessor = map[string]bool{"get": true, "items": true, "keys": true, "values": true}
)

// readsRunVariables reports whether the asset's templates can read a variable
// that --var overrides. Rendering one fallback value cannot show that every
// other value selects the same tables.
func (p *Pipeline) readsRunVariables(a *Asset, pinned map[string]any) bool {
	sources := make([]string, 0, 1+len(a.Hooks.Pre)+len(p.Macros))
	sources = append(sources, a.ExecutableFile.Content)
	for _, hook := range a.Hooks.Pre {
		sources = append(sources, hook.Query)
	}
	for _, check := range a.CustomChecks {
		sources = append(sources, check.Query)
	}
	for _, macro := range p.Macros {
		sources = append(sources, string(macro))
	}
	for _, source := range sources {
		for _, tag := range templateTag.FindAllString(source, -1) {
			for _, m := range variableAccess.FindAllStringSubmatch(tag, -1) {
				name := cmp.Or(m[2], m[3])
				if _, ok := pinned[name]; !ok || name == "" || variableAccessor[name] {
					return true
				}
			}
		}
	}
	return false
}

func (a *Asset) hasCustomCheckTemplates() bool {
	return slices.ContainsFunc(a.CustomChecks, func(c CustomCheck) bool {
		return containsTemplate(c.Query) || strings.Contains(c.Query, "{#")
	})
}

func (a *Asset) hasSQLDependencyTemplates() bool {
	templated := func(sql string) bool { return containsTemplate(sql) || strings.Contains(sql, "{#") }
	return templated(a.ExecutableFile.Content) || slices.ContainsFunc(a.Hooks.Pre, func(h Hook) bool {
		return templated(h.Query)
	})
}

func (idx sqlAssetIndex) resolve(ctx context.Context, p *Pipeline, a *Asset, render SQLDependencyRenderer) ([]string, error) {
	if !a.hasSQLDependencyTemplates() {
		deps, err := idx.missing(a, WrapHooks(a.ExecutableFile.Content, Hooks{Pre: a.Hooks.Pre}, nil, a.Type))
		return mergeDependencies(deps, idx.customCheckDependencies(ctx, p, a, a, render)), err
	}
	if render == nil {
		return nil, fmt.Errorf("no SQL dependency renderer for asset %q", a.Name)
	}
	renderAsset := a
	if idx.validationPrefix != "" {
		// The SQL template's "this" value uses the physical table name.
		physical := *a
		physical.Name = prefixSchemaComponent(a.Name, idx.validationPrefix)
		renderAsset = &physical
	}
	rendered, err := render(ctx, p, renderAsset, false)
	var deps []string
	if err == nil {
		deps, err = idx.missing(a, rendered)
	} else {
		err = &InvalidQueryError{Err: fmt.Errorf("failed to render the query before parsing the SQL: %w", err)}
	}
	deps = mergeDependencies(deps, idx.customCheckDependencies(ctx, p, renderAsset, a, render))
	runFullRefresh, _ := ctx.Value(RunConfigFullRefresh).(bool)
	if a.FullRefreshEnabled(runFullRefresh) || !a.Materialization.LoadsExistingTable() {
		return deps, err
	}
	// The runtime can switch to the bootstrap query after scheduling, even
	// when full refresh is restricted.
	fullRefreshSQL, renderErr := render(ctx, p, renderAsset, true)
	if renderErr != nil || fullRefreshSQL == "" || fullRefreshSQL == rendered {
		return deps, errors.Join(err, renderErr)
	}
	fullRefreshDeps, parseErr := idx.missing(a, fullRefreshSQL)
	return mergeDependencies(deps, fullRefreshDeps), errors.Join(err, parseErr)
}

// customCheckDependencies returns the assets that custom checks read, since
// checks run after the asset and need those tables in place. Checks that fail
// to render or parse are skipped so they cannot fail the asset's analysis.
func (idx sqlAssetIndex) customCheckDependencies(ctx context.Context, p *Pipeline, renderAsset, a *Asset, render SQLDependencyRenderer) []string {
	var deps []string
	for _, check := range a.CustomChecks {
		sql := check.Query
		if strings.TrimSpace(sql) == "" {
			continue
		}
		if containsTemplate(sql) || strings.Contains(sql, "{#") {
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
		found, err := idx.missing(a, sql)
		if err != nil {
			continue
		}
		deps = append(deps, found...)
	}
	return deps
}

func mergeDependencies(deps, more []string) []string {
	if len(more) == 0 {
		return deps
	}
	deps = slices.Concat(deps, more)
	slices.Sort(deps)
	return slices.Compact(deps)
}

// InferSQLDependencies adds SQL edges to a pipeline with its configured
// dependencies already linked and its destination connections resolved.
func (b *Builder) InferSQLDependencies(ctx context.Context, p *Pipeline) {
	idx := p.sqlAssetIndex(ctx)
	declaredDownstream := buildDeclaredDownstreamGraph(p.Assets)
	for _, a := range p.Assets {
		if !a.NeedsSQLDependencyInference(nil) {
			continue
		}
		// A rendering or parsing error can be reported by the used-tables validator.
		deps, _ := idx.resolve(ctx, p, a, b.config.RenderSQL)
		if len(deps) == 0 {
			continue
		}
		blocked := reachableDeclaredDownstream(a.Name, declaredDownstream)
		for _, dep := range deps {
			if blocked[dep] {
				continue
			}
			a.Upstreams = append(a.Upstreams, Upstream{Type: selectorAssetDependencyType, Value: dep, Mode: UpstreamModeFull, Columns: []DependsColumn{}, Implicit: true})
			up := p.GetAssetByName(dep)
			a.AddUpstream(up)
			up.AddDownstream(a)
		}
	}
}

func buildDeclaredDownstreamGraph(assets []*Asset) map[string][]string {
	downstream := make(map[string][]string)
	for _, a := range assets {
		for _, u := range a.Upstreams {
			if (u.Type != "" && u.Type != selectorAssetDependencyType) || u.Mode == UpstreamModeSymbolic || u.Value == "" {
				continue
			}
			downstream[u.Value] = append(downstream[u.Value], a.Name)
		}
	}
	return downstream
}

// reachableDeclaredDownstream returns every asset that already transitively depends on start
// through pre-inference dependencies, so SQL inference does not contradict them with a cycle.
func reachableDeclaredDownstream(start string, downstream map[string][]string) map[string]bool {
	next := downstream[start]
	if len(next) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(next))
	queue := slices.Clone(next)
	for _, n := range queue {
		seen[n] = true
	}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		for _, child := range downstream[curr] {
			if !seen[child] {
				seen[child] = true
				queue = append(queue, child)
			}
		}
	}
	return seen
}
