package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	if err := json.Unmarshal(body, a); err != nil {
		return err
	}
	var ctx JSONPatchContext
	if len(patchCtx) > 0 {
		ctx = patchCtx[0]
	}
	upstreams, present := patch["upstreams"]
	isInheritedDefault := func(u Upstream) bool {
		return containsMatchingUpstream(ctx.DefaultUpstreams, u) && !containsMatchingUpstream(preDeclared, u)
	}
	if present {
		for i := range a.Upstreams {
			if isInheritedDefault(a.Upstreams[i]) {
				a.Upstreams[i].Implicit = true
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
		slices.Equal(a.Columns, b.Columns) &&
		maps.Equal(a.Metadata, b.Metadata)
}

func containsMatchingUpstream(list []Upstream, target Upstream) bool {
	return slices.ContainsFunc(list, func(u Upstream) bool {
		return upstreamMatches(u, target)
	})
}

// UpstreamsMatchSet reports whether two upstream slices contain the same set
// of dependencies, ignoring order, duplicates, and the Implicit provenance flag.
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

type sqlAssetIndex map[string]*Asset

func newSQLAssetIndex(assets []*Asset) sqlAssetIndex {
	index := make(sqlAssetIndex, len(assets))
	for _, a := range assets {
		key := strings.ToLower(a.Name)
		if _, exists := index[key]; exists {
			// Two assets differing only by case cannot be resolved unambiguously.
			index[key] = nil
		} else {
			index[key] = a
		}
	}
	return index
}

// MissingSQLDependencies matches read tables in the rendered query to pipeline assets.
// Assets that opted out of SQL inference with `depends: []` have none.
func (p *Pipeline) MissingSQLDependencies(a *Asset, renderedSQL string) ([]string, error) {
	if !a.CheckSQLDependencies() {
		return []string{}, nil
	}
	return newSQLAssetIndex(p.Assets).missing(a, renderedSQL)
}

// CheckSQLDependencies reports whether dependency checking or filling applies.
func (a *Asset) CheckSQLDependencies() bool {
	return a != nil && a.IsSQLAsset() && (!a.explicitEmptyDepends || len(a.declaredUpstreams()) > 0)
}

func (idx sqlAssetIndex) missing(a *Asset, query string) ([]string, error) {
	names, err := sqlengine.SourceTables(query, SQLAssetDialects[a.Type])
	if err != nil {
		return []string{}, fmt.Errorf("failed to get used tables: %w", err)
	}
	seen := map[string]bool{strings.ToLower(a.Name): true}
	for _, dep := range a.Upstreams {
		if dep.Type == selectorAssetDependencyType {
			seen[strings.ToLower(dep.Value)] = true
		}
	}
	result := []string{}
	for _, name := range names {
		up := idx[strings.ToLower(prefixSchemaComponent(name, a.schemaPrefix))]
		if up == nil && a.schemaPrefix != "" {
			up = idx[strings.ToLower(name)]
		}
		if up == nil {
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
// returns their missing dependencies. A persisted declaration must cover both refresh modes.
func (p *Pipeline) MissingSQLDependenciesForAsset(ctx context.Context, a *Asset, render SQLDependencyRenderer, allRefreshModes bool) ([]string, error) {
	if !a.CheckSQLDependencies() {
		return nil, nil
	}
	idx := newSQLAssetIndex(p.Assets)
	if !allRefreshModes || !a.FullRefreshEnabled(true) || a.FullRefreshEnabled(false) || !containsTemplate(a.ExecutableFile.Content) {
		return idx.resolve(ctx, p, a, render)
	}
	ordinary, err := idx.resolve(context.WithValue(ctx, RunConfigFullRefresh, false), p, a, render)
	if err != nil {
		return nil, err
	}
	full, err := idx.resolve(context.WithValue(ctx, RunConfigFullRefresh, true), p, a, render)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(ordinary, full) {
		return nil, fmt.Errorf("asset %q needs different dependencies on ordinary and full-refresh runs; keep SQL inference or declare the intended upstreams", a.Name)
	}
	return ordinary, nil
}

func (idx sqlAssetIndex) resolve(ctx context.Context, p *Pipeline, a *Asset, render SQLDependencyRenderer) ([]string, error) {
	query := a.ExecutableFile.Content
	if !containsTemplate(query) && !strings.Contains(query, "{#") {
		return idx.missing(a, query)
	}
	if render == nil {
		return nil, fmt.Errorf("no SQL dependency renderer for asset %q", a.Name)
	}
	rendered, err := render(ctx, p, a)
	var deps []string
	if err == nil {
		deps, err = idx.missing(a, rendered)
	}
	runFullRefresh, _ := ctx.Value(RunConfigFullRefresh).(bool)
	if a.FullRefreshEnabled(runFullRefresh) || !canBootstrapSQLAsset(a) {
		return deps, err
	}
	// The runtime can switch to the bootstrap query after scheduling, even
	// when full refresh is restricted.
	fullRefreshSQL, renderErr := render(ctx, p, a.FirstRun())
	if renderErr != nil || fullRefreshSQL == rendered {
		return deps, errors.Join(err, renderErr)
	}
	fullRefreshDeps, parseErr := idx.missing(a, fullRefreshSQL)
	deps = slices.Concat(deps, fullRefreshDeps)
	slices.Sort(deps)
	return slices.Compact(deps), errors.Join(err, parseErr)
}

// canBootstrapSQLAsset reports whether a run may switch the asset to its
// first-run query, mirroring autocreate.Operator. Whether a missing table is
// created is only known from the connection at run time, so only platforms
// whose runs never switch are excluded. Pre hooks block the first run unless
// the platform's operator checks them (autocreate.PreHookChecker), which
// StarRocks does at run time.
func canBootstrapSQLAsset(a *Asset) bool {
	switch {
	case !a.Materialization.LoadsExistingTable():
		return false
	case a.Type == AssetTypeDremioQuery || a.Type == AssetTypeMotherduckQuery:
		return false
	default:
		return len(a.Hooks.Pre) == 0 || a.Type == AssetTypeStarRocksQuery
	}
}

func (b *Builder) inferSQLDependencies(ctx context.Context, p *Pipeline) {
	idx := newSQLAssetIndex(p.Assets)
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
