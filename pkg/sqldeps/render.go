// Package sqldeps connects dependency inference with the SQL operators' first-run rules.
package sqldeps

import (
	"context"
	"strings"

	"github.com/bruin-data/bruin/pkg/dremio"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/starrocks"
)

// Render implements pipeline.SQLDependencyRenderer. Only automatic table
// creation is subject to first-run blockers. An explicit full refresh always
// contributes the query it renders.
func Render(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, firstRun bool) (string, error) {
	if firstRun {
		if a.Type == pipeline.AssetTypeMotherduckQuery || (a.Type == pipeline.AssetTypeDremioQuery && !dremio.CanCheckRelation(a.Name)) {
			return "", nil
		}
		// The CLI renders hooks before autocreate can switch the main query.
		if len(a.Hooks.Pre) > 0 && !allowPreHooks(ctx, p, a) {
			return "", nil
		}
		a = a.FirstRun()
	}
	r, err := jinja.NewSQLDependencyRenderer(ctx, p, a)
	if err != nil {
		return "", err
	}
	render := r.Render
	switch a.Type { //nolint:exhaustive // Other types render the query as one statement.
	case pipeline.AssetTypeTrinoQuery, pipeline.AssetTypeDremioQuery:
		render = query.FileQuerySplitterExtractor{Renderer: r}.RenderScript
	case pipeline.AssetTypeSailQuery, pipeline.AssetTypeSparkQuery, pipeline.AssetTypeFabricSparkQuery:
		render = query.FileQuerySplitterExtractor{Renderer: r, BackslashEscapes: true}.RenderScript
	}
	sql, err := render(a.ExecutableFile.Content)
	if err == nil && !firstRun && len(a.Hooks.Pre) > 0 {
		// Hooks render independently before automatic creation. Their temporary
		// relations are in scope when the main statement runs.
		hooks, err := pipeline.ResolveHookTemplatesToNew(pipeline.Hooks{Pre: a.Hooks.Pre}, r)
		if err != nil {
			return "", err
		}
		sql = pipeline.WrapHooks(sql, hooks, nil, a.Type)
	}
	if firstRun && (a.Type == pipeline.AssetTypeSparkQuery || a.Type == pipeline.AssetTypeFabricSparkQuery) && strings.Count(a.Name, ".") < 2 {
		if spark.ScriptChangesSession(a.ExecutableFile.Content) || spark.ScriptChangesSession(sql) {
			return "", nil
		}
	}
	return sql, err
}

// Only StarRocks implements autocreate.PreHookChecker.
func allowPreHooks(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset) bool {
	if a.Type != pipeline.AssetTypeStarRocksQuery {
		return false
	}
	r, err := jinja.NewSQLDependencyRenderer(ctx, p, a)
	if err != nil {
		return false
	}
	for _, hook := range a.Hooks.Pre {
		sql, err := r.Render(hook.Query)
		if err != nil || !starrocks.SetsOnlyVariables(sql) {
			return false
		}
	}
	return true
}
