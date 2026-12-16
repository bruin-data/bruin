package query

import (
	"context"
	"io"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

// Modifier rewrites a query's table names for a dev run (devenv.DevEnvQueryModifier).
type Modifier interface {
	Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *Query) (*Query, error)
}

// CheckByName is the by-name check (4d) on the query as the run executes it, with a dev run's table names.
// It returns the names to insert by, or nil to insert by position.
func CheckByName(ctx context.Context, writer any, extractor QueryExtractor, dev Modifier, p *pipeline.Pipeline, t *pipeline.Asset, connName, rawQuery string) ([]string, error) {
	devNames := func(ctx context.Context, a *pipeline.Asset, q string) (string, error) {
		if dev == nil {
			return q, nil
		}
		m, err := dev.Modify(ctx, p, a, &Query{Query: q})
		if err != nil {
			return "", err
		}
		return m.Query, nil
	}
	render := AssetRenderer(extractor, p)
	up := byname.Upstreams{Pipeline: p, Render: func(ctx context.Context, a *pipeline.Asset) (string, error) {
		q, err := render(ctx, a)
		if err != nil {
			return "", err
		}
		return devNames(ctx, a, q)
	}}
	w, _ := writer.(io.Writer)
	return byname.Check(ctx, w, up, connName, t, func(ctx context.Context) (string, error) { return devNames(ctx, t, rawQuery) })
}
