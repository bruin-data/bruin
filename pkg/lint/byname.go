package lint

import (
	"context"
	"errors"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// WarnColumnsWithoutNames warns, before the switch, about query columns an insert by column name can't match.
func WarnColumnsWithoutNames(renderer jinja.RendererInterface) AssetValidator {
	return func(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset) ([]*Issue, error) {
		// with schema evolution on, merge and SCD2 are checked at run time too
		if !byname.Switches(asset.Type) || !(byname.Switching(ctx, asset) || byname.Evolving(ctx, asset)) {
			return nil, nil
		}
		dialect, err := sqlparser.AssetTypeToDialect(asset.Type)
		if err != nil {
			return nil, nil //nolint:nilerr
		}
		r, err := renderer.CloneForAsset(ctx, p, asset)
		if err != nil {
			return nil, nil //nolint:nilerr
		}
		q, err := r.Render(asset.ExecutableFile.Content)
		if err != nil {
			return nil, nil //nolint:nilerr // rendering errors are reported by other rules
		}
		err = byname.NameProblem(q, dialect)
		var nn *byname.NoNamesError
		if errors.As(err, &nn) {
			p := byname.Explain(err)
			msg := p.What + "."
			if p.Todo != "" {
				msg += " " + p.Todo
			}
			return []*Issue{{Task: asset, Description: msg + " " + byname.MoreInfo}}, nil
		}
		return nil, nil
	}
}
