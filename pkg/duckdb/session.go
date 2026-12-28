package duck

import (
	"context"
	"strings"

	"github.com/bruin-data/bruin/pkg/executor"
	"github.com/bruin-data/bruin/pkg/scheduler"
)

type sessionSetupKey struct{}

// WithSessionSetup returns a context whose DuckDB Select queries first run setup
// (an asset's SessionPreamble) on the same session.
func WithSessionSetup(ctx context.Context, setup string) context.Context {
	if strings.TrimSpace(setup) == "" {
		return ctx
	}
	return context.WithValue(ctx, sessionSetupKey{}, setup)
}

func sessionSetupFromContext(ctx context.Context) string {
	setup, _ := ctx.Value(sessionSetupKey{}).(string)
	return setup
}

// AssetSessionOperator runs a check operator with the asset's DuckDB session setup
// (extensions, settings, attach). Every query runs on a fresh session, so without it
// checks on a table in an asset-attached database cannot see that database.
type AssetSessionOperator struct {
	op executor.Operator
}

func WithAssetSession(op executor.Operator) *AssetSessionOperator {
	return &AssetSessionOperator{op: op}
}

func (o *AssetSessionOperator) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	if asset := ti.GetAsset(); asset != nil {
		ctx = WithSessionSetup(ctx, SessionPreamble(asset.DuckDB))
	}
	return o.op.Run(ctx, ti)
}

// Unwrap returns the wrapped operator.
//
//nolint:ireturn
func (o *AssetSessionOperator) Unwrap() executor.Operator {
	return o.op
}
