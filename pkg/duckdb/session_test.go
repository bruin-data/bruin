package duck

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingRunner struct {
	setup string
	ran   bool
}

func (r *recordingRunner) Run(ctx context.Context, ti scheduler.TaskInstance) error {
	r.ran = true
	r.setup = sessionSetupFromContext(ctx)
	return nil
}

func TestAssetSessionOperatorAddsAssetSetup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		duckdb    pipeline.DuckDBConfig
		wantSetup string
	}{
		{
			name:      "attach is applied to the check context",
			duckdb:    pipeline.DuckDBConfig{Attach: []pipeline.DuckDBAttach{{Path: "aux.duckdb", Alias: "aux"}}},
			wantSetup: "ATTACH IF NOT EXISTS 'aux.duckdb' AS aux;",
		},
		{
			name:      "no setup leaves the context untouched",
			duckdb:    pipeline.DuckDBConfig{},
			wantSetup: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			inner := &recordingRunner{}
			ti := &scheduler.ColumnCheckInstance{
				AssetInstance: &scheduler.AssetInstance{
					Asset: &pipeline.Asset{Name: "aux.analytics.orders", Type: pipeline.AssetTypeDuckDBQuery, DuckDB: tt.duckdb},
				},
			}

			require.NoError(t, WithAssetSession(inner).Run(t.Context(), ti))
			assert.True(t, inner.ran)
			assert.Equal(t, tt.wantSetup, inner.setup)
		})
	}
}
