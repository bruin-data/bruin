package byname

import (
	"bytes"
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A `*` over a table another asset builds: validate leaves it to the run, which builds that table first.
func TestCheckTableNotBuiltYet(t *testing.T) {
	t.Parallel()
	on, off := true, false
	target := func(flag *bool) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.target",
			Type:            pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: flag},
		}
	}
	fetch := func(_ context.Context, _, table string) ([]string, error) {
		if table == "ds.target" {
			return []string{"id", "city"}, nil
		}
		return nil, nil // raw.events doesn't exist yet
	}
	tests := []struct {
		name        string
		flag        *bool
		upstream    pipeline.AssetType
		validating  bool
		query       string
		wantErr     string
		wantWarning string
	}{
		{name: "validate, flag on: left to the run", flag: &on, upstream: pipeline.AssetTypePython, validating: true},
		{name: "validate, flag off: no warning", flag: &off, upstream: pipeline.AssetTypeIngestr, validating: true},
		{name: "run, flag on: fails", flag: &on, upstream: pipeline.AssetTypePython, wantErr: `table "raw.events" was not found`},
		{name: "validate, a source only describes the table: fails", flag: &on, upstream: "duckdb.source", validating: true, wantErr: `table "raw.events" was not found`},
		{name: "validate, a missing table next to it still fails", flag: &on, upstream: pipeline.AssetTypePython, validating: true, query: "SELECT * FROM raw.events, raw.nope", wantErr: `table "raw.nope" was not found`},
		{name: "validate, the missing table first still fails", flag: &on, upstream: pipeline.AssetTypePython, validating: true, query: "SELECT * FROM raw.nope, raw.events", wantErr: `table "raw.nope" was not found`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := target(tt.flag)
			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{a, {Name: "raw.events", Type: tt.upstream}}}
			c := NewCache(fetch)
			c.Validating = tt.validating
			var w bytes.Buffer
			names, err := Check(WithCache(t.Context(), c), &w, Upstreams{Pipeline: p}, "duck", a, func(context.Context) (string, error) {
				if tt.query != "" {
					return tt.query, nil
				}
				return "SELECT * FROM raw.events", nil
			})
			assert.Nil(t, names)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Empty(t, w.String())
		})
	}
}
