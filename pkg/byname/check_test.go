package byname

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheck(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(enabled *bool, strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		a := &pipeline.Asset{
			Name:            "ds.target",
			Type:            pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy},
		}
		if enabled != nil {
			a.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: enabled}
		}
		return a
	}
	database := map[string][]string{"ds.target": {"id", "city"}, "raw.ext": {"id", "city"}}

	tests := []struct {
		name        string
		asset       *pipeline.Asset
		query       string
		queryErr    error
		fullRefresh bool
		noCache     bool
		brokenDest  bool
		missingDest bool
		wantErr     string
		wantWarning string
		wantNoQuery bool
	}{
		{name: "flag on, names found", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src"},
		{name: "flag on, star over a database table", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT * FROM raw.ext"},
		{name: "flag on, no names fails the asset", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, count(*) FROM raw.src GROUP BY id", wantErr: "cannot insert into 'ds.target' by column name: query column names unknown: an expression without a name (add AS <name>)"},
		{name: "flag on, duplicate fails the asset", asset: asset(&on, pipeline.MaterializationStrategyDeleteInsert), query: "SELECT id, id FROM raw.src", wantErr: `"id" appears twice`},
		{name: "flag on, table behind the star not in the database fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT * FROM raw.nope", wantErr: "table 'raw.nope' not found in the database"},
		{name: "flag on, destination read fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src", brokenDest: true, wantErr: "cannot insert into 'ds.target' by column name: cannot read the columns of 'ds.target': connection refused", wantNoQuery: true},
		{name: "flag on, query error fails the asset", asset: asset(&on, pipeline.MaterializationStrategyAppend), queryErr: errors.New("dev rename failed"), wantErr: "dev rename failed"},
		{name: "flag off, no names: warning only", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, count(*) FROM raw.src GROUP BY id", wantWarning: "warning: 'ds.target' still inserts by position; once Bruin inserts by column name it will fail: query column names unknown: an expression without a name"},
		{name: "no setting, no names: warning only", asset: asset(nil, pipeline.MaterializationStrategyTimeInterval), query: "SELECT *, 1 FROM raw.src", wantWarning: "an expression without a name"},
		{name: "flag off, destination read fails: warning only", asset: asset(&off, pipeline.MaterializationStrategyTruncateInsert), query: "SELECT id FROM raw.src", brokenDest: true, wantWarning: "cannot read the columns of 'ds.target': connection refused", wantNoQuery: true},
		{name: "flag off, query error: warning only", asset: asset(nil, pipeline.MaterializationStrategyAppend), queryErr: errors.New("dev rename failed"), wantWarning: "dev rename failed"},
		{name: "first run: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", missingDest: true, wantNoQuery: true},
		{name: "full refresh: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", fullRefresh: true, wantNoQuery: true},
		{name: "create+replace: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyCreateReplace), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "merge: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyMerge), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "no run cache: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", noCache: true, wantNoQuery: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.WithValue(context.Background(), pipeline.RunConfigFullRefresh, tt.fullRefresh)
			if !tt.noCache {
				ctx = WithCache(ctx, NewCache(func(_ context.Context, connection, table string) ([]string, error) {
					assert.Equal(t, "duck", connection)
					switch {
					case table == "ds.target" && tt.brokenDest:
						return nil, errors.New("connection refused")
					case table == "ds.target" && tt.missingDest:
						return nil, nil
					}
					return database[table], nil
				}))
			}
			queried := false
			var out bytes.Buffer
			up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}}
			err := Check(ctx, &out, up, "duck", tt.asset, func(context.Context) (string, error) {
				queried = true
				return tt.query, tt.queryErr
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			if tt.wantWarning != "" {
				assert.Contains(t, out.String(), tt.wantWarning)
			} else {
				assert.Empty(t, out.String())
			}
			if tt.wantNoQuery {
				assert.False(t, queried, "the query is not needed")
			}
		})
	}
}
