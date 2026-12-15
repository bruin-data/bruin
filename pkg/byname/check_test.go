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
		wantNames   []string
	}{
		{name: "flag on, names found", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src", wantNames: []string{"id", "city"}},
		{name: "flag on, star over a database table", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT * FROM raw.ext", wantNames: []string{"id", "city"}},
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
		{name: "platform not switching yet: nothing to check", asset: func() *pipeline.Asset {
			a := asset(&on, pipeline.MaterializationStrategyAppend)
			a.Type = pipeline.AssetTypeSnowflakeQuery
			return a
		}(), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "merge: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyMerge), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "flag on, same names: no warning", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT ID, City FROM raw.src", wantNames: []string{"ID", "City"}},
		{name: "flag on, same names in another order", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT city, id FROM raw.src", wantNames: []string{"city", "id"}},
		{name: "flag on, fewer columns: the rest get NULL", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT city FROM raw.src", wantNames: []string{"city"}},
		{name: "flag on, renamed column fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, c FROM raw.src", wantErr: `cannot insert into 'ds.target' by column name: the table has no column named "c" (adding columns is not supported yet)`},
		{name: "flag on, more columns than the table fails", asset: asset(&on, pipeline.MaterializationStrategyDeleteInsert), query: "SELECT id, city, country FROM raw.src", wantErr: `the table has no column named "country"`},
		{name: "flag on, star with an extra column fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT *, 1 AS one FROM raw.ext", wantErr: `the table has no column named "one"`},
		{name: "flag off, same names: no warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src"},
		{name: "flag off, fewer columns with the same names: no warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id FROM raw.src"},
		{name: "flag off, another order: warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT city, id FROM raw.src", wantWarning: `warning: Bruin will soon insert the rows of ds.target by column name`},
		{name: "flag off, renamed column: warning", asset: asset(nil, pipeline.MaterializationStrategyTruncateInsert), query: "SELECT id, c FROM raw.src", wantWarning: `position 2: the query's "c" is written into the table's "city"`},
		{name: "flag off, more columns than the table: warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, city, country FROM raw.src", wantWarning: `The table has no column named "country"`},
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
			names, err := Check(ctx, &out, up, "duck", tt.asset, func(context.Context) (string, error) {
				queried = true
				return tt.query, tt.queryErr
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantNames, names)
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
