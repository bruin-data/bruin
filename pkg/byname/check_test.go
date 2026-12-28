package byname

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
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
			a.Materialization.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: enabled}
		}
		return a
	}
	database := map[string][]string{"ds.target": {"id", "city"}, "raw.ext": {"id", "city"}}

	tests := []struct {
		name        string
		asset       *pipeline.Asset
		query       string
		queryErr    error
		queryPanic  bool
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
		{name: "flag on, no names fails the asset", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, count(*) FROM raw.src GROUP BY id", wantErr: "cannot insert by column name: a column has no name. Add AS <name> to it, using the table's column name."},
		{name: "flag on, duplicate fails the asset", asset: asset(&on, pipeline.MaterializationStrategyDeleteInsert), query: "SELECT id, id FROM raw.src", wantErr: `cannot insert by column name: the column "id" appears twice. Alias one of them with the table's column name.`},
		{name: "flag on, table behind the star not in the database fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT * FROM raw.nope", wantErr: `cannot insert by column name: Bruin can't find the columns behind the SELECT * yet (table "raw.nope" was not found). List the columns instead of * if you can.`},
		{name: "flag on, destination read fails", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src", brokenDest: true, wantErr: "cannot insert by column name: Bruin couldn't read the table's columns to check this asset: connection refused.", wantNoQuery: true},
		{name: "flag on, query error fails the asset", asset: asset(&on, pipeline.MaterializationStrategyAppend), queryErr: errors.New("dev rename failed"), wantErr: "dev rename failed"},
		{name: "flag off, no names: warning only", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, count(*) FROM raw.src GROUP BY id", wantWarning: "warning: a column has no name.\nAdd AS <name> to it, using the table's column name.\nMore info: https://getbruin.com/changelog/insert-by-column-name/\n"},
		{name: "no setting, no names: warning only", asset: asset(nil, pipeline.MaterializationStrategyTimeInterval), query: "SELECT *, 1 FROM raw.src", wantWarning: "warning: a column has no name."},
		{name: "flag off, destination read fails: warning only", asset: asset(&off, pipeline.MaterializationStrategyTruncateInsert), query: "SELECT id FROM raw.src", brokenDest: true, wantWarning: "warning: Bruin couldn't read the table's columns to check this asset: connection refused.\nMore info: https://getbruin.com/changelog/insert-by-column-name/\n", wantNoQuery: true},
		{name: "flag off, query error: warning only", asset: asset(nil, pipeline.MaterializationStrategyAppend), queryErr: errors.New("dev rename failed"), wantWarning: "warning: Bruin couldn't check this asset: dev rename failed."},
		{name: "flag on, a panic fails the asset", asset: asset(&on, pipeline.MaterializationStrategyAppend), queryPanic: true, wantErr: "cannot insert by column name: Bruin couldn't check this asset (parser bug)."},
		{name: "flag off, a panic: warning only", asset: asset(&off, pipeline.MaterializationStrategyAppend), queryPanic: true, wantWarning: "warning: Bruin couldn't check this asset (parser bug).\nMore info: https://getbruin.com/changelog/insert-by-column-name/\n"},
		{name: "first run: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", missingDest: true, wantNoQuery: true},
		{name: "full refresh: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", fullRefresh: true, wantNoQuery: true},
		{name: "create+replace: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyCreateReplace), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "platform not switching yet: nothing to check", asset: func() *pipeline.Asset {
			a := asset(&on, pipeline.MaterializationStrategyAppend)
			a.Type = pipeline.AssetTypeMotherduckQuery
			return a
		}(), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "flag off, merge: nothing to check", asset: asset(&off, pipeline.MaterializationStrategyMerge), query: "SELECT count(*) FROM raw.src", wantNoQuery: true},
		{name: "flag on, same names: no warning", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT ID, City FROM raw.src", wantNames: []string{"ID", "City"}},
		{name: "flag on, same names in another order", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT city, id FROM raw.src", wantNames: []string{"city", "id"}},
		{name: "flag on, fewer columns: the rest get NULL", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT city FROM raw.src", wantNames: []string{"city"}},
		{name: "flag on, renamed column: added as a new column, the old one gets NULL", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT id, c FROM raw.src", wantNames: []string{"id", "c"}},
		{name: "flag on, more columns than the table: the new one is added", asset: asset(&on, pipeline.MaterializationStrategyDeleteInsert), query: "SELECT id, city, country FROM raw.src", wantNames: []string{"id", "city", "country"}},
		{name: "flag on, star with an extra column: the new one is added", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT *, 1 AS one FROM raw.ext", wantNames: []string{"id", "city", "one"}},
		{name: "flag on, a platform that can't add columns yet fails", asset: func() *pipeline.Asset {
			a := asset(&on, pipeline.MaterializationStrategyAppend)
			a.Type = pipeline.AssetTypeTrinoQuery
			return a
		}(), query: "SELECT id, c FROM raw.src", wantErr: `cannot insert by column name: the table has no column named "c". Add the column to the table, or rename it in the query.`},
		{name: "flag off, same names: no warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, city FROM raw.src"},
		{name: "flag off, fewer columns with the same names: no warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id FROM raw.src"},
		{name: "flag off, another order: warning", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT city, id FROM raw.src", wantWarning: "warning: the query's columns are in a different order than the table's, so today values go to the wrong columns:\n  - \"city\" is written into \"id\"\n  - \"id\" is written into \"city\"\nReorder the SELECT to match the table (id, city) to fix this now, and check the rows already in the table.\nMore info: https://getbruin.com/changelog/insert-by-column-name/\n"},
		{name: "flag off, renamed column: warning", asset: asset(nil, pipeline.MaterializationStrategyTruncateInsert), query: "SELECT id, c FROM raw.src", wantWarning: "warning: the table has no column named \"c\" (today it is written into \"city\").\nRename it in the query (AS city) or in the table so the names match.\nMore info: https://getbruin.com/changelog/insert-by-column-name/\n"},
		{name: "flag off, more columns than the table: no warning, the positional insert already fails", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT id, city, country FROM raw.src"},
		{name: "flag off, fewer columns in other places: no warning, the positional insert already fails", asset: asset(&off, pipeline.MaterializationStrategyAppend), query: "SELECT city FROM raw.src"},
		{name: "no run cache: nothing to check", asset: asset(&on, pipeline.MaterializationStrategyAppend), query: "SELECT count(*) FROM raw.src", noCache: true, wantNoQuery: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.WithValue(context.Background(), pipeline.RunConfigFullRefresh, tt.fullRefresh)
			if !tt.noCache {
				ctx = WithCache(ctx, adding(NewCache(func(_ context.Context, connection, table string) ([]string, error) {
					assert.Equal(t, "duck", connection)
					switch {
					case table == "ds.target" && tt.brokenDest:
						return nil, errors.New("connection refused")
					case table == "ds.target" && tt.missingDest:
						return nil, nil
					}
					return database[table], nil
				}), tt.asset))
			}
			queried := false
			var out bytes.Buffer
			up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}}
			names, err := Check(ctx, &out, up, "duck", tt.asset, func(context.Context) (string, error) {
				queried = true
				if tt.queryPanic {
					panic("parser bug")
				}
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

func TestCheckKeepsNewColumns(t *testing.T) {
	t.Parallel()
	on, off := true, false
	asset := func(enabled bool, strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.target",
			Type:            pipeline.AssetTypeDuckDBQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled}},
		}
	}
	tests := []struct {
		name      string
		asset     *pipeline.Asset
		query     string
		wantErr   string
		wantNames []string
		wantNew   []string
	}{
		{name: "append: kept, inserted by name after the ALTER", asset: asset(on, pipeline.MaterializationStrategyAppend), query: "SELECT id, city, country FROM raw.src", wantNames: []string{"id", "city", "country"}, wantNew: []string{"country"}},
		{name: "merge: kept, and the merge writes the query's columns", asset: asset(on, pipeline.MaterializationStrategyMerge), query: "SELECT id, Country, zip FROM raw.src", wantNames: []string{"id", "Country", "zip"}, wantNew: []string{"Country", "zip"}},
		{name: "scd2: kept, and it writes the query's columns", asset: asset(on, pipeline.MaterializationStrategySCD2ByColumn), query: "SELECT id, city, country FROM raw.src", wantNames: []string{"id", "city", "country"}, wantNew: []string{"country"}},
		{name: "merge without new columns: nothing kept", asset: asset(on, pipeline.MaterializationStrategyMerge), query: "SELECT city, id FROM raw.src", wantNames: []string{"city", "id"}},
		{name: "merge on a platform that can't add columns: no names, as before", asset: func() *pipeline.Asset {
			a := asset(on, pipeline.MaterializationStrategyMerge)
			a.Type = pipeline.AssetTypeTrinoQuery
			return a
		}(), query: "SELECT id, country FROM raw.src", wantNew: []string{"country"}},
		{name: "append without new columns: nothing kept", asset: asset(on, pipeline.MaterializationStrategyAppend), query: "SELECT CITY FROM raw.src", wantNames: []string{"CITY"}},
		{name: "flag off: nothing kept", asset: asset(off, pipeline.MaterializationStrategyAppend), query: "SELECT id, city, country FROM raw.src"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := NewCache(func(_ context.Context, _, table string) ([]string, error) {
				return map[string][]string{"ds.target": {"id", "city"}}[table], nil
			})
			adding(c, tt.asset)
			c.setNewColumns("duck", "ds.target", []sqlparser.Column{{Name: "stale"}}, nil) // from an earlier check: replaced
			up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{tt.asset}}}
			var out bytes.Buffer
			names, err := Check(WithCache(context.Background(), c), &out, up, "duck", tt.asset, func(context.Context) (string, error) { return tt.query, nil })
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantNames, names)
			want := tt.wantNew
			if !tt.asset.Materialization.SchemaEvolution.IsEnabled() {
				want = []string{"stale"} // the setting-off path doesn't touch it
			}
			var got []string
			stored, _ := c.NewColumns("duck", "ds.target")
			for _, col := range stored {
				got = append(got, col.Name)
			}
			assert.Equal(t, want, got)
		})
	}
}

func TestCheckTypesNewColumns(t *testing.T) {
	t.Parallel()
	on := true
	bq := func(name, query string) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            name,
			Type:            pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyMerge, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
			ExecutableFile:  pipeline.ExecutableFile{Content: query},
		}
	}
	seed := &pipeline.Asset{Name: "raw.customers", Type: pipeline.AssetTypeBigquerySeed}
	upstream := bq("ds.l1", "SELECT customer_id AS id, DATE(created_at) AS signup_date, country_code AS country FROM raw.customers")
	database := map[string][]sqlparser.Column{
		"ds.target": {{Name: "id", Type: "INT64"}},
		"raw.customers": {
			{Name: "customer_id", Type: "INT64"},
			{Name: "first_name", Type: "STRING"},
			{Name: "last_name", Type: "STRING"},
			{Name: "country_code", Type: "STRING"},
			{Name: "created_at", Type: "TIMESTAMP"},
		},
	}
	tests := []struct {
		name          string
		query         string
		dest          []sqlparser.Column // the destination's columns, when not just id
		describe      []sqlparser.Column
		describeErr   error
		noDescribe    bool
		wantDescribed string // the query the database is asked to describe, when checked
		want          []sqlparser.Column
		wantErr       string
		wantReads     []string
	}{
		{
			name:      "the query's own SQL types the new column: its source is not read",
			query:     "SELECT customer_id AS id, DATE(created_at) AS signup_date FROM raw.customers",
			want:      []sqlparser.Column{{Name: "signup_date", Type: "DATE"}},
			wantReads: []string{"ds.target"},
		},
		{
			name:      "a passed-through column needs its source: a seed has no SQL, so the database",
			query:     "SELECT customer_id AS id, CONCAT(first_name, ' ', last_name) AS name, DATE(created_at) AS signup_date FROM raw.customers",
			want:      []sqlparser.Column{{Name: "name", Type: "STRING"}, {Name: "signup_date", Type: "DATE"}},
			wantReads: []string{"ds.target", "raw.customers"},
		},
		{
			name:      "a star over an upstream SQL asset: types from its SQL, and its source from the database",
			query:     "SELECT * FROM ds.l1",
			want:      []sqlparser.Column{{Name: "signup_date", Type: "DATE"}, {Name: "country", Type: "STRING"}},
			wantReads: []string{"ds.target", "raw.customers"},
		},
		{
			name:      "a star over an upstream SQL asset whose new column types itself: nothing is read",
			query:     "SELECT * FROM ds.l1",
			dest:      []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "country", Type: "STRING"}},
			want:      []sqlparser.Column{{Name: "signup_date", Type: "DATE"}},
			wantReads: []string{"ds.target"},
		},
		{
			name:      "the database describes what the SQL and sources can't type",
			query:     "SELECT id, extra FROM raw.unknown",
			describe:  []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "extra", Type: "BIGNUMERIC"}},
			want:      []sqlparser.Column{{Name: "extra", Type: "BIGNUMERIC"}},
			wantReads: []string{"ds.target", "raw.unknown"},
		},
		{
			name:          "the database describes the query without its trailing ;",
			query:         "SELECT id, extra FROM raw.unknown; -- done",
			describe:      []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "extra", Type: "BIGNUMERIC"}},
			wantDescribed: "SELECT id, extra FROM raw.unknown",
			want:          []sqlparser.Column{{Name: "extra", Type: "BIGNUMERIC"}},
			wantReads:     []string{"ds.target", "raw.unknown"},
		},
		{
			name:       "no type anywhere: the asset fails with the reason and the CAST hint",
			query:      "SELECT id, extra FROM raw.unknown",
			noDescribe: true,
			want:       []sqlparser.Column{{Name: "extra"}},
			wantErr:    `cannot insert by column name: Bruin couldn't find the type of the new column "extra": the query's SQL and its sources don't tell it, and Bruin can't ask the database for a query's column types here. Define its type in the query: CAST(extra AS <type>) AS extra.`,
			wantReads:  []string{"ds.target", "raw.unknown"},
		},
		{
			name:        "the describe fails: its error is the reason",
			query:       "SELECT id, extra FROM raw.unknown",
			describeErr: errors.New("dry run: permission denied"),
			want:        []sqlparser.Column{{Name: "extra"}},
			wantErr:     "asking the database for the query's column types failed: dry run: permission denied",
			wantReads:   []string{"ds.target", "raw.unknown"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var reads []string
			c := NewTypedCache(func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
				mu.Lock()
				reads = append(reads, table)
				mu.Unlock()
				if table == "raw.unknown" {
					return []sqlparser.Column{{Name: "id"}, {Name: "extra"}}, nil
				}
				if table == "ds.target" && tt.dest != nil {
					return tt.dest, nil
				}
				return database[table], nil
			})
			target := bq("ds.target", tt.query)
			p := &pipeline.Pipeline{Assets: []*pipeline.Asset{seed, upstream, target}}
			adding(c, target)
			up := Upstreams{Pipeline: p, Render: func(_ context.Context, a *pipeline.Asset) (string, error) { return a.ExecutableFile.Content, nil }}
			if !tt.noDescribe {
				c.Describe = func(_ context.Context, _, q string) ([]sqlparser.Column, error) {
					if tt.wantDescribed != "" {
						assert.Equal(t, tt.wantDescribed, q)
					}
					return tt.describe, tt.describeErr
				}
			}
			_, err := Check(WithCache(context.Background(), c), nil, up, "bq", target, func(context.Context) (string, error) { return tt.query, nil })
			require.NoError(t, err, "a type is needed only by the ALTER, which reports untyped columns")
			got, untyped := c.NewColumns("bq", "ds.target")
			assert.Equal(t, tt.want, got)
			if tt.wantErr != "" {
				require.ErrorContains(t, untyped, tt.wantErr)
			} else {
				require.NoError(t, untyped)
			}
			mu.Lock()
			defer mu.Unlock()
			sort.Strings(reads)
			assert.Equal(t, tt.wantReads, reads)
		})
	}
}

func TestCheckDropsEarlierNewColumns(t *testing.T) {
	t.Parallel()
	on := true
	c := NewCache(func(context.Context, string, string) ([]string, error) { return nil, nil }) // first run: no table
	c.setNewColumns("bq", "ds.target", []sqlparser.Column{{Name: "stale", Type: "STRING"}}, nil)
	a := &pipeline.Asset{
		Name:            "ds.target",
		Type:            pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
	}
	adding(c, a)
	_, err := Check(WithCache(context.Background(), c), nil, Upstreams{}, "bq", a, func(context.Context) (string, error) { return "SELECT 1 AS id", nil })
	require.NoError(t, err)
	got, untyped := c.NewColumns("bq", "ds.target")
	assert.Empty(t, got, "a check that stops early never leaves an earlier check's columns behind")
	require.NoError(t, untyped)
}

func TestCheckStopsAnSCD2RebuildFromDroppingAColumn(t *testing.T) {
	t.Parallel()
	on := true
	asset := func(typ pipeline.AssetType, strategy pipeline.MaterializationStrategy) *pipeline.Asset {
		return &pipeline.Asset{
			Name:            "ds.target",
			Type:            typ,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: strategy, SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on}},
		}
	}
	check := func(a *pipeline.Asset, query string) error {
		c := NewCache(func(_ context.Context, _, table string) ([]string, error) {
			return map[string][]string{"ds.target": {"id", "City", "_valid_from", "_valid_until", "_is_current"}}[table], nil
		})
		ctx := WithCache(context.Background(), c)
		_, err := Check(ctx, nil, Upstreams{}, "conn", a, func(context.Context) (string, error) { return query, nil })
		return err
	}

	for _, typ := range []pipeline.AssetType{pipeline.AssetTypeDuckDBQuery, pipeline.AssetTypeAthenaQuery} {
		err := check(asset(typ, pipeline.MaterializationStrategySCD2ByTime), "SELECT id, signup_date FROM raw.src")
		require.ErrorContains(t, err, `leaves out the table's column "City"`, "%s: the rebuild would drop City and its history", typ)
		require.ErrorContains(t, err, "CAST(NULL AS <its type>) AS City")
		require.NoError(t, check(asset(typ, pipeline.MaterializationStrategySCD2ByColumn), "SELECT id, city, signup_date FROM raw.src"),
			"%s: every column kept, case ignored; SCD2's own columns aren't the query's", typ)
	}
	require.NoError(t, check(asset(pipeline.AssetTypeDuckDBQuery, pipeline.MaterializationStrategyAppend), "SELECT id FROM raw.src"), "append doesn't rebuild: a missing column gets NULL")
	require.NoError(t, check(asset(pipeline.AssetTypeBigqueryQuery, pipeline.MaterializationStrategySCD2ByTime), "SELECT id FROM raw.src"), "BigQuery's SCD2 doesn't rebuild the table")
}
