package byname

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckWidensColumns(t *testing.T) {
	t.Parallel()
	on := true
	dest := []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "signup", Type: "DATE"}}
	tests := []struct {
		name         string
		widen        string
		query        string
		describe     []sqlparser.Column // nil: the database isn't asked
		describeErr  error
		noWidener    bool
		want         []TypeChange
		wantErr      string
		wantDescribe bool
	}{
		{
			name:         "a lossless widening, confirmed by the database",
			query:        "SELECT id, CAST(amount AS NUMERIC) AS amount, signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "NUMERIC"}, {Name: "signup", Type: "DATE"}},
			want:         []TypeChange{{Column: "amount", From: "INT64", Query: "NUMERIC", To: "NUMERIC"}},
			wantDescribe: true,
		},
		{
			name:         "the database's type decides over the SQL's",
			query:        "SELECT id, CAST(amount AS NUMERIC) AS amount, signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "signup", Type: "DATE"}},
			wantDescribe: true,
		},
		{
			name:  "same types: nothing to widen, the database isn't asked",
			query: "SELECT id, amount, signup FROM raw.src",
		},
		{
			name:         "a lossy widening fails by default, with what to do",
			query:        "SELECT id, CAST(amount AS FLOAT64) AS amount, signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "amount", Type: "FLOAT64"}},
			wantErr:      "cannot insert by column name: the query's column amount doesn't fit the table's type INT64, and changing it to FLOAT64 can change its values. Set materialization.schema_evolution.type_changes: all to allow it, or CAST it in the query: CAST(amount AS INT64) AS amount.",
			wantDescribe: true,
		},
		{
			name:         "type_changes all allows it",
			widen:        "all",
			query:        "SELECT id, CAST(amount AS FLOAT64) AS amount, signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "amount", Type: "FLOAT64"}},
			want:         []TypeChange{{Column: "amount", From: "INT64", Query: "FLOAT64", To: "FLOAT64", Lossy: true}},
			wantDescribe: true,
		},
		{
			name:  "type_changes off: types aren't compared",
			widen: "off",
			query: "SELECT id, CAST(amount AS FLOAT64) AS amount, signup FROM raw.src",
		},
		{
			name:  "type_changes unset is off",
			widen: "unset",
			query: "SELECT id, CAST(amount AS FLOAT64) AS amount, signup FROM raw.src",
		},
		{
			name:         "a change the platform can't make fails in the check",
			query:        "SELECT id, amount, CAST(signup AS DATETIME) AS signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "signup", Type: "DATETIME"}},
			wantErr:      "this platform can't change the column signup from DATE",
			wantDescribe: true,
		},
		{
			name:         "the describe fails while a change is found: the asset fails",
			query:        "SELECT id, CAST(amount AS NUMERIC) AS amount, signup FROM raw.src",
			describeErr:  errors.New("dry run: permission denied"),
			wantErr:      "asking the database for the query's column types, to compare amount, failed: dry run: permission denied",
			wantDescribe: true,
		},
		{
			name:         "a change Bruin doesn't make yet fails, with what to do",
			query:        "SELECT CAST(id AS STRING) AS id, amount, signup FROM raw.src",
			describe:     []sqlparser.Column{{Name: "id", Type: "STRING"}},
			wantErr:      "the query's column id (STRING) doesn't fit the table's type INT64, and taking it needs converting the query's value to INT64, which Bruin doesn't do yet. CAST it in the query: CAST(id AS INT64) AS id, or run a full refresh.",
			wantDescribe: true,
		},
		{
			name:      "a platform that can't widen: types aren't compared",
			query:     "SELECT id, CAST(amount AS FLOAT64) AS amount, signup FROM raw.src",
			noWidener: true,
		},
		{
			name:    "an unknown type_changes fails",
			widen:   "sometimes",
			query:   "SELECT id, amount, signup FROM raw.src",
			wantErr: `schema_evolution.type_changes is "sometimes". Set it to safe, all or off.`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			widen := tt.widen
			switch widen {
			case "":
				widen = "safe"
			case "unset":
				widen = ""
			}
			asset := &pipeline.Asset{
				Name: relaxTarget,
				Type: pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{
					Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend,
					SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: widen},
				},
			}
			c := NewTypedCache(func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
				if table == relaxTarget {
					return dest, nil
				}
				return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "signup", Type: "DATE"}}, nil
			})
			if tt.noWidener {
				c.Adder = func(string) ColumnAdder { return testAdder{} }
			} else {
				c.Adder = func(string) ColumnAdder { return testWidener{} }
			}
			c.setTypeChanges("bq", relaxTarget, []TypeChange{{Column: "stale"}}) // from an earlier check: replaced
			described := false
			c.Describe = func(context.Context, string, string) ([]sqlparser.Column, error) {
				described = true
				return tt.describe, tt.describeErr
			}
			up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}}
			names, err := Check(WithCache(context.Background(), c), nil, up, "bq", asset, func(context.Context) (string, error) { return tt.query, nil })
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, names)
			} else {
				require.NoError(t, err)
				assert.Equal(t, []string{"id", "amount", "signup"}, names)
			}
			if tt.wantErr == "" {
				assert.Equal(t, tt.want, c.TypeChanges("bq", relaxTarget))
			}
			assert.Equal(t, tt.wantDescribe, described)
		})
	}
}

func TestWidenColumns(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Name: relaxTarget}
	c := NewTypedCache(nil)
	c.Adder = func(string) ColumnAdder { return testWidener{} }
	c.setTypeChanges("bq", relaxTarget, []TypeChange{{Column: "a", From: "INT64", To: "NUMERIC"}, {Column: "b", From: "STRING(5)", To: "STRING"}})
	stmts, err := WidenColumns(c, "bq", asset)
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE ds.target ALTER COLUMN a SET DATA TYPE NUMERIC, ALTER COLUMN b SET DATA TYPE STRING"}, stmts)

	stmts, err = WidenColumns(c, "other", asset)
	require.NoError(t, err)
	assert.Empty(t, stmts, "nothing found for that connection")

	c.Adder = func(string) ColumnAdder { return testAdder{} }
	stmts, err = WidenColumns(c, "bq", asset)
	require.NoError(t, err)
	assert.Empty(t, stmts, "the platform can't widen")
}

func TestCheckWidensFromTheFullRead(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name: relaxTarget,
		Type: pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{
			Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend,
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: pipeline.TypeChangesSafe},
		},
	}
	dest := []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}}
	var plain, full atomic.Int32
	c := NewTypedCache(func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
		if table == relaxTarget {
			plain.Add(1)
		}
		return dest, nil
	})
	c.Full = func(_ context.Context, _, table string) ([]sqlparser.Column, error) {
		if table == relaxTarget {
			full.Add(1)
		}
		return dest, nil
	}
	c.Adder = func(string) ColumnAdder { return testWidener{} }
	c.Describe = func(context.Context, string, string) ([]sqlparser.Column, error) {
		return []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "NUMERIC"}}, nil
	}
	up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}}
	_, err := Check(WithCache(context.Background(), c), nil, up, "bq", asset, func(context.Context) (string, error) {
		return "SELECT id, CAST(amount AS NUMERIC) AS amount FROM raw.src", nil
	})
	require.NoError(t, err)
	assert.Equal(t, []TypeChange{{Column: "amount", From: "INT64", Query: "NUMERIC", To: "NUMERIC"}}, c.TypeChanges("bq", relaxTarget))
	assert.Equal(t, int32(1), full.Load(), "the table is read once, with schema evolution's full read")
	assert.Equal(t, int32(0), plain.Load(), "widening reuses that read")
}

// TestCheckRejectsUnknownTypeChangesOnFirstRun: a typo fails before the table exists, not from the second run on.
func TestCheckRejectsUnknownTypeChangesOnFirstRun(t *testing.T) {
	t.Parallel()
	on := true
	asset := &pipeline.Asset{
		Name: relaxTarget,
		Type: pipeline.AssetTypeBigqueryQuery,
		Materialization: pipeline.Materialization{
			Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend,
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on, TypeChanges: "Safe"},
		},
	}
	c := NewTypedCache(func(context.Context, string, string) ([]sqlparser.Column, error) { return nil, nil })
	up := Upstreams{Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}}
	_, err := Check(WithCache(context.Background(), c), nil, up, "bq", asset, func(context.Context) (string, error) { return "SELECT 1 AS id", nil })
	require.ErrorContains(t, err, `schema_evolution.type_changes is "Safe". Set it to safe, all or off.`)
}
