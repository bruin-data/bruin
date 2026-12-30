package vertica

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeMatchesNullKeys(t *testing.T) {
	t.Parallel()

	yes, no := true, false
	unset := pipeline.DefaultTrueBool{}
	nullable := pipeline.DefaultTrueBool{Value: &yes}
	notNull := pipeline.DefaultTrueBool{Value: &no}

	tests := []struct {
		name      string
		id        pipeline.DefaultTrueBool
		region    pipeline.DefaultTrueBool
		predicate string
		wantOn    string
	}{
		{
			name:   "nullable not set",
			id:     unset,
			region: unset,
			wantOn: "target.id <=> source.id AND target.region <=> source.region",
		},
		{
			name:   "nullable set to true",
			id:     nullable,
			region: nullable,
			wantOn: "target.id <=> source.id AND target.region <=> source.region",
		},
		{
			name:   "one key not nullable",
			id:     notNull,
			region: unset,
			wantOn: "target.id = source.id AND target.region <=> source.region",
		},
		{
			name:   "all keys not nullable",
			id:     notNull,
			region: notNull,
			wantOn: "target.id = source.id AND target.region = source.region",
		},
		{
			name:      "incremental predicate follows the keys",
			id:        notNull,
			region:    unset,
			predicate: "target.dt >= '2026-01-01'",
			wantOn:    "target.id = source.id AND target.region <=> source.region AND (target.dt >= '2026-01-01')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "my.asset",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: tt.predicate,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "int", PrimaryKey: true, Nullable: tt.id},
					{Name: "region", Type: "int", PrimaryKey: true, Nullable: tt.region},
					{Name: "amount", Type: "int", UpdateOnMerge: true},
				},
			}

			got, err := buildMergeQuery(asset, "SELECT id, region, amount FROM src")
			require.NoError(t, err)
			assert.Equal(t, "MERGE INTO my.asset target\n"+
				"USING (SELECT id, region, amount FROM src) source ON "+tt.wantOn+"\n"+
				"WHEN MATCHED THEN UPDATE SET target.amount = source.amount\n"+
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(source.id, source.region, source.amount);", got)
		})
	}
}
