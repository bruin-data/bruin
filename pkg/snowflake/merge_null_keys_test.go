package snowflake

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildMergeQueryNullKeys(t *testing.T) {
	t.Parallel()

	notNull := false
	explicitlyNullable := true
	const matched = "WHEN MATCHED THEN UPDATE SET target.amount = source.amount\n"

	tests := []struct {
		name                 string
		idNullable           *bool
		regionNullable       *bool
		noUpdateColumns      bool
		incrementalPredicate string
		wantOn               string
		wantMatched          string
	}{
		{
			name:        "keys without a nullable setting match NULL",
			wantOn:      "target.id IS NOT DISTINCT FROM source.id AND target.region IS NOT DISTINCT FROM source.region",
			wantMatched: matched,
		},
		{
			name:           "keys declared nullable match NULL",
			idNullable:     &explicitlyNullable,
			regionNullable: &explicitlyNullable,
			wantOn:         "target.id IS NOT DISTINCT FROM source.id AND target.region IS NOT DISTINCT FROM source.region",
			wantMatched:    matched,
		},
		{
			name:        "one key declared not nullable keeps equality",
			idNullable:  &notNull,
			wantOn:      "target.id = source.id AND target.region IS NOT DISTINCT FROM source.region",
			wantMatched: matched,
		},
		{
			name:           "all keys declared not nullable keep equality",
			idNullable:     &notNull,
			regionNullable: &notNull,
			wantOn:         "target.id = source.id AND target.region = source.region",
			wantMatched:    matched,
		},
		{
			name:                 "incremental predicate is added after the keys",
			idNullable:           &notNull,
			incrementalPredicate: "target.amount > 10",
			wantOn:               "target.id = source.id AND target.region IS NOT DISTINCT FROM source.region AND (target.amount > 10)",
			wantMatched:          matched,
		},
		{
			name:            "no update columns only inserts",
			noUpdateColumns: true,
			wantOn:          "target.id IS NOT DISTINCT FROM source.id AND target.region IS NOT DISTINCT FROM source.region",
			wantMatched:     "\n",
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
					IncrementalPredicate: tt.incrementalPredicate,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.idNullable}},
					{Name: "region", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.regionNullable}},
					{Name: "amount", UpdateOnMerge: !tt.noUpdateColumns},
				},
			}

			got, err := buildMergeQuery(asset, "SELECT id, region, amount FROM src")
			require.NoError(t, err)
			assert.Equal(t, "MERGE INTO my.asset target\n"+
				"USING (SELECT id, region, amount FROM src) source ON "+tt.wantOn+"\n"+
				tt.wantMatched+
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount);", got)
		})
	}
}
