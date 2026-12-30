package athena

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildMergeQuery_NullKeys(t *testing.T) {
	t.Parallel()

	const (
		idArrays     = "IF(target.id IS NULL, ARRAY[], ARRAY[target.id]) = IF(source.id IS NULL, ARRAY[], ARRAY[source.id])"
		regionArrays = "IF(target.region IS NULL, ARRAY[], ARRAY[target.region]) = IF(source.region IS NULL, ARRAY[], ARRAY[source.region])"
	)
	nullable, notNull := true, false

	tests := []struct {
		name           string
		idNullable     *bool
		regionNullable *bool
		predicate      string
		wantOn         string
	}{
		{
			name:   "keys without a nullable setting may hold NULL",
			wantOn: idArrays + " AND " + regionArrays,
		},
		{
			name:           "keys declared nullable: true",
			idNullable:     &nullable,
			regionNullable: &nullable,
			wantOn:         idArrays + " AND " + regionArrays,
		},
		{
			name:       "one key declared nullable: false",
			idNullable: &notNull,
			wantOn:     "target.id = source.id AND " + regionArrays,
		},
		{
			name:           "all keys declared nullable: false",
			idNullable:     &notNull,
			regionNullable: &notNull,
			wantOn:         "target.id = source.id AND target.region = source.region",
		},
		{
			name:       "incremental predicate follows the keys",
			idNullable: &notNull,
			predicate:  "target.dt > DATE '2026-01-01'",
			wantOn:     "target.id = source.id AND " + regionArrays + " AND (target.dt > DATE '2026-01-01')",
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
					{Name: "id", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.idNullable}},
					{Name: "region", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.regionNullable}},
					{Name: "v", UpdateOnMerge: true},
				},
			}

			got, err := buildMergeQuery(asset, "SELECT id, region, v FROM src", "s3://bucket/")
			require.NoError(t, err)
			assert.Equal(t, []string{
				"MERGE INTO my.asset target USING (SELECT id, region, v FROM src) source ON " + tt.wantOn +
					" WHEN MATCHED THEN UPDATE SET target.v = source.v" +
					" WHEN NOT MATCHED THEN INSERT(id, region, v) VALUES(source.id, source.region, source.v)",
			}, got)
		})
	}
}
