package postgres

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMergeKeyNullability checks that merge keys match NULL with NULL unless they are declared `nullable: false`.
// The repeated-merge check on a real server is the null-key-merge-pipeline cloud integration test.
func TestMergeKeyNullability(t *testing.T) {
	t.Parallel()

	const (
		nullSafeID = `ARRAY[CASE WHEN FALSE THEN source."id" ELSE target."id" END] = ARRAY[CASE WHEN TRUE THEN source."id" ELSE target."id" END]` +
			` AND (target."id" = source."id" OR (target."id" IS NULL AND source."id" IS NULL))`
		nullSafeRegion = `ARRAY[CASE WHEN FALSE THEN source."region" ELSE target."region" END] = ARRAY[CASE WHEN TRUE THEN source."region" ELSE target."region" END]` +
			` AND (target."region" = source."region" OR (target."region" IS NULL AND source."region" IS NULL))`
		plainID     = `target."id" = source."id"`
		plainRegion = `target."region" = source."region"`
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
			name:   "keys without a nullable setting may be NULL",
			wantOn: nullSafeID + " AND " + nullSafeRegion,
		},
		{
			name:           "keys declared nullable",
			idNullable:     &nullable,
			regionNullable: &nullable,
			wantOn:         nullSafeID + " AND " + nullSafeRegion,
		},
		{
			name:       "one key declared not nullable",
			idNullable: &notNull,
			wantOn:     plainID + " AND " + nullSafeRegion,
		},
		{
			name:           "all keys declared not nullable",
			idNullable:     &notNull,
			regionNullable: &notNull,
			wantOn:         plainID + " AND " + plainRegion,
		},
		{
			name:       "incremental predicate stays a separate condition",
			idNullable: &notNull,
			predicate:  "target.amount > 0 OR target.amount IS NULL",
			wantOn:     plainID + " AND " + nullSafeRegion + " AND (target.amount > 0 OR target.amount IS NULL)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "public.sales",
				Type: pipeline.AssetTypePostgresQuery,
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: tt.predicate,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.idNullable}},
					{Name: "region", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.regionNullable}},
					{Name: "amount", UpdateOnMerge: true},
				},
			}

			got, err := buildMergeQuery(asset, "SELECT 1 AS id, NULL AS region, 100 AS amount")
			require.NoError(t, err)
			assert.Equal(t, `MERGE INTO "public"."sales" target
USING (SELECT 1 AS id, NULL AS region, 100 AS amount) source ON `+tt.wantOn+`
WHEN MATCHED THEN UPDATE SET "amount" = source."amount"
WHEN NOT MATCHED THEN INSERT("id", "region", "amount") VALUES("id", "region", "amount");`, got)
		})
	}
}
