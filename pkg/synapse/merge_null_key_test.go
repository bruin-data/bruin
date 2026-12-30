package synapse

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keys match NULL to NULL unless they are declared `nullable: false`, which keeps the plain `=`.
func TestMergeMatchesNullKeys(t *testing.T) {
	t.Parallel()

	const (
		nullSafeID = "CHECKSUM(CASE WHEN 1 = 0 THEN source.id ELSE target.id END) = CHECKSUM(CASE WHEN 1 = 0 THEN target.id ELSE source.id END)" +
			" AND (target.id = source.id OR (target.id IS NULL AND source.id IS NULL))"
		nullSafeRegion = "CHECKSUM(CASE WHEN 1 = 0 THEN source.region ELSE target.region END) = CHECKSUM(CASE WHEN 1 = 0 THEN target.region ELSE source.region END)" +
			" AND (target.region = source.region OR (target.region IS NULL AND source.region IS NULL))"
	)

	no, yes := false, true
	notNull, nullable := pipeline.DefaultTrueBool{Value: &no}, pipeline.DefaultTrueBool{Value: &yes}

	tests := []struct {
		name       string
		id, region pipeline.DefaultTrueBool
		predicate  string
		noUpdate   bool
		on         string
	}{
		{name: "all keys nullable by default", on: nullSafeID + " AND " + nullSafeRegion},
		{name: "all keys declared nullable", id: nullable, region: nullable, on: nullSafeID + " AND " + nullSafeRegion},
		{name: "one key not nullable", id: notNull, on: "target.id = source.id AND " + nullSafeRegion},
		{name: "all keys not nullable", id: notNull, region: notNull, on: "target.id = source.id AND target.region = source.region"},
		{name: "no update columns", noUpdate: true, on: nullSafeID + " AND " + nullSafeRegion},
		{
			name:      "incremental predicate stays its own condition",
			id:        notNull,
			predicate: "target.amount > 1 OR target.amount IS NULL",
			on:        "target.id = source.id AND " + nullSafeRegion + " AND (target.amount > 1 OR target.amount IS NULL)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "dbo.sales",
				Type: pipeline.AssetTypeSynapseQuery,
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: tt.predicate,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Nullable: tt.id},
					{Name: "region", PrimaryKey: true, Nullable: tt.region},
					{Name: "amount", UpdateOnMerge: !tt.noUpdate},
				},
			}

			whenMatched := "WHEN MATCHED THEN UPDATE SET target.amount = source.amount"
			if tt.noUpdate {
				whenMatched = ""
			}
			want := "MERGE INTO dbo.sales target\n" +
				"USING (SELECT id, region, amount FROM src) source ON " + tt.on + "\n" +
				whenMatched + "\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount);"

			got, err := NewMaterializer(false).Render(asset, "SELECT id, region, amount FROM src")
			require.NoError(t, err)
			assert.Equal(t, []string{want}, got)
		})
	}
}
