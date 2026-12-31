package databricks

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMergeNullKeyCondition checks that a key matches NULL with NULL unless it
// is declared `nullable: false`, and that the rest of the merge is unaffected.
func TestMergeNullKeyCondition(t *testing.T) {
	t.Parallel()

	nullable, notNull := true, false
	schemaEvolution := true

	tests := []struct {
		name                 string
		idNullable           *bool
		regionNullable       *bool
		noUpdateColumns      bool
		mergeSQL             string
		incrementalPredicate string
		databricks           pipeline.DatabricksConfig
		want                 string
	}{
		{
			name: "all keys nullable by default",
			want: "MERGE INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id <=> source.id AND target.region <=> source.region\n" +
				"WHEN MATCHED THEN UPDATE SET amount = source.amount\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
		{
			name:           "all keys explicitly nullable",
			idNullable:     &nullable,
			regionNullable: &nullable,
			want: "MERGE INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id <=> source.id AND target.region <=> source.region\n" +
				"WHEN MATCHED THEN UPDATE SET amount = source.amount\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
		{
			name:       "one key not nullable",
			idNullable: &notNull,
			want: "MERGE INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id = source.id AND target.region <=> source.region\n" +
				"WHEN MATCHED THEN UPDATE SET amount = source.amount\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
		{
			name:           "all keys not nullable",
			idNullable:     &notNull,
			regionNullable: &notNull,
			want: "MERGE INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id = source.id AND target.region = source.region\n" +
				"WHEN MATCHED THEN UPDATE SET amount = source.amount\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
		{
			name:            "no update columns",
			noUpdateColumns: true,
			want: "MERGE INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id <=> source.id AND target.region <=> source.region\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
		{
			name:                 "with incremental predicate, merge_sql and schema evolution",
			idNullable:           &notNull,
			mergeSQL:             "target.amount + source.amount",
			incrementalPredicate: "target.id > 10 OR target.id < 5",
			databricks:           pipeline.DatabricksConfig{MergeWithSchemaEvolution: &schemaEvolution},
			want: "MERGE WITH SCHEMA EVOLUTION INTO shop.sales target\n" +
				"USING (SELECT 1) source ON target.id = source.id AND target.region <=> source.region AND (target.id > 10 OR target.id < 5)\n" +
				"WHEN MATCHED THEN UPDATE SET amount = target.amount + source.amount\n" +
				"WHEN NOT MATCHED THEN INSERT(id, region, amount) VALUES(id, region, amount)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "shop.sales",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: tt.incrementalPredicate,
				},
				Databricks: tt.databricks,
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.idNullable}},
					{Name: "region", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: tt.regionNullable}},
					{Name: "amount", UpdateOnMerge: !tt.noUpdateColumns, MergeSQL: tt.mergeSQL},
				},
			}

			got, err := buildMergeQuery(asset, "SELECT 1;")
			require.NoError(t, err)
			assert.Equal(t, []string{tt.want}, got)
		})
	}
}
