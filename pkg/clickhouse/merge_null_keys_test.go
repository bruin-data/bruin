package clickhouse

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildMergeQuery_NullKeys(t *testing.T) {
	t.Parallel()

	const (
		stage      = "my.__bruin_tmp_abcefghi"
		query      = "SELECT id, region, amount FROM my.source"
		plainMatch = "(id, region) IN (SELECT id, region FROM " + stage + ")"
	)
	notNull := pipeline.DefaultTrueBool{Value: new(bool)}
	explicitlyNullable := true
	nullable := pipeline.DefaultTrueBool{Value: &explicitlyNullable}

	bothNullable := "(" + plainMatch + " OR ((id IS NULL OR region IS NULL) AND " +
		"(arrayFilter(x -> x IS NOT NULL, [id]), arrayFilter(x -> x IS NOT NULL, [region])) IN " +
		"(SELECT arrayFilter(x -> x IS NOT NULL, [id]), arrayFilter(x -> x IS NOT NULL, [region]) FROM " + stage +
		" WHERE id IS NULL OR region IS NULL)))"

	tests := []struct {
		name            string
		columns         []pipeline.Column
		predicate       string
		stagingSettings string
		wantKeys        string
		wantCondition   string
	}{
		{
			name:            "all keys nullable by default",
			columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "region", PrimaryKey: true}, {Name: "amount"}},
			stagingSettings: " SETTINGS allow_nullable_key = 1",
			wantKeys:        "id, region",
			wantCondition:   bothNullable,
		},
		{
			name:            "explicit nullable true is the same as the default",
			columns:         []pipeline.Column{{Name: "id", PrimaryKey: true, Nullable: nullable}, {Name: "region", PrimaryKey: true, Nullable: nullable}, {Name: "amount"}},
			stagingSettings: " SETTINGS allow_nullable_key = 1",
			wantKeys:        "id, region",
			wantCondition:   bothNullable,
		},
		{
			name:            "incremental predicate applies to both branches",
			columns:         []pipeline.Column{{Name: "id", PrimaryKey: true}, {Name: "region", PrimaryKey: true}, {Name: "amount"}},
			predicate:       "amount > 0 OR amount < -5",
			stagingSettings: " SETTINGS allow_nullable_key = 1",
			wantKeys:        "id, region",
			wantCondition:   bothNullable + " AND (amount > 0 OR amount < -5)",
		},
		{
			name:            "one key not nullable stays plain in the null branch",
			columns:         []pipeline.Column{{Name: "id", PrimaryKey: true, Nullable: notNull}, {Name: "region", PrimaryKey: true}, {Name: "amount"}},
			stagingSettings: " SETTINGS allow_nullable_key = 1",
			wantKeys:        "id, region",
			wantCondition: "(" + plainMatch + " OR ((region IS NULL) AND (id, arrayFilter(x -> x IS NOT NULL, [region])) IN " +
				"(SELECT id, arrayFilter(x -> x IS NOT NULL, [region]) FROM " + stage + " WHERE region IS NULL)))",
		},
		{
			name:          "no key nullable keeps the plain match",
			columns:       []pipeline.Column{{Name: "id", PrimaryKey: true, Nullable: notNull}, {Name: "region", PrimaryKey: true, Nullable: notNull}, {Name: "amount"}},
			predicate:     "amount > 0",
			wantKeys:      "id, region",
			wantCondition: plainMatch + " AND (amount > 0)",
		},
		{
			name:          "single key not nullable",
			columns:       []pipeline.Column{{Name: "id", PrimaryKey: true, Nullable: notNull}, {Name: "region"}, {Name: "amount"}},
			wantKeys:      "id",
			wantCondition: "id IN (SELECT id FROM " + stage + ")",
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
				Columns: tt.columns,
			}

			got, err := NewMaterializer(false).Render(asset, query)
			require.NoError(t, err)
			assert.Equal(t, []string{
				"CREATE TABLE " + stage + " ENGINE = MergeTree() PRIMARY KEY (" + tt.wantKeys + ")" + tt.stagingSettings + " AS " + query,
				"INSERT INTO my.asset SELECT * FROM " + stage + " LIMIT 0",
				"DELETE FROM my.asset WHERE " + tt.wantCondition,
				"INSERT INTO my.asset SETTINGS insert_deduplicate = 0 SELECT * FROM " + stage,
				"DROP TABLE IF EXISTS " + stage,
			}, got)
		})
	}
}
