package doris

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeMatchesNullKeysUnlessNotNullable(t *testing.T) {
	t.Parallel()

	yes, no := true, false
	unset := pipeline.DefaultTrueBool{}
	nullable := pipeline.DefaultTrueBool{Value: &yes}
	notNullable := pipeline.DefaultTrueBool{Value: &no}

	tests := []struct {
		name           string
		idNullable     pipeline.DefaultTrueBool
		regionNullable pipeline.DefaultTrueBool
		predicate      string
		noUpdate       bool
		wantOn         string
	}{
		{
			name:           "keys without a nullable setting may hold NULL",
			idNullable:     unset,
			regionNullable: unset,
			wantOn:         "target.`id` <=> source.`id` AND target.`region` <=> source.`region`",
		},
		{
			name:           "keys declared nullable",
			idNullable:     nullable,
			regionNullable: nullable,
			wantOn:         "target.`id` <=> source.`id` AND target.`region` <=> source.`region`",
		},
		{
			name:           "one key declared not nullable",
			idNullable:     notNullable,
			regionNullable: unset,
			wantOn:         "target.`id` = source.`id` AND target.`region` <=> source.`region`",
		},
		{
			name:           "all keys declared not nullable",
			idNullable:     notNullable,
			regionNullable: notNullable,
			wantOn:         "target.`id` = source.`id` AND target.`region` = source.`region`",
		},
		{
			name:           "incremental predicate is kept",
			idNullable:     unset,
			regionNullable: unset,
			predicate:      "target.amount > 0",
			wantOn:         "target.`id` <=> source.`id` AND target.`region` <=> source.`region` AND (target.amount > 0)",
		},
		{
			name:           "no update columns",
			idNullable:     unset,
			regionNullable: unset,
			noUpdate:       true,
			wantOn:         "target.`id` <=> source.`id` AND target.`region` <=> source.`region`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name: "analytics.sales",
				Materialization: pipeline.Materialization{
					Type:                 pipeline.MaterializationTypeTable,
					Strategy:             pipeline.MaterializationStrategyMerge,
					IncrementalPredicate: tt.predicate,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true, Nullable: tt.idNullable},
					{Name: "region", Type: "INT", PrimaryKey: true, Nullable: tt.regionNullable},
					{Name: "amount", Type: "INT", UpdateOnMerge: !tt.noUpdate},
				},
			}

			want := "MERGE INTO `analytics`.`sales` target\n" +
				"USING (SELECT id, region, amount FROM staging) source\n" +
				"ON " + tt.wantOn + "\n"
			if !tt.noUpdate {
				want += "WHEN MATCHED THEN UPDATE SET `amount` = source.`amount`\n"
			}
			want += "WHEN NOT MATCHED THEN INSERT (`id`, `region`, `amount`) VALUES (source.`id`, source.`region`, source.`amount`);"

			got, err := NewMaterializer(false).Render(asset, "SELECT id, region, amount FROM staging")
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}
