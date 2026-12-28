//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMergeMatchesNullKeys runs the generated merge repeatedly on rows whose
// composite key is partly or fully NULL: they must be matched, not inserted again.
func TestMergeMatchesNullKeys(t *testing.T) {
	t.Parallel()

	const initial = "SELECT * FROM (VALUES (1, 'eu', 90), (2, NULL, 100), (NULL, 'eu', 7), (NULL, NULL, 3)) AS t(id, region, amount)"
	const updated = "SELECT id, region, amount + 1 AS amount FROM (" + initial + ")"

	tests := []struct {
		name          string
		updateOnMerge bool
		want          [][]any
	}{
		{
			name:          "matched rows are updated",
			updateOnMerge: true,
			want:          [][]any{{int64(1), "eu", int64(91)}, {int64(2), nil, int64(101)}, {nil, "eu", int64(8)}, {nil, nil, int64(4)}},
		},
		{
			name: "matched rows are left alone without update columns",
			want: [][]any{{int64(1), "eu", int64(90)}, {int64(2), nil, int64(100)}, {nil, "eu", int64(7)}, {nil, nil, int64(3)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newTestClient(t, "merge.duckdb")
			execAll(t, client, "CREATE TABLE sales AS "+initial)

			asset := &pipeline.Asset{
				Name: "sales",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", PrimaryKey: true},
					{Name: "region", PrimaryKey: true},
					{Name: "amount", UpdateOnMerge: tt.updateOnMerge},
				},
			}

			for range 3 {
				merge, err := buildMergeQuery(asset, updated)
				require.NoError(t, err)
				execAll(t, client, merge)
			}

			rows, err := client.Select(context.Background(), &query.Query{
				Query: "SELECT id, region, amount FROM sales ORDER BY id NULLS LAST, region NULLS LAST",
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, rows)
		})
	}
}
