package byname

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompare(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query []string
		table []string
		want  *Mismatch
	}{
		{
			name:  "same names",
			query: []string{"id", "City"},
			table: []string{"ID", "city"},
			want:  nil,
		},
		{
			name:  "renamed column",
			query: []string{"id", "c"},
			table: []string{"id", "city"},
			want: &Mismatch{
				Pairs:      []Pair{{Position: 2, Query: "c", Table: "city"}},
				NotInTable: []string{"c"},
			},
		},
		{
			name:  "same names in another order",
			query: []string{"id", "country", "city"},
			table: []string{"id", "city", "country"},
			want: &Mismatch{
				Pairs: []Pair{
					{Position: 2, Query: "country", Table: "city"},
					{Position: 3, Query: "city", Table: "country"},
				},
				SameNamesOtherOrder: true,
			},
		},
		{
			name:  "fewer query columns, same names in the same positions",
			query: []string{"id"},
			table: []string{"id", "city"},
			want:  nil,
		},
		{
			name:  "more query columns than the table",
			query: []string{"id", "city"},
			table: []string{"id"},
			want:  &Mismatch{NotInTable: []string{"city"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, Compare(tt.query, tt.table))
		})
	}
}

func TestMismatchWarning(t *testing.T) {
	t.Parallel()

	assert.Empty(t, (*Mismatch)(nil).Warning("t"))

	renamed := Compare([]string{"id", "c"}, []string{"id", "city"})
	require.NotNil(t, renamed)
	w := renamed.Warning("analytics.orders")
	assert.Contains(t, w, "analytics.orders")
	assert.Contains(t, w, `position 2: the query's "c" is written into the table's "city"`)
	assert.Contains(t, w, `The table has no column named "c"`)
	assert.Contains(t, w, "Rename the table column or alias the query column")

	reordered := Compare([]string{"id", "country", "city"}, []string{"id", "city", "country"})
	require.NotNil(t, reordered)
	w = reordered.Warning("analytics.orders")
	assert.Contains(t, w, "same columns as the table, in a different order")
	assert.Contains(t, w, `"country" is written into "city"`)
	assert.Contains(t, w, "reorder the SELECT")
}
