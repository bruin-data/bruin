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
				Table:      []string{"id", "city"},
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
				Table:               []string{"id", "city", "country"},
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
			want:  &Mismatch{NotInTable: []string{"city"}, Table: []string{"id"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, Compare(tt.query, tt.table, false))
		})
	}
}

func TestMismatchWarning(t *testing.T) {
	t.Parallel()

	assert.Empty(t, (*Mismatch)(nil).Warning())

	renamed := Compare([]string{"id", "town"}, []string{"id", "city"}, false)
	require.NotNil(t, renamed)
	assert.Equal(t, `the table has no column named "town" (today it is written into "city").
Rename it in the query (AS city) or in the table so the names match.
`+MoreInfo, renamed.Warning())

	reordered := Compare([]string{"city", "id"}, []string{"id", "city"}, false)
	require.NotNil(t, reordered)
	assert.Equal(t, `the query's columns are in a different order than the table's, so today values go to the wrong columns:
  - "city" is written into "id"
  - "id" is written into "city"
Reorder the SELECT to match the table (id, city) to fix this now, and check the rows already in the table.
`+MoreInfo, reordered.Warning())

	both := Compare([]string{"town", "id", "x"}, []string{"id", "city", "x"}, false)
	require.NotNil(t, both)
	assert.Equal(t, `the table has no column named "town" (today it is written into "id").
Today these values also go to the wrong columns:
  - "id" is written into "city"
Rename the query's columns to the table's names, then reorder the SELECT to match the table (id, city, x).
`+MoreInfo, both.Warning())
}
