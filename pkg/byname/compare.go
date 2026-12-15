package byname

import (
	"fmt"
	"strings"
)

// Pair is a position where the query's and the table's column names differ.
type Pair struct {
	Position int // 1-based
	Query    string
	Table    string
}

// Mismatch is how the query's columns differ from the destination table's, position by position.
type Mismatch struct {
	Pairs               []Pair
	SameNamesOtherOrder bool
	NotInTable          []string
}

// Compare pairs the columns by position, as the positional INSERT does; nil when all names match.
func Compare(query, table []string) *Mismatch {
	m := &Mismatch{}
	for i := 0; i < len(query) && i < len(table); i++ {
		if !strings.EqualFold(query[i], table[i]) {
			m.Pairs = append(m.Pairs, Pair{Position: i + 1, Query: query[i], Table: table[i]})
		}
	}
	if len(m.Pairs) == 0 && len(query) == len(table) {
		return nil
	}

	inTable := make(map[string]bool, len(table))
	for _, c := range table {
		inTable[strings.ToLower(c)] = true
	}
	for _, c := range query {
		if !inTable[strings.ToLower(c)] {
			m.NotInTable = append(m.NotInTable, c)
		}
	}
	if len(m.Pairs) == 0 && len(m.NotInTable) == 0 {
		return nil
	}
	m.SameNamesOtherOrder = len(m.Pairs) > 0 && len(m.NotInTable) == 0 && len(query) == len(table)
	return m
}

// Warning is the message for the asset owner.
func (m *Mismatch) Warning(table string) string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Bruin will soon insert the rows of %s by column name instead of by position, and the query's columns do not match the table's:\n", table)

	if m.SameNamesOtherOrder {
		b.WriteString("the query has the same columns as the table, in a different order. Today each value goes to the column at the same position:\n")
		for _, p := range m.Pairs {
			fmt.Fprintf(&b, "  - %q is written into %q\n", p.Query, p.Table)
		}
		b.WriteString("With the by-name insert each value will go to the column with its name instead. If today's result is the one you want, reorder the SELECT or alias the columns to the table's names.")
		return b.String()
	}

	for _, p := range m.Pairs {
		fmt.Fprintf(&b, "  - position %d: the query's %q is written into the table's %q\n", p.Position, p.Query, p.Table)
	}
	if len(m.NotInTable) > 0 {
		fmt.Fprintf(&b, "The table has no column named %s, so the by-name insert would fail.\n", quoteList(m.NotInTable))
	}
	b.WriteString("Rename the table column or alias the query column (for example SELECT c AS city) so the names match.")
	return b.String()
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = fmt.Sprintf("%q", n)
	}
	return strings.Join(q, ", ")
}
