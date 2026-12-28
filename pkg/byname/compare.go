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
	Table               []string
}

// Compare pairs the columns by position, as the positional INSERT does; nil when all names match.
// exact: case matters (Snowflake and Postgres store names in one case; ClickHouse keeps them as written).
func Compare(query, table []string, exact bool) *Mismatch {
	m := &Mismatch{Table: table}
	key := func(s string) string { return nameKey(s, exact) }
	for i := 0; i < len(query) && i < len(table); i++ {
		if !sameName(query[i], table[i], exact) {
			m.Pairs = append(m.Pairs, Pair{Position: i + 1, Query: query[i], Table: table[i]})
		}
	}
	if len(m.Pairs) == 0 && len(query) == len(table) {
		return nil
	}

	inTable := make(map[string]bool, len(table))
	for _, c := range table {
		inTable[key(c)] = true
	}
	for _, c := range query {
		if !inTable[key(c)] {
			m.NotInTable = append(m.NotInTable, c)
		}
	}
	if len(m.Pairs) == 0 && len(m.NotInTable) == 0 {
		return nil
	}
	m.SameNamesOtherOrder = len(m.Pairs) > 0 && len(m.NotInTable) == 0 && len(query) == len(table)
	return m
}

// nameKey is a column name as the platform matches it: as written when names are exact, else case ignored.
func nameKey(s string, exact bool) string {
	if exact {
		return s
	}
	return strings.ToLower(s)
}

// notInQuery are the table's columns the query doesn't name, except.
func notInQuery(query, table []string, exact bool, except ...string) []string {
	named := make(map[string]bool, len(query)+len(except))
	for _, c := range append(append([]string{}, query...), except...) {
		named[nameKey(c, exact)] = true
	}
	var out []string
	for _, c := range table {
		if !named[nameKey(c, exact)] {
			out = append(out, c)
		}
	}
	return out
}

// Warning is the text printed after "warning: " when the query and the table have as many columns.
func (m *Mismatch) Warning() string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	if m.SameNamesOtherOrder {
		b.WriteString("the query's columns are in a different order than the table's, so today values go to the wrong columns:\n")
		for _, p := range m.Pairs {
			fmt.Fprintf(&b, "  - %q is written into %q\n", p.Query, p.Table)
		}
		fmt.Fprintf(&b, "Reorder the SELECT to match the table (%s) to fix this now, and check the rows already in the table.\n", strings.Join(m.Table, ", "))
		return b.String() + MoreInfo
	}
	notInTable := make(map[string]bool, len(m.NotInTable))
	for _, n := range m.NotInTable {
		notInTable[n] = true
	}
	var renamed, moved []Pair
	for _, p := range m.Pairs {
		if notInTable[p.Query] {
			renamed = append(renamed, p)
		} else {
			moved = append(moved, p)
		}
	}
	for _, p := range renamed {
		fmt.Fprintf(&b, "the table has no column named %q (today it is written into %q).\n", p.Query, p.Table)
	}
	if len(moved) > 0 {
		b.WriteString("Today these values also go to the wrong columns:\n")
		for _, p := range moved {
			fmt.Fprintf(&b, "  - %q is written into %q\n", p.Query, p.Table)
		}
	}
	switch {
	case len(moved) > 0:
		// an "AS <table column>" here could repeat a name the query already has
		fmt.Fprintf(&b, "Rename the query's columns to the table's names, then reorder the SELECT to match the table (%s).\n", strings.Join(m.Table, ", "))
	case len(renamed) == 1:
		fmt.Fprintf(&b, "Rename it in the query (AS %s) or in the table so the names match.\n", renamed[0].Table)
	default:
		b.WriteString("Rename them in the query or in the table so the names match.\n")
	}
	return b.String() + MoreInfo
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = fmt.Sprintf("%q", n)
	}
	return strings.Join(q, ", ")
}
