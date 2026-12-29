package byname

import (
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// CreateTableColumns reads a Spark-style SHOW CREATE TABLE (Spark, Databricks) in one go: the columns in table order,
// each with its type, whether it's NOT NULL without a default (generated and identity columns are filled by the
// table), and whether it's in the primary key. Only the top level counts: a STRUCT's NOT NULL field, a comment or a
// default's text don't.
func CreateTableColumns(create string) []sqlparser.Column {
	open := topLevelIndex(create, "(", false)
	if open < 0 {
		return nil
	}
	var cols []sqlparser.Column
	keys := map[string]bool{}
	for _, item := range splitTopLevel(create[open+1:]) {
		item = strings.TrimSpace(item)
		upper := strings.ToUpper(item)
		if at := topLevelIndex(upper, "PRIMARY KEY", true); at >= 0 && (strings.HasPrefix(upper, "CONSTRAINT ") || at == 0) {
			if start := strings.Index(item[at:], "("); start >= 0 {
				for _, k := range splitTopLevel(item[at+start+1:]) {
					keys[unquoteName(strings.TrimSpace(k))] = true
				}
			}
			continue
		}
		name, rest := splitName(item)
		if name == "" {
			continue
		}
		rest = " " + strings.TrimSpace(rest) + " "
		restUpper := strings.ToUpper(rest)
		end := len(rest)
		for _, a := range []string{" NOT NULL", " DEFAULT ", " GENERATED ", " COMMENT ", " MASK ", " COLLATE "} {
			if at := topLevelIndex(restUpper, a, true); at >= 0 && at < end {
				end = at
			}
		}
		required := topLevelIndex(restUpper, " NOT NULL", true) >= 0 && topLevelIndex(restUpper, " DEFAULT ", true) < 0 &&
			topLevelIndex(restUpper, " GENERATED ", true) < 0
		cols = append(cols, sqlparser.Column{Name: name, Type: strings.TrimSpace(rest[:end]), Required: required})
	}
	for i := range cols {
		cols[i].PrimaryKey = keys[cols[i].Name]
	}
	return cols
}

// splitTopLevel splits a column list at its top-level commas, up to the ")" that closes it.
func splitTopLevel(s string) []string {
	var items []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		if skip := quotedEnd(s, i); skip > i {
			i = skip
			continue
		}
		switch s[i] {
		case '(', '<':
			depth++
		case ')', '>':
			if depth == 0 {
				return append(items, s[start:i])
			}
			depth--
		case ',':
			if depth == 0 {
				items = append(items, s[start:i])
				start = i + 1
			}
		}
	}
	return append(items, s[start:])
}

// topLevelIndex is strings.Index for text outside quotes and, when nested is set, outside (...) and <...>.
func topLevelIndex(s, sub string, nested bool) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		if skip := quotedEnd(s, i); skip > i {
			i = skip
			continue
		}
		switch {
		case nested && (s[i] == '(' || s[i] == '<'):
			depth++
		case nested && (s[i] == ')' || s[i] == '>') && depth > 0:
			depth--
		case depth == 0 && strings.HasPrefix(s[i:], sub):
			return i
		}
	}
	return -1
}

// quotedEnd is the index of the quote that closes a '...', "..." or `...` starting at i, or i when none starts there.
func quotedEnd(s string, i int) int {
	q := s[i]
	if q != '\'' && q != '"' && q != '`' {
		return i
	}
	for j := i + 1; j < len(s); j++ {
		switch {
		case s[j] == '\\' && q != '`':
			j++
		case s[j] == q && j+1 < len(s) && s[j+1] == q:
			j++
		case s[j] == q:
			return j
		}
	}
	return len(s) - 1
}

// splitName takes a column definition's name, backticked or bare, and the rest of the definition.
func splitName(item string) (string, string) {
	if strings.HasPrefix(item, "`") {
		end := quotedEnd(item, 0)
		return unquoteName(item[:end+1]), item[end+1:]
	}
	name, rest, _ := strings.Cut(item, " ")
	return name, rest
}

func unquoteName(name string) string {
	if len(name) >= 2 && name[0] == '`' && name[len(name)-1] == '`' {
		return strings.ReplaceAll(name[1:len(name)-1], "``", "`")
	}
	return name
}
