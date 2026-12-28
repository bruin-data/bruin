package starrocks

import (
	"context"
	"regexp"
	"strings"

	"github.com/bruin-data/bruin/pkg/pipeline"
)

// sessionVariableAssignment matches a SET statement that assigns session or
// global variables, such as `SET insert_timeout = 28800` or
// `SET SESSION enable_spill = true`. `SET CATALOG x` has no assignment, so it
// does not match.
var sessionVariableAssignment = regexp.MustCompile(
	`(?is)^SET\s+(?:(?:GLOBAL|SESSION|LOCAL)\s+)?@{0,2}(?:(?:GLOBAL|SESSION|LOCAL)\.)?[A-Za-z_][A-Za-z0-9_]*\s*:?=`,
)

// catalogAssignment matches an assignment to a variable named catalog anywhere
// in a statement, including the later assignments of `SET a = 1, catalog = x`.
// It runs on statements whose string literals are blanked, so a value that
// mentions catalog does not match.
var catalogAssignment = regexp.MustCompile(`(?i)(?:^|[\s,.@])catalog\s*:?=`)

// PreHookBlocker lets an asset whose pre hooks only set variables, such as
// insert_timeout or enable_spill, have its table created on the first run.
// Variables cannot move the table, but USE, SET CATALOG and any other
// statement can, so those keep the asset out of first runs. The hooks are
// rendered the way the first run renders them.
func (o BasicOperator) PreHookBlocker(ctx context.Context, p *pipeline.Pipeline, asset *pipeline.Asset) string {
	const reason = "its pre hooks run statements other than SET for variables, which can change where it is created"

	extractor, err := o.extractor.CloneForAsset(ctx, p, asset)
	if err != nil {
		return "its pre hooks could not be rendered to check them"
	}
	for _, hook := range asset.Hooks.Pre {
		rendered, err := extractor.ExtractQueriesFromString(hook.Query)
		if err != nil {
			return "its pre hooks could not be rendered to check them"
		}
		for _, queryObj := range rendered {
			if !SetsOnlyVariables(queryObj.Query) {
				return reason
			}
		}
	}

	return ""
}

// SetsOnlyVariables reports whether a rendered pre-hook allows a first run.
func SetsOnlyVariables(sql string) bool {
	for _, statement := range splitStatements(sql) {
		if !sessionVariableAssignment.MatchString(statement) || catalogAssignment.MatchString(statement) {
			return false
		}
	}
	return true
}

// splitStatements splits SQL into statements at the semicolons that are outside
// string literals and comments. It drops comments and identifier quotes and
// blanks string literals, so only the shape of each statement is left: a
// semicolon or a variable name inside a value cannot split or match anything.
func splitStatements(sql string) []string {
	var statements []string
	var current strings.Builder
	flush := func() {
		if statement := strings.TrimSpace(current.String()); statement != "" {
			statements = append(statements, statement)
		}
		current.Reset()
	}

	for i := 0; i < len(sql); i++ {
		c := sql[i]
		switch {
		case c == '\'' || c == '"':
			// Skip to the closing quote. StarRocks escapes a quote with a
			// backslash or by doubling it.
			end := i + 1
			for ; end < len(sql); end++ {
				if sql[end] == '\\' {
					end++
					continue
				}
				if sql[end] == c {
					if end+1 < len(sql) && sql[end+1] == c {
						end++
						continue
					}
					break
				}
			}
			current.WriteString("''")
			i = end
		case c == '`':
			continue
		case c == '#' || strings.HasPrefix(sql[i:], "--"):
			if newline := strings.IndexByte(sql[i:], '\n'); newline >= 0 {
				i += newline
			} else {
				i = len(sql)
			}
			current.WriteByte(' ')
		case strings.HasPrefix(sql[i:], "/*"):
			if end := strings.Index(sql[i+2:], "*/"); end >= 0 {
				i += end + 3
			} else {
				i = len(sql)
			}
			current.WriteByte(' ')
		case c == ';':
			flush()
		default:
			current.WriteByte(c)
		}
	}
	flush()

	return statements
}
