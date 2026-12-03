package starrocks

import (
	"context"
	"regexp"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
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
			for _, statement := range query.SplitQueriesPreservingSessionStatements(queryObj.Query) {
				if !setsOnlyVariables(statement.Query) {
					return reason
				}
			}
		}
	}

	return ""
}

func setsOnlyVariables(statement string) bool {
	return sessionVariableAssignment.MatchString(statement) && !catalogAssignment.MatchString(statement)
}
