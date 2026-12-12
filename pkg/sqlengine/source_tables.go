package sqlengine

import (
	"maps"
	"slices"
	"strings"
)

// SourceTables returns the distinct physical table names read by a SQL script,
// in sorted order. Write targets, table functions and script-local relations
// are excluded. Parsing the whole script first avoids returning partial results.
func SourceTables(query, dialect string) (tables []string, err error) {
	defer recoverToError(&err)
	d, err := GetDialect(dialect)
	if err != nil {
		return nil, err
	}
	stmts, err := d.Parse(query, nil)
	if err != nil {
		return nil, err
	}
	found := map[string]bool{}
	created := map[string]bool{}
	database, databaseKey := "", ""
	var queryRunes []rune
	tsql := dialect == "tsql" || dialect == "fabric" || dialect == "synapse"
	for _, stmt := range stmts {
		if stmt == nil {
			continue
		}
		if tsql && stmt.Is(KUse) {
			database = stmt.This().Name()
			databaseKey = normalizedSourceIdentifier(stmt.This().This(), d)
			continue
		}
		localKey := func(table *Expr) string {
			if dialect == "bigquery" && strings.EqualFold(table.DbName(), "_SESSION") {
				return normalizedSourceIdentifier(table.This(), d)
			}
			return sourceTableName(table, databaseKey, d)
		}
		visitSourceTables(stmt, map[string]bool{}, d, func(table *Expr) {
			if id := table.This(); dialect == "duckdb" && id.ArgB("quoted") && id.posSet() && strings.ContainsAny(id.Name(), "./\\*?") {
				// DuckDB parses a single-quoted file path into an Identifier.
				// Token positions index Unicode code points in the original SQL.
				if queryRunes == nil {
					queryRunes = []rune(query)
				}
				if queryRunes[id.posStart] == '\'' {
					return
				}
			}
			name := sourceTableName(table, database, nil)
			if name != "" && (len(created) == 0 || !created[localKey(table)]) && !(dialect == "bigquery" && strings.EqualFold(table.DbName(), "_SESSION")) {
				found[name] = true
			}
		})
		// A table or view created here can satisfy later reads in this script.
		first := stmt
		for first.IsA(KSetOperation) {
			first = first.This().Unnest()
		}
		if into := first.ArgE("into"); first.Is(KSelect) && into.Is(KInto) && into.This().Is(KTable) {
			created[localKey(into.This())] = true
		}
		if stmt.IsA(KCreate, KDrop) && (stmt.KindText() == "TABLE" || stmt.KindText() == "VIEW") {
			target := stmt.This()
			if target.Is(KSchema) {
				target = target.This()
			}
			if target.Is(KTable) {
				name := localKey(target)
				if stmt.Is(KDrop) {
					delete(created, name)
				} else if !stmt.ArgB("exists") {
					created[name] = true
				}
			}
		}
		// Renaming a script-local relation moves it to the new name.
		if stmt.Is(KAlter) && stmt.This().Is(KTable) && created[localKey(stmt.This())] {
			for _, action := range stmt.ArgL("actions") {
				if !action.Is(KAlterRename) || !action.This().Is(KTable) {
					continue
				}
				renamed := action.This().Copy()
				if renamed.DbName() == "" && renamed.CatalogName() == "" {
					// An unqualified new name stays in the original schema.
					renamed = stmt.This().Copy()
					renamed.Set("this", action.This().This().Copy())
				}
				delete(created, localKey(stmt.This()))
				created[localKey(renamed)] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(found)), nil
}

func isSourceTable(table *Expr) bool {
	parent := table.Parent()
	for parent.IsA(KSubquery, KParen, KFinal, KTableSample, KLateral) {
		table = parent
		parent = table.Parent()
	}
	switch {
	case parent.IsA(KFrom, KJoin, KPivot, KClone, KLikeProperty, KDescribe, KSummarize):
		return true
	case parent.Is(KInsert):
		return table.ArgKey() == "source"
	case parent.IsA(KMerge, KDelete):
		return table.ArgKey() == "using"
	case parent.Is(KCopy):
		return table.ArgKey() == "this" && !parent.ArgB("kind") // COPY table TO ...
	default:
		return false
	}
}

// Use dialect-specific casing for scope lookups, retaining the original spelling
// when returning physical names to the caller.
func normalizedSourceIdentifier(id *Expr, dialect *Dialect) string {
	if dialect == nil || !id.Is(KIdentifier) {
		return id.Name()
	}
	return dialect.NormalizeIdentifier(id.Copy()).Name()
}

func sourceTableName(table *Expr, database string, dialect *Dialect) string {
	parts := []string{}
	for _, part := range table.Parts() {
		if !part.Is(KIdentifier) || part.ArgB("temporary") || part.ArgB("global_") {
			return ""
		}
		parts = append(parts, normalizedSourceIdentifier(part, dialect))
	}
	if table.This().Is(KDot) && len(parts) >= 3 {
		if database != "" && len(parts) == 3 {
			// T-SQL also accepts server.database..table.
			parts = slices.Insert(parts, 2, "dbo")
		}
		return strings.Join(parts, ".")
	}
	if database != "" {
		catalog := normalizedSourceIdentifier(table.ArgE("catalog"), dialect)
		if catalog == "" {
			catalog = database
		}
		schema := normalizedSourceIdentifier(table.ArgE("db"), dialect)
		if schema == "" {
			schema = "dbo"
		}
		return catalog + "." + schema + "." + normalizedSourceIdentifier(table.This(), dialect)
	}
	return strings.Join(parts, ".")
}

// Walk ordinary SQL iteratively. A WITH opens a lexical scope: visit each
// definition with its visible CTEs, then visit the query body with all of them.
// Qualified references can never be shadowed by a CTE.
func visitSourceTables(root *Expr, visible map[string]bool, dialect *Dialect, visit func(*Expr)) {
	hasWith := func(n *Expr) bool { return n.ArgE("with_") != nil }
	for node := range root.DFS(hasWith) {
		with := node.ArgE("with_")
		if with == nil {
			table := node
			switch {
			case node.Is(KTable) && isSourceTable(node):
			case dialect.Name == "clickhouse" && node.Is(KColumn) && node.Parent().Is(KIn) && node.ArgKey() == "field":
				// ClickHouse accepts a relation directly after [GLOBAL] IN.
				table = New(KTable, "this", node.This().Copy(), "db", node.ArgE("table").Copy(), "catalog", node.ArgE("db").Copy())
			default:
				continue
			}
			if table.DbName() != "" || table.CatalogName() != "" || len(visible) == 0 || !visible[normalizedSourceIdentifier(table.This(), dialect)] {
				visit(table)
			}
			continue
		}
		local := maps.Clone(visible)
		recursive := with.ArgB("recursive")
		// WITH RECURSIVE also permits forward references on these platforms.
		if recursive && (dialect.Name == "bigquery" || dialect.Name == "postgres") {
			for _, cte := range with.Expressions() {
				local[normalizedSourceIdentifier(cte.ArgE("alias").This(), dialect)] = true
			}
		}
		for _, cte := range with.Expressions() {
			name := normalizedSourceIdentifier(cte.ArgE("alias").This(), dialect)
			// These dialects also support recursive unions without RECURSIVE.
			implicitRecursive := dialect.Name == "tsql" || dialect.Name == "fabric" || dialect.Name == "synapse" || dialect.Name == "snowflake" || dialect.Name == "oracle"
			if recursive || implicitRecursive && cte.This().IsA(KSetOperation) {
				local[name] = true
			}
			visitSourceTables(cte, local, dialect, visit)
			local[name] = true
		}
		for _, child := range node.IterExpressions(false) {
			if child != with {
				visitSourceTables(child, local, dialect, visit)
			}
		}
	}
}
