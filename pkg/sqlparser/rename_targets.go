package sqlparser

import "github.com/bruin-data/bruin/pkg/sqlengine"

// A renamed table that a query reads keeps its old name as an alias, so the columns that name it
// still resolve. Elsewhere, such as in INSERT INTO t, CREATE TABLE t or DROP TABLE t, an alias is
// invalid on most platforms, so the columns that name the table are renamed instead.

// aliasedTargetDialects lists the platforms where the target of UPDATE, DELETE and MERGE can have an
// alias and a query can use the target as a value (RETURNING t) or read from its arrays (FROM
// t.items), which only an alias keeps working. DuckDB and Postgres also allow an alias for INSERT.
var aliasedTargetDialects = map[string]bool{"bigquery": true, "duckdb": true, "postgres": true}

// takesAlias reports whether table is in a place where its platform allows an alias.
func takesAlias(table *sqlengine.Expr, d *sqlengine.Dialect) bool {
	if stmt := writeStatement(table); stmt != nil {
		switch {
		case stmt.IsA(sqlengine.KCreate):
			return false
		case stmt.IsA(sqlengine.KInsert):
			return d.Name == dialectDuckDB || d.Name == "postgres"
		case stmt.IsA(sqlengine.KDelete) && len(stmt.ArgL("tables")) > 0:
			return true // DELETE t FROM t JOIN ...: the FROM is a list of sources
		}
		return aliasedTargetDialects[d.Name]
	}
	parent := table.Parent()
	switch table.ArgKey() {
	case "using":
		return parent.IsA(sqlengine.KMerge, sqlengine.KDelete)
	case "this":
		return parent.IsA(sqlengine.KFrom, sqlengine.KJoin, sqlengine.KSubquery, sqlengine.KFinal, sqlengine.KStream, sqlengine.KPivot)
	}
	return false
}

// namedSource returns the table that the statement reads from and that table refers to by name, or
// nil: in DELETE t FROM s.t JOIN ..., the first t is the second one and not a table of its own.
func namedSource(table *sqlengine.Expr, d *sqlengine.Dialect) *sqlengine.Expr {
	parent := table.Parent()
	var sources []*sqlengine.Expr
	switch {
	case table.ArgKey() == "tables" && parent.IsA(sqlengine.KDelete):
		sources = append(statementSources(parent), parent.This())
	case table.ArgKey() == "expressions" && parent.IsA(sqlengine.KJoinHint, sqlengine.KLock):
		if query := parent.FindAncestor(sqlengine.KSelect); query != nil {
			sources = statementSources(query)
		}
	}
	for _, source := range sources {
		if source.Alias() == "" && table.DbName() != "" && table.DbName() != source.DbName() {
			continue
		}
		if sourceHasName(source, cteNameKey(table.This(), d), d) {
			return source
		}
	}
	return nil
}

// writeStatement returns the statement that writes to table, or nil.
func writeStatement(table *sqlengine.Expr) *sqlengine.Expr {
	node := table
	if node.ArgKey() == "this" && node.Parent().IsA(sqlengine.KSchema) {
		node = node.Parent()
	}
	if node.ArgKey() == "this" && node.Parent().IsA(sqlengine.KInsert, sqlengine.KCreate, sqlengine.KUpdate, sqlengine.KDelete, sqlengine.KMerge) {
		return node.Parent()
	}
	return nil
}

// renameTargetColumns makes the columns of stmt that name its target by oldName use the target's new
// name. Columns that name another table called oldName are left alone.
func renameTargetColumns(stmt, target, oldName *sqlengine.Expr, d *sqlengine.Dialect) {
	name := cteNameKey(oldName, d)
	for column := range stmt.FindAll(sqlengine.KColumn) {
		qualifier := column.ArgE("table")
		if qualifier == nil || column.Text("db") != "" || cteNameKey(qualifier, d) != name {
			continue
		}
		if seesTarget(column, stmt, name, d) {
			column.Set("table", target.This().Copy())
		}
	}
}

// seesTarget reports whether name, used by column, can only be the target of stmt: the target is
// visible to the column, and neither stmt nor a query in it that contains the column has a source
// with that name.
func seesTarget(column, stmt *sqlengine.Expr, name string, d *sqlengine.Dialect) bool {
	for child, node := column, column.Parent(); node != nil; child, node = node, node.Parent() {
		inCTE := child.ArgKey() == "with_" // a CTE doesn't see the tables of its statement
		if !inCTE {
			for _, source := range statementSources(node) {
				if sourceHasName(source, name, d) {
					return false
				}
			}
		}
		if node == stmt {
			// Neither does the query of INSERT INTO t SELECT ... or CREATE TABLE t AS SELECT ...
			return !inCTE && (child.ArgKey() != "expression" || !node.IsA(sqlengine.KInsert, sqlengine.KCreate))
		}
	}
	return false
}

// statementSources returns what node reads from, without the target of a write.
func statementSources(node *sqlengine.Expr) []*sqlengine.Expr {
	var sources []*sqlengine.Expr
	if from := node.ArgE("from_"); from != nil {
		sources = append(sources, from.This())
	}
	for _, join := range node.ArgL("joins") {
		sources = append(sources, join.This())
	}
	sources = append(sources, node.ArgL("laterals")...)
	switch {
	case node.IsA(sqlengine.KMerge):
		sources = append(sources, node.ArgE("using"))
	case node.IsA(sqlengine.KDelete):
		sources = append(sources, node.ArgL("using")...)
	}
	if node.IsA(sqlengine.KUpdate, sqlengine.KDelete) { // UPDATE t JOIN s ... SET ...
		for _, join := range node.This().ArgL("joins") {
			sources = append(sources, join.This())
		}
	}
	return sources
}

// sourceHasName reports whether columns can use name for source or for a table joined to it.
func sourceHasName(source *sqlengine.Expr, name string, d *sqlengine.Dialect) bool {
	if source == nil {
		return false
	}
	for _, join := range source.ArgL("joins") {
		if sourceHasName(join.This(), name, d) {
			return true
		}
	}
	if alias := source.ArgE("alias"); alias != nil {
		if source.IsA(sqlengine.KUnnest) {
			for _, column := range alias.ArgL("columns") { // UNNEST(...) AS name in BigQuery
				if cteNameKey(column, d) == name {
					return true
				}
			}
		}
		if this := alias.This(); this != nil {
			return cteNameKey(this, d) == name
		}
	}
	switch {
	case source.IsA(sqlengine.KTable):
		return source.This() != nil && cteNameKey(source.This(), d) == name
	case source.IsA(sqlengine.KSubquery, sqlengine.KFinal, sqlengine.KStream) && !source.This().IsA(sqlengine.KQuery):
		return sourceHasName(source.This(), name, d) // (a JOIN b)
	}
	return false
}
