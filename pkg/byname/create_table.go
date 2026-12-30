package byname

import (
	"errors"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// CreateTableColumns reads a SHOW CREATE TABLE's columns in table order (Spark, Databricks, StarRocks, Doris). Required is a
// top-level NOT NULL without a default, generation, identity or auto-increment, which the table fills in.
func CreateTableColumns(create, dialectName string) ([]sqlparser.Column, error) {
	dialect, err := sqlengine.GetDialect(dialectName)
	if err != nil {
		return nil, err
	}
	parsed, err := dialect.ParseOne(create, nil)
	if err != nil {
		return nil, err
	}
	schema := parsed.This()
	if !parsed.IsA(sqlengine.KCreate) || !strings.EqualFold(parsed.ArgS("kind"), "TABLE") || schema == nil || !schema.IsA(sqlengine.KSchema) {
		return nil, errors.New("SHOW CREATE TABLE didn't return a table's columns")
	}
	keys := map[string]bool{}
	primaryKeyTable := false
	for _, item := range schema.Expressions() {
		if pk := item.Find(sqlengine.KPrimaryKey); pk != nil && !item.IsA(sqlengine.KColumnDef) {
			primaryKeyTable = true
			for _, k := range pk.Expressions() {
				keys[k.Name()] = true
			}
		}
	}
	// StarRocks' and Doris' DUPLICATE, AGGREGATE and UNIQUE KEY columns can't be made nullable either.
	if props := parsed.ArgE("properties"); props != nil {
		for _, p := range props.Expressions() {
			if p.IsA(sqlengine.KDuplicateKeyProperty, sqlengine.KAggregateKeyProperty, sqlengine.KUniqueKeyProperty) {
				for _, k := range p.Expressions() {
					keys[k.Name()] = true
				}
			}
		}
	}
	var cols []sqlparser.Column
	for _, item := range schema.Expressions() {
		if !item.IsA(sqlengine.KColumnDef) {
			continue
		}
		col := sqlparser.Column{Name: item.Name(), PrimaryKey: keys[item.Name()]}
		if kind := item.ArgE("kind"); kind != nil {
			col.Type, _ = kind.SQL(dialectName, nil)
		}
		notNull, filled := false, false
		for _, constraint := range item.ArgL("constraints") {
			switch constraint.ArgE("kind").Kind() {
			case sqlengine.KNotNullColumnConstraint:
				notNull = !constraint.ArgE("kind").ArgB("allow_null")
			case sqlengine.KPrimaryKeyColumnConstraint:
				col.PrimaryKey = true
			case sqlengine.KDefaultColumnConstraint, sqlengine.KComputedColumnConstraint, sqlengine.KGeneratedAsIdentityColumnConstraint,
				sqlengine.KAutoIncrementColumnConstraint:
				filled = true
			default:
			}
		}
		// A StarRocks primary key table updates rows partially: a left-out column keeps its value, or gets its type's
		// empty value in a new row.
		if primaryKeyTable && partialUpdates[dialectName] && !col.PrimaryKey {
			filled = true
		}
		col.Required = notNull && !filled
		if col.Required && restatesColumn[dialectName] {
			col.Definition = nullableDefinition(item, dialectName)
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// partialUpdates are the dialects whose INSERT with a column list into a primary key table is a partial update.
var partialUpdates = map[string]bool{"starrocks": true}

// restatesColumn are the dialects whose MODIFY COLUMN restates the whole column to drop its NOT NULL.
var restatesColumn = map[string]bool{"starrocks": true, "doris": true}

// nullableDefinition is the column written back with NULL for its NOT NULL, for platforms whose MODIFY COLUMN restates
// the whole column (StarRocks, Doris); empty when it can't be written.
func nullableDefinition(column *sqlengine.Expr, dialectName string) string {
	def := column.Copy()
	for _, constraint := range def.ArgL("constraints") {
		if kind := constraint.ArgE("kind"); kind != nil && kind.IsA(sqlengine.KNotNullColumnConstraint) {
			kind.Set("allow_null", true)
		}
	}
	sql, err := def.SQL(dialectName, nil)
	if err != nil {
		return ""
	}
	return sql
}
