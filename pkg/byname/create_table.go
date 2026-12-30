package byname

import (
	"errors"
	"strings"

	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// CreateTableColumns reads a SHOW CREATE TABLE's columns in table order (Spark, Databricks). Required is a top-level
// NOT NULL without a default, generation or identity, which the table fills in.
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
	for _, item := range schema.Expressions() {
		if pk := item.Find(sqlengine.KPrimaryKey); pk != nil && !item.IsA(sqlengine.KColumnDef) {
			for _, k := range pk.Expressions() {
				keys[k.Name()] = true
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
			case sqlengine.KDefaultColumnConstraint, sqlengine.KComputedColumnConstraint, sqlengine.KGeneratedAsIdentityColumnConstraint:
				filled = true
			default:
			}
		}
		col.Required = notNull && !filled
		cols = append(cols, col)
	}
	return cols, nil
}
