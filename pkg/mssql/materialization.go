package mssql

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/tablename"
)

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
	},
	pipeline.MaterializationTypeTable: {
		pipeline.MaterializationStrategyNone:           buildCreateReplaceQuery,
		pipeline.MaterializationStrategyAppend:         buildAppendQuery,
		pipeline.MaterializationStrategyCreateReplace:  buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:   buildIncrementalQuery,
		pipeline.MaterializationStrategyTruncateInsert: ansisql.BuildTruncateInsertQuery,
		pipeline.MaterializationStrategyMerge:          buildMergeQuery,
		pipeline.MaterializationStrategyTimeInterval:   buildTimeIntervalQuery,
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
	},
}

func NewMaterializer(fullRefresh bool) *pipeline.Materializer {
	return &pipeline.Materializer{
		MaterializationMap: matMap,
		FullRefresh:        fullRefresh,
	}
}

func errorMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return "", fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return fmt.Sprintf("CREATE OR ALTER VIEW %s AS\n%s", asset.Name, query), nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) (string, error) {
	mat := task.Materialization

	if len(mat.ClusterBy) > 0 {
		return "", errors.New("MsSQL assets do not support `cluster_by`")
	}
	if hasTypedColumns(task) {
		return buildCreateReplaceQueryWithTypedColumns(task, query)
	}

	query = strings.TrimSuffix(query, ";")
	queries := []string{
		"BEGIN TRANSACTION",
		"DROP TABLE IF EXISTS " + task.Name,
		fmt.Sprintf("SELECT tmp.* INTO %s FROM (%s) AS tmp", task.Name, query),
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func hasTypedColumns(asset *pipeline.Asset) bool {
	if len(asset.Columns) == 0 {
		return false
	}
	for _, col := range asset.Columns {
		if strings.TrimSpace(col.Name) == "" || strings.TrimSpace(col.Type) == "" {
			return false
		}
	}
	return true
}

func buildCreateReplaceQueryWithTypedColumns(asset *pipeline.Asset, query string) (string, error) {
	createTable, err := buildCreateTableStatement(asset)
	if err != nil {
		return "", err
	}

	quotedColumnNames := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		quotedColumnNames = append(quotedColumnNames, quoteIdentifier(col.Name))
	}

	query = strings.TrimSuffix(query, ";")
	queries := []string{
		"BEGIN TRANSACTION",
		"DROP TABLE IF EXISTS " + quoteIdentifier(asset.Name),
		createTable,
		fmt.Sprintf("INSERT INTO %s (%s) %s", quoteIdentifier(asset.Name), strings.Join(quotedColumnNames, ", "), query),
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return byname.InsertInto(asset, query)
}

func buildIncrementalQuery(task *pipeline.Asset, query string) (string, error) {
	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	// SQL Server's DELETE can't alias its target directly, so the predicate uses the DELETE ... FROM form.
	deleteQuery := fmt.Sprintf("DELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName)
	if strings.TrimSpace(mat.IncrementalPredicate) != "" {
		conditions := ansisql.AddIncrementalPredicate(
			[]string{fmt.Sprintf("%s in (SELECT DISTINCT %s FROM %s)", mat.IncrementalKey, mat.IncrementalKey, tempTableName)},
			mat.IncrementalPredicate,
		)
		deleteQuery = fmt.Sprintf("DELETE target FROM %s AS target WHERE %s", task.Name, strings.Join(conditions, " AND "))
	}

	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}
	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf("SELECT alias.* INTO %s FROM (%s\n) AS alias", tempTableName, query),
		deleteQuery,
		insert,
		"DROP TABLE IF EXISTS " + tempTableName,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildMergeQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", asset.Materialization.Strategy)
	}

	mergeColumns := ansisql.GetColumnsWithMergeLogic(asset)
	columnNames, err := byname.WriteColumns(asset) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return "", err
	}

	on := make([]string, 0, len(primaryKeys))
	for _, col := range asset.Columns {
		if col.PrimaryKey {
			on = append(on, mergeKeyCondition(col))
		}
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

	allColumnValues := strings.Join(columnNames, ", ")

	whenMatchedThenQuery := ""

	if len(mergeColumns) > 0 {
		matchedUpdateStatements := make([]string, 0, len(mergeColumns))
		for _, col := range mergeColumns {
			if col.MergeSQL != "" {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("target.%s = %s", col.Name, col.MergeSQL))
			} else {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("target.%s = source.%s", col.Name, col.Name))
			}
		}

		matchedUpdateQuery := strings.Join(matchedUpdateStatements, ", ")
		whenMatchedThenQuery = "WHEN MATCHED THEN UPDATE SET " + matchedUpdateQuery
	}

	mergeLines := []string{
		fmt.Sprintf("MERGE INTO %s target", asset.Name),
		fmt.Sprintf("USING (%s) source ON %s", strings.TrimSuffix(query, ";"), onQuery),
		whenMatchedThenQuery,
		fmt.Sprintf("WHEN NOT MATCHED THEN INSERT(%s) VALUES(%s)", allColumnValues, allColumnValues),
	}

	return strings.Join(mergeLines, "\n") + ";", nil
}

// mergeKeyCondition matches one merge key. A key may hold NULL unless it is declared `nullable: false`, and
// `target.k = source.k` never matches NULL, so such a row would be inserted again on every run.
//
// Nullable keys need both parts. CHECKSUM is equal for equal values and for NULLs of the same type, which gives the
// optimizer an equality to hash on: the OR alone can compare every source row with every target row. The constant
// CASE gives both sides the same type, since equal values of different types can have different checksums. The second
// part decides the match, because different values can share a checksum, and lets the engine use an index on the key.
func mergeKeyCondition(col pipeline.Column) string {
	target, source := "target."+col.Name, "source."+col.Name
	if !col.Nullable.Bool() {
		return fmt.Sprintf("%s = %s", target, source)
	}

	return fmt.Sprintf(
		"CHECKSUM(CASE WHEN 1 = 0 THEN %[2]s ELSE %[1]s END) = CHECKSUM(CASE WHEN 1 = 0 THEN %[1]s ELSE %[2]s END) AND (%[1]s = %[2]s OR (%[1]s IS NULL AND %[2]s IS NULL))",
		target, source,
	)
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity == "" {
		return "", errors.New("time_granularity is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp && asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return "", errors.New("time_granularity must be either 'date', or 'timestamp'")
	}

	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	insert, err := byname.InsertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf(`DELETE FROM %s WHERE %s BETWEEN '%s' AND '%s'`,
			asset.Name,
			asset.Materialization.IncrementalKey,
			startVar,
			endVar),
		insert,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func quoteIdentifier(identifier string) string {
	parts := strings.Split(identifier, ".")
	quotedParts := make([]string, 0, len(parts))
	for _, part := range parts {
		quotedParts = append(quotedParts, "["+strings.ReplaceAll(part, "]", "]]")+"]")
	}

	return strings.Join(quotedParts, ".")
}

func sqlStringLiteral(value string) string {
	return "N'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func buildColumnDefinitions(asset *pipeline.Asset) ([]string, error) {
	columnDefs := make([]string, 0, len(asset.Columns)+1)
	primaryKeys := make([]string, 0)
	foreignKeys := make([]string, 0)
	for _, col := range asset.Columns {
		if col.Type == "" {
			return nil, fmt.Errorf("materialization strategy %s requires column %q to have a type", asset.Materialization.Strategy, col.Name)
		}

		def := fmt.Sprintf("    %s %s", quoteIdentifier(col.Name), col.SQLType())
		if col.Collation != "" {
			def += " COLLATE " + col.Collation
		}
		if col.PrimaryKey || !col.Nullable.Bool() {
			def += " NOT NULL"
		}
		if col.Default != "" {
			def += " DEFAULT " + col.Default
		}
		columnDefs = append(columnDefs, def)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, quoteIdentifier(col.Name))
		}
		if col.ForeignKey != nil && col.ForeignKey.Table != "" && col.ForeignKey.Column != "" {
			foreignKeys = append(foreignKeys, fmt.Sprintf("    FOREIGN KEY (%s) REFERENCES %s (%s)",
				quoteIdentifier(col.Name), quoteIdentifier(col.ForeignKey.Table), quoteIdentifier(col.ForeignKey.Column)))
		}
	}

	if len(primaryKeys) > 0 {
		columnDefs = append(columnDefs, fmt.Sprintf("    PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	columnDefs = append(columnDefs, foreignKeys...)

	return columnDefs, nil
}

func buildCreateTableStatement(asset *pipeline.Asset) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	columnDefs, err := buildColumnDefinitions(asset)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf(
		"CREATE TABLE %s (\n%s\n)",
		quoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
	), nil
}

func buildDDLQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	// Derive the schema component, which is the second-to-last for both
	// `schema.table` and `database.schema.table`. The schema is created in the
	// session's current database, so a three-part name's schema is auto-created
	// only when the database component is the connection's current database.
	cb, ok := tablename.For("mssql")
	if !ok {
		return "", errors.New("mssql table-name capability not found")
	}
	tn, err := cb.Parse(asset.Name, tablename.Defaults{})
	if err != nil {
		return "", err
	}
	queries := make([]string, 0, 2)
	if tn.Schema != "" {
		queries = append(queries, fmt.Sprintf(
			"IF SCHEMA_ID(%s) IS NULL\n    EXEC(N'CREATE SCHEMA %s')",
			sqlStringLiteral(tn.Schema),
			strings.ReplaceAll(quoteIdentifier(tn.Schema), "'", "''"),
		))
	}

	createTableStatement, err := buildCreateTableStatement(asset)
	if err != nil {
		return "", err
	}

	createTable := fmt.Sprintf(
		"IF OBJECT_ID(%s, N'U') IS NULL\nBEGIN\n%s\nEND",
		sqlStringLiteral(asset.Name),
		createTableStatement,
	)
	queries = append(queries, createTable)

	return strings.Join(queries, ";\n") + ";", nil
}

// AddColumnsSQL adds all the new columns in one ALTER, nullable, in ingestr's shape (ADD without COLUMN). T-SQL
// has no IF NOT EXISTS here; a rerun finds the added columns in the table, so it doesn't add them again.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	dialect, longest := "tsql", StringLengths{Varchar: "MAX", Nvarchar: "MAX"}
	if asset.Type == pipeline.AssetTypeSynapseQuery {
		dialect, longest = "synapse", StringLengths{Varchar: "8000", Nvarchar: "4000"}
	}
	defs := make([]string, len(cols))
	for i, col := range cols {
		def, err := ColumnDefinition(col, dialect, longest)
		if err != nil {
			return nil, err
		}
		defs[i] = def
	}
	return []string{fmt.Sprintf("ALTER TABLE %s ADD %s", asset.Name, strings.Join(defs, ", "))}, nil
}

// StringLengths are the longest VARCHAR and NVARCHAR lengths a T-SQL platform takes in a column.
type StringLengths struct{ Varchar, Nvarchar string }

// ColumnDefinition writes a nullable column for ALTER TABLE ... ADD. A string type without a length, as the SQL
// types give it, means one character here, so it gets the longest length instead.
func ColumnDefinition(col sqlparser.Column, dialect string, longest StringLengths) (string, error) {
	name, err := byname.QuoteColumn(col.Name, dialect)
	if err != nil {
		return "", err
	}
	typ := col.Type
	if dt := byname.ParseColumnType(typ, dialect); dt != nil && len(dt.Expressions()) == 0 {
		switch dt.DTypeOf() {
		case sqlengine.DT_VARCHAR, sqlengine.DT_CHAR:
			typ = "VARCHAR(" + longest.Varchar + ")"
		case sqlengine.DT_NVARCHAR, sqlengine.DT_NCHAR:
			typ = "NVARCHAR(" + longest.Nvarchar + ")"
		default:
		}
	}
	return fmt.Sprintf("%s %s NULL", name, typ), nil
}

// DropNotNullSQL makes each column nullable in its own ALTER. T-SQL's ALTER COLUMN restates the type, so each keeps
// the type and collation TableSchema read (Definition), only with NULL.
func (db *DB) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	dialect := "tsql"
	if asset.Type == pipeline.AssetTypeSynapseQuery {
		dialect = "synapse"
	}
	stmts := make([]string, len(columns))
	for i, col := range columns {
		if col.Definition == "" {
			return nil, fmt.Errorf("SQL Server needs the column %s's type to make it nullable", col.Name)
		}
		name, err := byname.QuoteColumn(col.Name, dialect)
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s %s NULL", asset.Name, name, col.Definition)
	}
	return stmts, nil
}
