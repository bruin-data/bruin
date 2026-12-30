package mysql

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

func NewMaterializer(fullRefresh bool) *pipeline.Materializer {
	return &pipeline.Materializer{
		MaterializationMap: matMap,
		FullRefresh:        fullRefresh,
	}
}

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
		pipeline.MaterializationStrategyMerge:         errorMaterializer,
		pipeline.MaterializationStrategyDDL:           errorMaterializer,
		pipeline.MaterializationStrategySCD2ByColumn:  errorMaterializer,
		pipeline.MaterializationStrategySCD2ByTime:    errorMaterializer,
	},
	pipeline.MaterializationTypeTable: {
		pipeline.MaterializationStrategyNone:           buildCreateReplaceQuery,
		pipeline.MaterializationStrategyAppend:         buildAppendQuery,
		pipeline.MaterializationStrategyCreateReplace:  buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:   buildIncrementalQuery,
		pipeline.MaterializationStrategyTruncateInsert: buildTruncateInsertQuery,
		pipeline.MaterializationStrategyMerge:          buildMergeQuery,
		pipeline.MaterializationStrategyTimeInterval:   buildTimeIntervalQuery,
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
		pipeline.MaterializationStrategySCD2ByColumn:   buildSCD2ByColumnQuery,
		pipeline.MaterializationStrategySCD2ByTime:     buildSCD2ByTimeQuery,
	},
}

func errorMaterializer(asset *pipeline.Asset, _ string) (string, error) {
	return "", fmt.Errorf(
		"materialization strategy %s is not supported for materialization type %s and asset type %s",
		asset.Materialization.Strategy,
		asset.Materialization.Type,
		asset.Type,
	)
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return byname.InsertInto(asset, query)
}

func buildIncrementalQuery(asset *pipeline.Asset, query string) (string, error) {
	mat := asset.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	// MySQL only aliases the target of a single-table DELETE from 8.0.16, so the predicate uses
	// the multi-table form, which every MySQL and MariaDB version supports.
	deleteQuery := fmt.Sprintf("DELETE FROM %s WHERE %s IN (SELECT DISTINCT %s FROM %s)", asset.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName)
	if strings.TrimSpace(mat.IncrementalPredicate) != "" {
		conditions := ansisql.AddIncrementalPredicate(
			[]string{fmt.Sprintf("%s IN (SELECT DISTINCT %s FROM %s)", mat.IncrementalKey, mat.IncrementalKey, tempTableName)},
			mat.IncrementalPredicate,
		)
		deleteQuery = fmt.Sprintf("DELETE target FROM %s AS target WHERE %s", asset.Name, strings.Join(conditions, " AND "))
	}

	insert, err := byname.InsertInto(asset, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}
	queries := []string{
		"START TRANSACTION",
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		fmt.Sprintf("CREATE TEMPORARY TABLE %s AS %s", tempTableName, strings.TrimSuffix(query, ";")),
		deleteQuery,
		insert,
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	insert, err := byname.InsertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	queries := []string{
		"START TRANSACTION",
		"TRUNCATE TABLE " + asset.Name,
		insert,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByTime {
		return buildSCD2ByTimefullRefresh(asset, query)
	}
	if asset.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByColumn {
		return buildSCD2ByColumnfullRefresh(asset, query)
	}

	query = strings.TrimSuffix(strings.TrimSpace(query), ";")

	return fmt.Sprintf(
		`DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
%s;`,
		asset.Name,
		asset.Name,
		query,
	), nil
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity == "" {
		return "", errors.New("time_granularity is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp &&
		asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return "", errors.New("time_granularity must be either 'date' or 'timestamp'")
	}

	// MySQL rejects the "T" and "Z" of start_timestamp in a DELETE under strict mode
	// (ERROR 1292), so the bounds are written as plain datetime literals.
	startVar := "{{ start_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}"
	endVar := "{{ end_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	insert, err := byname.InsertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	queries := []string{
		"START TRANSACTION",
		fmt.Sprintf("DELETE FROM %s WHERE %s BETWEEN '%s' AND '%s'",
			asset.Name,
			asset.Materialization.IncrementalKey,
			startVar,
			endVar),
		insert,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildDDLQuery(asset *pipeline.Asset, _ string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", errors.New("DDL strategy requires `columns` to be specified")
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	primaryKeys := make([]string, 0)

	for _, col := range asset.Columns {
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}

		definition := fmt.Sprintf("%s %s", col.Name, col.Type)
		if col.Nullable.Value != nil && !*col.Nullable.Value {
			definition += " NOT NULL"
		}

		if col.Description != "" {
			comment := strings.ReplaceAll(col.Description, `'`, `''`)
			definition += fmt.Sprintf(" COMMENT '%s'", comment)
		}

		columnDefs = append(columnDefs, definition)
	}

	if len(primaryKeys) > 0 {
		columnDefs = append(columnDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	return fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n%s\n);",
		asset.Name,
		strings.Join(columnDefs, ",\n"),
	), nil
}

func buildMergeQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", asset.Materialization.Strategy)
	}

	columnNames, err := byname.WriteColumns(asset) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return "", err
	}
	mergeColumns := ansisql.GetColumnsWithMergeLogic(asset)

	trimmedQuery := strings.TrimSpace(query)
	trimmedQuery = strings.TrimSuffix(trimmedQuery, ";")

	selectColumns := make([]string, 0, len(columnNames))
	for _, col := range columnNames {
		selectColumns = append(selectColumns, "source."+col)
	}

	insertColumns := strings.Join(columnNames, ", ")
	selectClause := strings.Join(selectColumns, ", ")

	tempTableName := "__bruin_merge_tmp_" + helpers.PrefixGenerator()
	onClause := buildJoinConditions(asset.Columns, "target", "source")
	onClause = strings.Join(ansisql.AddIncrementalPredicate([]string{onClause}, asset.Materialization.IncrementalPredicate), " AND ")

	queries := []string{
		"START TRANSACTION",
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		fmt.Sprintf("CREATE TEMPORARY TABLE %s AS\n%s", tempTableName, trimmedQuery),
	}

	if len(mergeColumns) > 0 {
		assignments := make([]string, 0, len(mergeColumns))
		for _, col := range mergeColumns {
			expr := "source." + col.Name
			if col.MergeSQL != "" {
				expr = col.MergeSQL
			}
			assignments = append(assignments, fmt.Sprintf("source.%s = %s", col.Name, expr))
		}

		updateStmt := fmt.Sprintf(
			"UPDATE %s AS source JOIN %s AS target ON %s SET %s",
			tempTableName,
			asset.Name,
			onClause,
			strings.Join(assignments, ", "),
		)
		queries = append(queries, updateStmt)
	}

	deleteStmt := fmt.Sprintf(
		"DELETE target FROM %s AS target JOIN %s AS source ON %s",
		asset.Name,
		tempTableName,
		onClause,
	)

	insertStmt := fmt.Sprintf(
		"INSERT INTO %s (%s)\nSELECT %s\nFROM %s AS source",
		asset.Name,
		insertColumns,
		selectClause,
		tempTableName,
	)

	queries = append(
		queries,
		deleteStmt,
		insertStmt,
		"DROP TEMPORARY TABLE IF EXISTS "+tempTableName,
		"COMMIT",
	)

	return strings.Join(queries, ";\n") + ";", nil
}

// buildJoinConditions matches rows on the primary keys. Plain equality never matches NULL keys, which would insert
// those rows again on every run, so only the keys declared `nullable: false` use it.
func buildJoinConditions(columns []pipeline.Column, leftAlias, rightAlias string) string {
	conditions := make([]string, 0, len(columns))
	for _, col := range columns {
		if !col.PrimaryKey {
			continue
		}
		operator := "<=>"
		if !col.Nullable.Bool() {
			operator = "="
		}
		conditions = append(conditions, fmt.Sprintf("%s.%s %s %s.%s", leftAlias, col.Name, operator, rightAlias, col.Name))
	}
	return strings.Join(conditions, " AND ")
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2_by_time strategy")
	}

	incrementalKey := asset.Materialization.IncrementalKey
	query = strings.TrimSuffix(strings.TrimSpace(query), ";")

	var (
		columnNames      = make([]string, 0, len(asset.Columns))
		primaryKeys      = make([]string, 0, len(asset.Columns))
		incrementalFound bool
	)

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}

		lcType := strings.ToLower(col.Type)
		if col.Name == incrementalKey {
			incrementalFound = true
			if !strings.Contains(lcType, "timestamp") && !strings.Contains(lcType, "datetime") && lcType != "date" {
				return "", errors.New("incremental_key must be TIMESTAMP, DATETIME, or DATE in SCD2_by_time strategy")
			}
		}

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}

		columnNames = append(columnNames, col.Name)
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}

	if !incrementalFound {
		return "", fmt.Errorf("incremental_key %s must be present in columns", incrementalKey)
	}

	tempTableName := "__bruin_scd2_time_tmp_" + helpers.PrefixGenerator()
	timeExpr := fmt.Sprintf("CAST(source.%s AS DATETIME)", incrementalKey)

	joinConditions := make([]string, len(primaryKeys))
	currentJoinConditions := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		joinConditions[i] = fmt.Sprintf("target.%s = source.%s", pk, pk)
		currentJoinConditions[i] = fmt.Sprintf("current.%s = source.%s", pk, pk)
	}
	joinCondition := strings.Join(joinConditions, " AND ")
	currentJoinCondition := strings.Join(currentJoinConditions, " AND ")
	firstPK := primaryKeys[0]

	if byname.WritesQueryColumns(asset) { // schema evolution on: the query's columns, new ones included
		written, err := byname.WriteColumns(asset, byname.SCD2Columns...)
		if err != nil {
			return "", err
		}
		columnNames = written
	}

	sourceSelectColumns := make([]string, len(columnNames))
	for i, col := range columnNames {
		sourceSelectColumns[i] = "source." + col
	}
	selectClause := strings.Join(sourceSelectColumns, ", ")
	insertColumns := append(append([]string{}, columnNames...), "_valid_from", "_valid_until", "_is_current")
	insertList := strings.Join(insertColumns, ", ")

	queries := []string{
		"START TRANSACTION",
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		fmt.Sprintf("CREATE TEMPORARY TABLE %s AS %s", tempTableName, query),
		fmt.Sprintf("UPDATE %s AS target JOIN %s AS source ON %s SET target._valid_until = %s, target._is_current = FALSE WHERE target._is_current = TRUE AND target._valid_from < %s",
			asset.Name, tempTableName, joinCondition, timeExpr, timeExpr),
		fmt.Sprintf("UPDATE %s AS target LEFT JOIN %s AS source ON %s SET target._valid_until = CURRENT_TIMESTAMP, target._is_current = FALSE WHERE target._is_current = TRUE AND source.%s IS NULL",
			asset.Name, tempTableName, joinCondition, firstPK),
		fmt.Sprintf("INSERT INTO %s (%s)\nSELECT %s, %s, CAST('9999-12-31 23:59:59' AS DATETIME), TRUE\nFROM %s AS source\nLEFT JOIN %s AS current ON %s AND current._is_current = TRUE\nWHERE current.%s IS NULL OR current._valid_from < %s",
			asset.Name,
			insertList,
			selectClause,
			timeExpr,
			tempTableName,
			asset.Name,
			currentJoinCondition,
			firstPK,
			timeExpr),
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildSCD2ByTimefullRefresh(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2 strategy")
	}

	incrementalKey := asset.Materialization.IncrementalKey
	query = strings.TrimSuffix(strings.TrimSpace(query), ";")

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_time' requires the `primary_key` field to be set on at least one column")
	}

	srcCols := make([]string, 0, len(asset.Columns))
	incrementalFound := false
	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}

		lcType := strings.ToLower(col.Type)
		if col.Name == incrementalKey {
			incrementalFound = true
			if !strings.Contains(lcType, "timestamp") && !strings.Contains(lcType, "datetime") && lcType != "date" {
				return "", errors.New("incremental_key must be TIMESTAMP, DATETIME, or DATE in SCD2_by_time strategy")
			}
		}

		srcCols = append(srcCols, "src."+col.Name)
	}

	if !incrementalFound {
		return "", fmt.Errorf("incremental_key %s must be present in columns", incrementalKey)
	}

	return fmt.Sprintf(
		`DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
SELECT
  %s,
  CAST(src.%s AS DATETIME) AS _valid_from,
  CAST('9999-12-31 23:59:59' AS DATETIME) AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src;`,
		asset.Name,
		asset.Name,
		strings.Join(srcCols, ",\n  "),
		incrementalKey,
		query,
	), nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", errors.New("SCD2_by_column strategy requires `columns` to be specified")
	}

	query = strings.TrimSuffix(strings.TrimSpace(query), ";")

	incrementalKey := asset.Materialization.IncrementalKey

	var (
		columnNames             = make([]string, 0, len(asset.Columns))
		primaryKeys             = make([]string, 0, len(asset.Columns))
		changeConditionsTarget  = make([]string, 0, len(asset.Columns))
		changeConditionsCurrent = make([]string, 0, len(asset.Columns))
	)

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}

		columnNames = append(columnNames, col.Name)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
			continue
		}

		changeConditionsTarget = append(changeConditionsTarget,
			fmt.Sprintf("NOT (target.%[1]s <=> source.%[1]s)", col.Name))
		changeConditionsCurrent = append(changeConditionsCurrent,
			fmt.Sprintf("NOT (current.%[1]s <=> source.%[1]s)", col.Name))
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column",
			asset.Materialization.Strategy)
	}

	if len(changeConditionsTarget) == 0 {
		return "", errors.New("SCD2_by_column strategy requires at least one non-primary-key column")
	}

	joinConditions := make([]string, len(primaryKeys))
	currentJoinConditions := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		joinConditions[i] = fmt.Sprintf("target.%[1]s = source.%[1]s", pk)
		currentJoinConditions[i] = fmt.Sprintf("current.%[1]s = source.%[1]s", pk)
	}
	joinCondition := strings.Join(joinConditions, " AND ")
	currentJoinCondition := strings.Join(currentJoinConditions, " AND ")
	firstPK := primaryKeys[0]

	if byname.WritesQueryColumns(asset) { // schema evolution on: the query's columns, new ones included
		written, err := byname.WriteColumns(asset, byname.SCD2Columns...)
		if err != nil {
			return "", err
		}
		columnNames = written
	}

	sourceSelectColumns := make([]string, len(columnNames))
	for i, col := range columnNames {
		sourceSelectColumns[i] = "source." + col
	}
	selectClause := strings.Join(sourceSelectColumns, ", ")
	insertColumns := append(append([]string{}, columnNames...), "_valid_from", "_valid_until", "_is_current")
	insertList := strings.Join(insertColumns, ", ")

	changeCondition := strings.Join(changeConditionsTarget, " OR ")
	changeConditionCurrent := strings.Join(changeConditionsCurrent, " OR ")

	tempTableName := "__bruin_scd2_col_tmp_" + helpers.PrefixGenerator()

	validFromExpr := "@current_scd2_ts"
	validUntilUpdateExpr := "@current_scd2_ts"
	if incrementalKey != "" {
		validFromExpr = fmt.Sprintf("CAST(source.%s AS DATETIME)", incrementalKey)
		validUntilUpdateExpr = fmt.Sprintf("CAST(source.%s AS DATETIME)", incrementalKey)
	}

	queries := []string{
		"START TRANSACTION",
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		fmt.Sprintf("CREATE TEMPORARY TABLE %s AS %s", tempTableName, query),
		"SET @current_scd2_ts = CURRENT_TIMESTAMP",
		fmt.Sprintf("UPDATE %s AS target LEFT JOIN %s AS source ON %s SET target._valid_until = @current_scd2_ts, target._is_current = FALSE WHERE target._is_current = TRUE AND source.%s IS NULL",
			asset.Name, tempTableName, joinCondition, firstPK),
		fmt.Sprintf("UPDATE %s AS target JOIN %s AS source ON %s SET target._valid_until = %s, target._is_current = FALSE WHERE target._is_current = TRUE AND (%s)",
			asset.Name, tempTableName, joinCondition, validUntilUpdateExpr, changeCondition),
		fmt.Sprintf("INSERT INTO %s (%s)\nSELECT %s, %s, CAST('9999-12-31 23:59:59' AS DATETIME), TRUE\nFROM %s AS source\nLEFT JOIN %s AS current ON %s AND current._is_current = TRUE\nWHERE current.%s IS NULL OR (%s)",
			asset.Name,
			insertList,
			selectClause,
			validFromExpr,
			tempTableName,
			asset.Name,
			currentJoinCondition,
			firstPK,
			changeConditionCurrent),
		"DROP TEMPORARY TABLE IF EXISTS " + tempTableName,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildSCD2ByColumnfullRefresh(asset *pipeline.Asset, query string) (string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	if len(asset.Columns) == 0 {
		return "", errors.New("SCD2_by_column strategy requires `columns` to be specified")
	}

	query = strings.TrimSuffix(strings.TrimSpace(query), ";")

	selectCols := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		selectCols = append(selectCols, "src."+col.Name)
	}

	validFromExpr := "CURRENT_TIMESTAMP"
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = fmt.Sprintf("CAST(src.%s AS DATETIME)", asset.Materialization.IncrementalKey)
	}

	return fmt.Sprintf(
		`DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
SELECT
  %s,
  %s AS _valid_from,
  CAST('9999-12-31 23:59:59' AS DATETIME) AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src;`,
		asset.Name,
		asset.Name,
		strings.Join(selectCols, ",\n  "),
		validFromExpr,
		query,
	), nil
}

// AddColumnsSQL adds all the new columns in one ALTER, nullable as ingestr adds them. MySQL has no IF NOT EXISTS
// here; a rerun finds the added columns in the table, so it doesn't add them again.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "mysql")
		if err != nil {
			return nil, err
		}
		clauses[i] = fmt.Sprintf("ADD COLUMN %s %s NULL", name, mysqlColumnType(col.Type))
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", asset.Name, strings.Join(clauses, ", "))}, nil
}

// mysqlColumnType gives a string or binary type without a length, as the SQL types give it, the type MySQL takes
// for any length: a bare VARBINARY is rejected, a bare CHAR or BINARY holds one character, TEXT and BLOB 64 KB.
func mysqlColumnType(t string) string {
	dt := byname.ParseColumnType(t, "mysql")
	if dt == nil || len(dt.Expressions()) > 0 {
		return t
	}
	switch kind := dt.DTypeOf(); {
	case sqlengine.DataType_TEXT_TYPES.Has(kind):
		return "LONGTEXT"
	case kind == sqlengine.DT_BINARY || kind == sqlengine.DT_VARBINARY || kind == sqlengine.DT_BLOB:
		return "LONGBLOB"
	default:
		return t
	}
}

// DropNotNullSQL makes the columns nullable in one ALTER, each restated with the definition TableSchema built. It fails
// when the dev environment's parser can't find the table in the ALTER, which could otherwise alter production.
func (c *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(columns))
	for i, col := range columns {
		if col.Definition == "" {
			return nil, fmt.Errorf("can't make the column %s nullable: MySQL's MODIFY COLUMN restates the whole column, and Bruin can't restate this one (a spatial type, or an attribute it doesn't know)", col.Name)
		}
		def := col.Definition
		name, err := byname.QuoteColumn(col.Name, "mysql")
		if err != nil {
			return nil, err
		}
		clauses[i] = fmt.Sprintf("MODIFY COLUMN %s %s", name, def)
		if !alterNames(asset.Name, fmt.Sprintf("ALTER TABLE %s %s", asset.Name, clauses[i])) {
			return nil, fmt.Errorf("the dev environment can't find the table in the ALTER that makes %s nullable (%s)", col.Name, def)
		}
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", asset.Name, strings.Join(clauses, ", "))}, nil
}

// alterNames reports whether the SQL parser, which the dev environment renames tables with, finds the table in stmt.
func alterNames(table, stmt string) bool {
	parser, err := sqlparser.NewSQLParserCached()
	if err != nil {
		return false
	}
	used, err := parser.UsedTables(stmt, "mysql")
	return err == nil && slices.ContainsFunc(used, func(u string) bool { return strings.EqualFold(u, table) })
}
