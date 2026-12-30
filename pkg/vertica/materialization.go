package vertica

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
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query), nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) (string, error) {
	mat := task.Materialization

	if len(mat.ClusterBy) > 0 {
		return "", errors.New("vertica assets do not support `cluster_by`")
	}
	query = strings.TrimSuffix(query, ";")

	// Vertica does not support CREATE OR REPLACE TABLE, so we use DROP + CREATE TABLE AS
	queries := []string{
		"DROP TABLE IF EXISTS " + task.Name + " CASCADE",
		fmt.Sprintf("CREATE TABLE %s AS (%s)", task.Name, query),
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return byname.InsertInto(asset, query)
}

func buildIncrementalQuery(task *pipeline.Asset, query string) (string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(task, "Vertica"); err != nil {
		return "", err
	}

	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}

	// CTAS for temp table must be outside transaction (DDL auto-commits in Vertica).
	// The DELETE+INSERT is wrapped in a transaction for atomicity.
	queries := []string{
		fmt.Sprintf("CREATE LOCAL TEMPORARY TABLE %s ON COMMIT PRESERVE ROWS AS (%s)", tempTableName, query),
		"BEGIN TRANSACTION",
		fmt.Sprintf("DELETE FROM %s WHERE %s IN (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
		insert,
		"COMMIT",
		"DROP TABLE IF EXISTS " + tempTableName,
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
		if !col.PrimaryKey {
			continue
		}
		operator := "<=>" // matches NULL with NULL, and Vertica can still use a hash or merge join
		if !col.Nullable.Bool() {
			operator = "="
		}
		on = append(on, fmt.Sprintf("target.%s %s source.%s", col.Name, operator, col.Name))
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

	allColumnValues := strings.Join(columnNames, ", ")

	sourceColumnValues := make([]string, len(columnNames))
	for i, col := range columnNames {
		sourceColumnValues[i] = "source." + col
	}
	sourceValues := strings.Join(sourceColumnValues, ", ")

	whenMatchedThenQuery := ""

	if len(mergeColumns) > 0 {
		matchedUpdateStatements := make([]string, 0, len(mergeColumns))
		for _, col := range mergeColumns { // Vertica rejects a table alias on the column being set
			if col.MergeSQL != "" {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("%s = %s", col.Name, col.MergeSQL))
			} else {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("%s = source.%s", col.Name, col.Name))
			}
		}

		matchedUpdateQuery := strings.Join(matchedUpdateStatements, ", ")
		whenMatchedThenQuery = "WHEN MATCHED THEN UPDATE SET " + matchedUpdateQuery
	}

	mergeLines := []string{
		fmt.Sprintf("MERGE INTO %s target", asset.Name),
		fmt.Sprintf("USING (%s) source ON %s", strings.TrimSuffix(query, ";"), onQuery),
		whenMatchedThenQuery,
		fmt.Sprintf("WHEN NOT MATCHED THEN INSERT(%s) VALUES(%s)", allColumnValues, sourceValues),
	}

	return strings.Join(mergeLines, "\n") + ";", nil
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

func buildDDLQuery(asset *pipeline.Asset, _ string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	columnDefs := make([]string, 0, len(asset.Columns)+1)
	primaryKeys := make([]string, 0)
	foreignKeys := make([]string, 0)
	columnComments := make([]string, 0)
	for _, col := range asset.Columns {
		if col.Type == "" {
			return "", fmt.Errorf("materialization strategy %s requires column %q to have a type", asset.Materialization.Strategy, col.Name)
		}

		quotedColName := QuoteIdentifier(col.Name)
		definition := fmt.Sprintf("%s %s", quotedColName, col.SQLType())
		if col.Collation != "" {
			definition += " COLLATE " + QuoteIdentifier(col.Collation)
		}
		if col.Default != "" {
			definition += " DEFAULT " + col.Default
		}
		if col.PrimaryKey || !col.Nullable.Bool() {
			definition += " NOT NULL"
		}
		columnDefs = append(columnDefs, definition)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, quotedColName)
		}
		if col.ForeignKey != nil && col.ForeignKey.Table != "" && col.ForeignKey.Column != "" {
			foreignKeys = append(foreignKeys, fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s (%s)",
				quotedColName, QuoteIdentifier(col.ForeignKey.Table), QuoteIdentifier(col.ForeignKey.Column)))
		}
		if col.Description != "" {
			columnComments = append(columnComments, fmt.Sprintf(
				"COMMENT ON COLUMN %s.%s IS '%s'",
				QuoteIdentifier(asset.Name),
				quotedColName,
				strings.ReplaceAll(col.Description, "'", "''"),
			))
		}
	}

	if len(primaryKeys) > 0 {
		columnDefs = append(columnDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	columnDefs = append(columnDefs, foreignKeys...)

	queries := make([]string, 0, 1+len(columnComments))
	queries = append(queries, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n%s\n)", QuoteIdentifier(asset.Name), strings.Join(columnDefs, ",\n")))
	queries = append(queries, columnComments...)

	return strings.Join(queries, ";\n") + ";", nil
}

// AddColumnsSQL adds the query's new columns, one ALTER per column as Vertica's docs write them.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "vertica")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", asset.Name, name, verticaColumnType(col.Type))
	}
	return stmts, nil
}

// verticaColumnType gives a string type without a length, as the SQL types give a literal's, Vertica's longest
// VARCHAR: a bare VARCHAR is VARCHAR(80) there, and a bare CHAR holds one character. An array is written as Vertica's
// column types write it, ARRAY[T]; main's Vertica generator writes T[].
func verticaColumnType(t string) string {
	dt := byname.ParseColumnType(t, "vertica")
	if dt == nil {
		return t
	}
	if dt.DTypeOf() == sqlengine.DT_ARRAY {
		elems := dt.Expressions()
		if len(elems) != 1 {
			return t
		}
		elem, err := elems[0].SQL("vertica", nil)
		if err != nil {
			return t
		}
		return "ARRAY[" + verticaColumnType(elem) + "]"
	}
	if !byname.IsUnsizedText(t, "vertica") {
		return t
	}
	return "VARCHAR(65000)"
}

// DropNotNullSQL drops NOT NULL from one column per ALTER, as AddColumnsSQL adds them.
func (db *DB) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "vertica")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", asset.Name, name)
	}
	return stmts, nil
}
