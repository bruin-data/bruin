package bigquery

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

var (
	integerRangePartitionRegex       = regexp.MustCompile(`(?i)\brange_bucket\s*\(`)
	simpleMergePartitionRegex        = regexp.MustCompile(`(?i)^\s*` + "`?" + `([a-z_][a-z0-9_]*)` + "`?" + `\s*$`)
	dateMergePartitionRegex          = regexp.MustCompile(`(?i)^\s*date\s*\(\s*` + "`?" + `([a-z_][a-z0-9_]*)` + "`?" + `\s*\)\s*$`)
	truncatedMergePartitionRegex     = regexp.MustCompile(`(?i)^\s*(date_trunc|datetime_trunc|timestamp_trunc)\s*\(\s*` + "`?" + `([a-z_][a-z0-9_]*)` + "`?" + `\s*,\s*(day|hour|month|year)\s*\)\s*$`)
	supportedMergePartitionDataTypes = map[string]bool{
		"DATE":      true,
		"DATETIME":  true,
		"TIMESTAMP": true,
	}
)

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
	},
	pipeline.MaterializationTypeMaterializedView: {
		pipeline.MaterializationStrategyNone:           materializedViewMaterializer,
		pipeline.MaterializationStrategyAppend:         errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace:  errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:   errorMaterializer,
		pipeline.MaterializationStrategyTruncateInsert: errorMaterializer,
		pipeline.MaterializationStrategyMerge:          errorMaterializer,
		pipeline.MaterializationStrategyTimeInterval:   errorMaterializer,
		pipeline.MaterializationStrategyDDL:            errorMaterializer,
		pipeline.MaterializationStrategySCD2ByColumn:   errorMaterializer,
		pipeline.MaterializationStrategySCD2ByTime:     errorMaterializer,
	},
	pipeline.MaterializationTypeTable: {
		pipeline.MaterializationStrategyNone:           buildCreateReplaceQuery,
		pipeline.MaterializationStrategyAppend:         buildAppendQuery,
		pipeline.MaterializationStrategyCreateReplace:  buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:   buildIncrementalQuery,
		pipeline.MaterializationStrategyTruncateInsert: buildTruncateInsertQuery,
		pipeline.MaterializationStrategyMerge:          mergeMaterializer,
		pipeline.MaterializationStrategyTimeInterval:   buildTimeIntervalQuery,
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
		pipeline.MaterializationStrategySCD2ByColumn:   buildSCD2ByColumnQuery,
		pipeline.MaterializationStrategySCD2ByTime:     buildSCD2QueryByTime,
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
	if err := validateJobOptions(asset.BigQuery); err != nil {
		return "", err
	}
	optionsClause, err := buildViewOptions(asset)
	if err != nil {
		return "", err
	}
	grantsClause, err := buildGrantStatements(asset, "VIEW")
	if err != nil {
		return "", err
	}

	var stmt string
	if optionsClause == "" {
		stmt = fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query)
	} else {
		stmt = fmt.Sprintf("CREATE OR REPLACE VIEW %s %s AS\n%s", asset.Name, optionsClause, query)
	}
	return appendGrantStatements(stmt, grantsClause), nil
}

func materializedViewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	if err := validateJobOptions(asset.BigQuery); err != nil {
		return "", err
	}
	optionsClause, err := buildMaterializedViewOptions(asset)
	if err != nil {
		return "", err
	}
	grantsClause, err := buildGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}

	parts := []string{"CREATE OR REPLACE MATERIALIZED VIEW " + asset.Name}
	if asset.Materialization.PartitionBy != "" {
		parts = append(parts, "PARTITION BY "+asset.Materialization.PartitionBy)
	}
	if len(asset.Materialization.ClusterBy) > 0 {
		parts = append(parts, "CLUSTER BY "+strings.Join(asset.Materialization.ClusterBy, ", "))
	}
	if optionsClause != "" {
		parts = append(parts, optionsClause)
	}
	stmt := strings.Join(parts, "\n") + " AS\n" + query
	return appendGrantStatements(stmt, grantsClause), nil
}

func buildTruncateInsertQuery(task *pipeline.Asset, query string) (string, error) {
	if err := validateRequirePartitionFilter(task, task.Materialization.PartitionBy != ""); err != nil {
		return "", err
	}

	// BigQuery treats TRUNCATE TABLE as a DML statement, so the truncate and insert can
	// run inside a single transaction. This makes the full refresh atomic: readers never
	// observe the intermediate empty table, and a failed insert rolls back the truncate.
	truncate := "TRUNCATE TABLE " + task.Name
	if task.Materialization.IsIceberg() {
		// Iceberg tables reject TRUNCATE TABLE. Filtering on the raw partition column satisfies
		// require_partition_filter, which a filter on TIMESTAMP_TRUNC(ts, MONTH) wouldn't.
		truncate = fmt.Sprintf("DELETE FROM %s WHERE TRUE", task.Name)
		if column := partitionColumn(task.Materialization.PartitionBy); column != "" {
			truncate = fmt.Sprintf("DELETE FROM %s WHERE `%s` IS NULL OR `%s` IS NOT NULL", task.Name, column, column)
		}
	}
	insert, err := byname.InsertInto(task, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	queries := []string{
		"BEGIN TRANSACTION",
		truncate,
		insert,
		"COMMIT TRANSACTION",
	}
	return strings.Join(queries, ";\n") + ";", nil
}

func mergeMaterializer(asset *pipeline.Asset, query string) (string, error) {
	if err := validateRequirePartitionFilter(asset, asset.Materialization.PartitionBy != ""); err != nil {
		return "", err
	}

	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", asset.Materialization.Strategy)
	}

	mergeColumns := ansisql.GetColumnsWithMergeLogic(asset)
	columnNames, err := byname.WriteColumns(asset)
	if err != nil {
		return "", err
	}

	on := make([]string, 0, len(primaryKeys))
	for _, key := range primaryKeys {
		on = append(on, fmt.Sprintf("(source.%s = target.%s OR (source.%s IS NULL and target.%s IS NULL))", key, key, key, key))
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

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

	if requirePartitionFilterEnabled(asset) {
		return buildPartitionedMergeQuery(asset, query, columnNames, on, whenMatchedThenQuery)
	}

	allColumnValues := strings.Join(columnNames, ", ")
	mergeLines := []string{
		fmt.Sprintf("MERGE %s target", asset.Name),
		fmt.Sprintf("USING (%s) source", strings.TrimSuffix(query, ";")),
		fmt.Sprintf("ON (%s)", onQuery),
		whenMatchedThenQuery,
		fmt.Sprintf("WHEN NOT MATCHED THEN INSERT(%s) VALUES(%s)", allColumnValues, allColumnValues),
	}

	return strings.Join(mergeLines, "\n") + ";", nil
}

type mergePartitionExpression struct {
	columnName string
	dataType   string
	function   string
	unit       string
}

func (p mergePartitionExpression) render(alias string) string {
	column := alias + "." + p.columnName
	switch p.function {
	case "":
		return column
	case "DATE":
		return "DATE(" + column + ")"
	default:
		return fmt.Sprintf("%s(%s, %s)", p.function, column, p.unit)
	}
}

func parseMergePartitionExpression(asset *pipeline.Asset) (mergePartitionExpression, error) {
	expression := asset.Materialization.PartitionBy
	if matches := simpleMergePartitionRegex.FindStringSubmatch(expression); matches != nil {
		column := asset.GetColumnWithName(matches[1])
		if column == nil {
			return mergePartitionExpression{}, errors.Errorf("materialization.partition_by references column %q, but that column is not defined", matches[1])
		}

		dataType := strings.ToUpper(strings.TrimSpace(column.Type))
		if !supportedMergePartitionDataTypes[dataType] {
			return mergePartitionExpression{}, errors.Errorf(
				"partition-scoped BigQuery merge requires partition column %q to have type DATE, DATETIME, or TIMESTAMP, got %q",
				column.Name,
				column.Type,
			)
		}

		return mergePartitionExpression{columnName: column.Name, dataType: dataType}, nil
	}

	if matches := dateMergePartitionRegex.FindStringSubmatch(expression); matches != nil {
		column := asset.GetColumnWithName(matches[1])
		if column == nil {
			return mergePartitionExpression{}, errors.Errorf("materialization.partition_by references column %q, but that column is not defined", matches[1])
		}
		return mergePartitionExpression{columnName: column.Name, dataType: "DATE", function: "DATE"}, nil
	}

	if matches := truncatedMergePartitionRegex.FindStringSubmatch(expression); matches != nil {
		column := asset.GetColumnWithName(matches[2])
		if column == nil {
			return mergePartitionExpression{}, errors.Errorf("materialization.partition_by references column %q, but that column is not defined", matches[2])
		}

		function := strings.ToUpper(matches[1])
		dataType := strings.TrimSuffix(function, "_TRUNC")
		return mergePartitionExpression{
			columnName: column.Name,
			dataType:   dataType,
			function:   function,
			unit:       strings.ToUpper(matches[3]),
		}, nil
	}

	return mergePartitionExpression{}, errors.Errorf(
		"partition-scoped BigQuery merge does not support materialization.partition_by expression %q; use a DATE, DATETIME, or TIMESTAMP column, DATE(column), or a supported *_TRUNC(column, unit) expression",
		expression,
	)
}

func validatePartitionedMerge(asset *pipeline.Asset) error {
	partition, err := parseMergePartitionExpression(asset)
	if err != nil {
		return err
	}

	partitionColumn := asset.GetColumnWithName(partition.columnName)
	if partitionColumn.PrimaryKey {
		return nil
	}

	// When the partition is the bare column, rewriting the column rewrites the partition, so
	// partition_key_immutable cannot hold: the merge does not match the row in its old partition
	// and the insert then duplicates it into the new one. Truncated partitions are left alone
	// because there a value can change without crossing a partition boundary.
	if partition.function == "" && (partitionColumn.UpdateOnMerge || partitionColumn.MergeSQL != "") {
		return errors.Errorf(
			"partition column %q cannot use update_on_merge or merge_sql in a partition-scoped BigQuery merge because rewriting it moves the row to another partition and duplicates it; drop update_on_merge/merge_sql from the column, or disable bigquery.require_partition_filter so a normal merge can search the whole target",
			partition.columnName,
		)
	}

	if asset.BigQuery.PartitionKeyImmutable != nil && *asset.BigQuery.PartitionKeyImmutable {
		return nil
	}

	return errors.Errorf(
		"partition-scoped BigQuery merge requires partition column %q to be a primary key or bigquery.partition_key_immutable to be true; otherwise an existing row could be left behind when its partition value changes",
		partition.columnName,
	)
}

func buildPartitionedMergeQuery(
	asset *pipeline.Asset,
	query string,
	columnNames []string,
	matchConditions []string,
	whenMatchedThenQuery string,
) (string, error) {
	partition, err := parseMergePartitionExpression(asset)
	if err != nil {
		return "", err
	}

	suffix := helpers.PrefixGenerator()
	sourceTable := "__bruin_merge_source_" + suffix
	partitionVariable := "bruin_merge_partitions_" + suffix
	sourcePartitionExpression := partition.render("source")
	targetPartitionExpression := partition.render("target")
	targetPartitionFilter := fmt.Sprintf("%s IN UNNEST(%s)", targetPartitionExpression, partitionVariable)
	filteredMatchConditions := append([]string{targetPartitionFilter}, matchConditions...)
	filteredMatchQuery := strings.Join(filteredMatchConditions, " AND ")

	statements := []string{
		fmt.Sprintf("DECLARE %s ARRAY<%s>", partitionVariable, partition.dataType),
		"BEGIN TRANSACTION",
		fmt.Sprintf("CREATE TEMP TABLE %s AS %s", sourceTable, strings.TrimSuffix(query, ";")),
		fmt.Sprintf(
			"SET %s = ARRAY(SELECT DISTINCT %s FROM %s source WHERE %s IS NOT NULL)",
			partitionVariable,
			sourcePartitionExpression,
			sourceTable,
			sourcePartitionExpression,
		),
		fmt.Sprintf(
			"ASSERT NOT EXISTS (SELECT 1 FROM %s source WHERE %s IS NULL) AS 'partition-scoped merge requires non-null partition values'",
			sourceTable,
			sourcePartitionExpression,
		),
	}

	insertTable := sourceTable
	notMatchedFilter := []string{
		"WHERE NOT EXISTS (",
		"  SELECT 1",
		fmt.Sprintf("  FROM %s target", asset.Name),
		"  WHERE " + filteredMatchQuery,
		")",
	}

	if whenMatchedThenQuery != "" {
		// The merge below mutates the target, so the rows that still need inserting have to be
		// captured beforehand. Re-evaluating the match after the update would re-select any row
		// whose incremental predicate stopped holding because the merge changed a column it
		// references, and insert a duplicate of it.
		insertTable = "__bruin_merge_new_" + suffix
		statements = append(statements, strings.Join(append([]string{
			fmt.Sprintf("CREATE TEMP TABLE %s AS", insertTable),
			fmt.Sprintf("SELECT source.* FROM %s source", sourceTable),
		}, notMatchedFilter...), "\n"))

		statements = append(statements, strings.Join([]string{
			fmt.Sprintf("MERGE %s target", asset.Name),
			fmt.Sprintf("USING %s source", sourceTable),
			fmt.Sprintf("ON (%s)", filteredMatchQuery),
			whenMatchedThenQuery,
		}, "\n"))

		notMatchedFilter = nil
	}

	sourceColumnNames := make([]string, len(columnNames))
	for i, column := range columnNames {
		sourceColumnNames[i] = "source." + column
	}

	insertLines := make([]string, 0, 3+len(notMatchedFilter))
	insertLines = append(
		insertLines,
		fmt.Sprintf("INSERT INTO %s(%s)", asset.Name, strings.Join(columnNames, ", ")),
		"SELECT "+strings.Join(sourceColumnNames, ", "),
		fmt.Sprintf("FROM %s source", insertTable),
	)
	statements = append(statements, strings.Join(append(insertLines, notMatchedFilter...), "\n"))
	statements = append(statements, "COMMIT TRANSACTION")

	return strings.Join(statements, ";\n") + ";", nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := validateRequirePartitionFilter(asset, asset.Materialization.PartitionBy != ""); err != nil {
		return "", err
	}

	return byname.InsertInto(asset, query)
}

func buildIncrementalQuery(asset *pipeline.Asset, query string) (string, error) {
	mat := asset.Materialization
	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", mat.Strategy)
	}
	if err := validateRequirePartitionFilter(asset, mat.PartitionBy != ""); err != nil {
		return "", err
	}

	foundCol := asset.GetColumnWithName(mat.IncrementalKey)
	if foundCol == nil || foundCol.Type == "" || foundCol.Type == "UNKNOWN" {
		return buildIncrementalQueryWithoutTempVariable(asset, query)
	}

	randPrefix := helpers.PrefixGenerator()
	tempTableName := "__bruin_tmp_" + randPrefix

	declaredVarName := "distinct_keys_" + randPrefix
	insert, err := byname.InsertInto(asset, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}
	queries := []string{
		fmt.Sprintf("DECLARE %s array<%s>", declaredVarName, foundCol.Type),
		"BEGIN TRANSACTION",
		fmt.Sprintf("CREATE TEMP TABLE %s AS %s", tempTableName, strings.TrimSuffix(query, ";")),
		fmt.Sprintf("SET %s = (SELECT array_agg(distinct %s) FROM %s)", declaredVarName, mat.IncrementalKey, tempTableName),
		ansisql.BuildIncrementalDelete(asset.Name, fmt.Sprintf("%s in unnest(%s)", mat.IncrementalKey, declaredVarName), mat.IncrementalPredicate),
		insert,
		"COMMIT TRANSACTION",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildIncrementalQueryWithoutTempVariable(asset *pipeline.Asset, query string) (string, error) {
	mat := asset.Materialization
	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	insert, err := byname.InsertInto(asset, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}

	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf("CREATE TEMP TABLE %s AS %s", tempTableName, strings.TrimSuffix(query, ";")),
		ansisql.BuildIncrementalDelete(asset.Name, fmt.Sprintf("%s in (SELECT DISTINCT %s FROM %s)", mat.IncrementalKey, mat.IncrementalKey, tempTableName), mat.IncrementalPredicate),
		insert,
		"COMMIT TRANSACTION",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

// ValidateTableOptions reports configuration errors in an asset's `bigquery` block without
// rendering a query. Linting uses it so that `bruin validate` rejects exactly the configurations
// that would later fail while materializing the asset.
func ValidateTableOptions(asset *pipeline.Asset) error {
	if asset.BigQuery.IsZero() {
		return nil
	}

	if err := validateJobOptions(asset.BigQuery); err != nil {
		return err
	}

	switch asset.Materialization.Type {
	case pipeline.MaterializationTypeTable:
		if _, err := buildTableOptions(asset, assetIsPartitioned(asset)); err != nil {
			return err
		}
		_, err := buildGrantStatements(asset, "TABLE")
		return err
	case pipeline.MaterializationTypeView:
		if _, err := buildViewOptions(asset); err != nil {
			return err
		}
		_, err := buildGrantStatements(asset, "VIEW")
		return err
	case pipeline.MaterializationTypeMaterializedView:
		if _, err := buildMaterializedViewOptions(asset); err != nil {
			return err
		}
		_, err := buildGrantStatements(asset, "TABLE")
		return err
	default:
		return nil
	}
}

// assetIsPartitioned reports whether materializing the asset produces a partitioned table.
// SCD2 strategies fall back to partitioning on `DATE(_valid_from)` when partition_by is omitted.
func assetIsPartitioned(asset *pipeline.Asset) bool {
	switch asset.Materialization.Strategy {
	case pipeline.MaterializationStrategySCD2ByTime, pipeline.MaterializationStrategySCD2ByColumn:
		return true
	default:
		return asset.Materialization.PartitionBy != ""
	}
}

func validateRequirePartitionFilter(asset *pipeline.Asset, partitioned bool) error {
	if !requirePartitionFilterEnabled(asset) {
		return nil
	}
	if !partitioned {
		return errors.New("bigquery.require_partition_filter requires materialization.partition_by to be set")
	}

	switch asset.Materialization.Strategy {
	case pipeline.MaterializationStrategySCD2ByTime, pipeline.MaterializationStrategySCD2ByColumn:
		return errors.Errorf(
			"bigquery.require_partition_filter is not supported with materialization strategy %s because its incremental query scans all target partitions",
			asset.Materialization.Strategy,
		)
	case pipeline.MaterializationStrategyMerge:
		return validatePartitionedMerge(asset)
	case pipeline.MaterializationStrategyDeleteInsert:
		if !partitionExpressionReferencesColumn(asset.Materialization.PartitionBy, asset.Materialization.IncrementalKey) {
			return errors.New("bigquery.require_partition_filter with materialization strategy delete+insert requires materialization.partition_by to use materialization.incremental_key")
		}
		column := asset.GetColumnWithName(asset.Materialization.IncrementalKey)
		if column == nil || column.Type == "" || column.Type == "UNKNOWN" {
			return errors.New("bigquery.require_partition_filter with materialization strategy delete+insert requires the incremental key column type to be set")
		}
	case pipeline.MaterializationStrategyTimeInterval:
		if !partitionExpressionReferencesColumn(asset.Materialization.PartitionBy, asset.Materialization.IncrementalKey) {
			return errors.New("bigquery.require_partition_filter with materialization strategy time_interval requires materialization.partition_by to use materialization.incremental_key")
		}
	default:
		return nil
	}

	return nil
}

func requirePartitionFilterEnabled(asset *pipeline.Asset) bool {
	return asset.BigQuery.RequirePartitionFilter != nil && *asset.BigQuery.RequirePartitionFilter
}

func partitionExpressionReferencesColumn(expression, column string) bool {
	if column == "" {
		return false
	}

	column = strings.Trim(strings.TrimSpace(column), "`")
	return strings.EqualFold(partitionColumn(expression), column)
}

// partitionColumn returns the column a partition expression is built on, e.g. ts for DATE(ts).
func partitionColumn(expression string) string {
	candidate := strings.TrimSpace(expression)
	for {
		openParen := strings.IndexByte(candidate, '(')
		if openParen == -1 {
			break
		}

		argument := candidate[openParen+1:]
		depth := 0
		end := len(argument)
		for index, char := range argument {
			switch char {
			case '(':
				depth++
			case ')':
				if depth == 0 {
					end = index
					goto argumentFound
				}
				depth--
			case ',':
				if depth == 0 {
					end = index
					goto argumentFound
				}
			}
		}

	argumentFound:
		candidate = strings.TrimSpace(argument[:end])
	}

	return strings.Trim(strings.TrimSpace(candidate), "`")
}

func validateJobOptions(cfg pipeline.BigQueryConfig) error {
	if cfg.MaximumBytesBilled != nil && *cfg.MaximumBytesBilled < 0 {
		return errors.Errorf("bigquery.maximum_bytes_billed must be non-negative, got %d", *cfg.MaximumBytesBilled)
	}
	if p := strings.TrimSpace(cfg.Priority); p != "" {
		switch strings.ToLower(p) {
		case "interactive", "batch":
		default:
			return errors.Errorf("bigquery.priority must be 'interactive' or 'batch', got %q", cfg.Priority)
		}
	}
	for k := range cfg.JobLabels {
		if strings.TrimSpace(k) == "" {
			return errors.New("bigquery.job_labels keys must not be empty")
		}
	}
	return nil
}

func formatExpirationOption(hoursToExpiration *float64) (string, error) {
	if hoursToExpiration == nil {
		return "", nil
	}
	hours := *hoursToExpiration
	if hours == 0 {
		return "", nil
	}
	if hours < 0 || math.IsNaN(hours) || math.IsInf(hours, 0) {
		return "", errors.Errorf("bigquery.hours_to_expiration must be a positive number, got %s", strconv.FormatFloat(hours, 'f', -1, 64))
	}
	if math.Trunc(hours) == hours {
		return fmt.Sprintf("expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL %d HOUR)", int64(hours)), nil
	}
	seconds := int64(math.Round(hours * 3600))
	if seconds <= 0 {
		seconds = 1
	}
	return fmt.Sprintf("expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL %d SECOND)", seconds), nil
}

func formatLabelsOption(labels map[string]string) (string, error) {
	if len(labels) == 0 {
		return "", nil
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		if strings.TrimSpace(k) == "" {
			return "", errors.New("bigquery.labels keys must not be empty")
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, fmt.Sprintf("(%q, %q)", k, labels[k]))
	}
	return "labels = [" + strings.Join(pairs, ", ") + "]", nil
}

func formatMaxStalenessOption(maxStaleness string) string {
	trimmed := strings.TrimSpace(maxStaleness)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToUpper(trimmed), "INTERVAL ") {
		return "max_staleness = " + trimmed
	}
	return "max_staleness = INTERVAL " + trimmed
}

func buildViewOptions(asset *pipeline.Asset) (string, error) {
	options := make([]string, 0, 3)

	if exp, err := formatExpirationOption(asset.BigQuery.HoursToExpiration); err != nil {
		return "", err
	} else if exp != "" {
		options = append(options, exp)
	}

	if name := strings.TrimSpace(asset.BigQuery.FriendlyName); name != "" {
		options = append(options, fmt.Sprintf("friendly_name = %q", name))
	}

	if lbl, err := formatLabelsOption(asset.BigQuery.Labels); err != nil {
		return "", err
	} else if lbl != "" {
		options = append(options, lbl)
	}

	if len(options) == 0 {
		return "", nil
	}
	return "OPTIONS (" + strings.Join(options, ", ") + ")", nil
}

func buildMaterializedViewOptions(asset *pipeline.Asset) (string, error) {
	options := make([]string, 0, 8)

	if asset.BigQuery.EnableRefresh != nil {
		if *asset.BigQuery.EnableRefresh {
			options = append(options, "enable_refresh = TRUE")
		} else {
			options = append(options, "enable_refresh = FALSE")
		}
	}

	if asset.BigQuery.RefreshIntervalMinutes != nil {
		minutes := *asset.BigQuery.RefreshIntervalMinutes
		if minutes <= 0 || math.IsNaN(minutes) || math.IsInf(minutes, 0) {
			return "", errors.Errorf("bigquery.refresh_interval_minutes must be a positive number, got %s", strconv.FormatFloat(minutes, 'f', -1, 64))
		}
		options = append(options, "refresh_interval_minutes = "+strconv.FormatFloat(minutes, 'f', -1, 64))
	}

	if staleness := formatMaxStalenessOption(asset.BigQuery.MaxStaleness); staleness != "" {
		options = append(options, staleness)
	}

	if asset.BigQuery.AllowNonIncrementalDefinition != nil {
		if *asset.BigQuery.AllowNonIncrementalDefinition {
			options = append(options, "allow_non_incremental_definition = TRUE")
		} else {
			options = append(options, "allow_non_incremental_definition = FALSE")
		}
	}

	if exp, err := formatExpirationOption(asset.BigQuery.HoursToExpiration); err != nil {
		return "", err
	} else if exp != "" {
		options = append(options, exp)
	}

	if kms := strings.TrimSpace(asset.BigQuery.KMSKeyName); kms != "" {
		options = append(options, fmt.Sprintf("kms_key_name = %q", kms))
	}

	if name := strings.TrimSpace(asset.BigQuery.FriendlyName); name != "" {
		options = append(options, fmt.Sprintf("friendly_name = %q", name))
	}

	if lbl, err := formatLabelsOption(asset.BigQuery.Labels); err != nil {
		return "", err
	} else if lbl != "" {
		options = append(options, lbl)
	}

	if len(options) == 0 {
		return "", nil
	}
	return "OPTIONS (" + strings.Join(options, ", ") + ")", nil
}

func buildGrantStatements(asset *pipeline.Asset, resourceType string) ([]string, error) {
	if len(asset.BigQuery.Grants) == 0 {
		return nil, nil
	}

	roles := make([]string, 0, len(asset.BigQuery.Grants))
	for role := range asset.BigQuery.Grants {
		if strings.TrimSpace(role) == "" {
			return nil, errors.New("bigquery.grants role must not be empty")
		}
		roles = append(roles, role)
	}
	slices.Sort(roles)

	statements := make([]string, 0, len(roles))
	for _, role := range roles {
		principals := asset.BigQuery.Grants[role]
		if len(principals) == 0 {
			return nil, errors.Errorf("bigquery.grants[%q] must specify at least one principal", role)
		}
		quoted := make([]string, 0, len(principals))
		for _, principal := range principals {
			p := strings.TrimSpace(principal)
			if p == "" {
				return nil, errors.Errorf("bigquery.grants[%q] contains an empty principal", role)
			}
			quoted = append(quoted, fmt.Sprintf("%q", p))
		}
		cleanRole := strings.Trim(strings.TrimSpace(role), "`")
		statements = append(statements, fmt.Sprintf("GRANT `%s` ON %s %s TO %s", cleanRole, resourceType, asset.Name, strings.Join(quoted, ", ")))
	}
	return statements, nil
}

func appendGrantStatements(stmt string, grants []string) string {
	if len(grants) == 0 {
		return stmt
	}
	base := strings.TrimRight(strings.TrimSpace(stmt), ";")
	return base + ";\n" + strings.Join(grants, ";\n") + ";"
}

// buildTableOptions returns the OPTIONS clause of a CREATE TABLE statement. For Iceberg tables it is
// prefixed with the WITH CONNECTION clause, which BigQuery expects right before OPTIONS.
func buildTableOptions(asset *pipeline.Asset, partitioned bool) (string, error) {
	options := make([]string, 0, 10)

	if err := validateJobOptions(asset.BigQuery); err != nil {
		return "", err
	}
	if asset.BigQuery.EnableRefresh != nil {
		return "", errors.New("bigquery.enable_refresh is only supported for materialized_view assets")
	}
	if asset.BigQuery.RefreshIntervalMinutes != nil {
		return "", errors.New("bigquery.refresh_interval_minutes is only supported for materialized_view assets")
	}
	if asset.BigQuery.AllowNonIncrementalDefinition != nil {
		return "", errors.New("bigquery.allow_non_incremental_definition is only supported for materialized_view assets")
	}

	if err := validateRequirePartitionFilter(asset, partitioned); err != nil {
		return "", err
	}

	connectionClause := ""
	if asset.Materialization.IsIceberg() {
		connectionClause = "WITH CONNECTION DEFAULT "
		if conn := strings.Trim(asset.BigQuery.CloudResourceConnection, "`"); conn != "" {
			connectionClause = "WITH CONNECTION `" + conn + "` "
		}
		options = append(options, "file_format = 'PARQUET'", "table_format = 'ICEBERG'")
		// The operator rejects Iceberg assets without one before rendering.
		if asset.BigQuery.StorageURI != "" {
			options = append(options, fmt.Sprintf("storage_uri = %q", asset.BigQuery.StorageURI))
		}
	}
	if asset.BigQuery.RequirePartitionFilter != nil && *asset.BigQuery.RequirePartitionFilter {
		options = append(options, "require_partition_filter = TRUE")
	}

	if asset.BigQuery.PartitionExpirationDays != nil {
		// zero means "do not expire partitions", which is also how an inherited pipeline default is disabled.
		if expirationDays := *asset.BigQuery.PartitionExpirationDays; expirationDays != 0 {
			if expirationDays < 0 || math.IsNaN(expirationDays) || math.IsInf(expirationDays, 0) {
				return "", errors.Errorf("bigquery.partition_expiration_days must be a positive number, got %s", strconv.FormatFloat(expirationDays, 'f', -1, 64))
			}
			if !partitioned {
				return "", errors.New("bigquery.partition_expiration_days requires materialization.partition_by to be set")
			}
			if integerRangePartitionRegex.MatchString(asset.Materialization.PartitionBy) {
				return "", errors.New("bigquery.partition_expiration_days is not supported for integer-range partitioned tables")
			}
			options = append(options, "partition_expiration_days = "+strconv.FormatFloat(expirationDays, 'f', -1, 64))
		}
	}

	if exp, err := formatExpirationOption(asset.BigQuery.HoursToExpiration); err != nil {
		return "", err
	} else if exp != "" {
		options = append(options, exp)
	}

	if kms := strings.TrimSpace(asset.BigQuery.KMSKeyName); kms != "" {
		options = append(options, fmt.Sprintf("kms_key_name = %q", kms))
	}

	if name := strings.TrimSpace(asset.BigQuery.FriendlyName); name != "" {
		options = append(options, fmt.Sprintf("friendly_name = %q", name))
	}

	if staleness := formatMaxStalenessOption(asset.BigQuery.MaxStaleness); staleness != "" {
		options = append(options, staleness)
	}

	if lbl, err := formatLabelsOption(asset.BigQuery.Labels); err != nil {
		return "", err
	} else if lbl != "" {
		options = append(options, lbl)
	}

	if len(options) == 0 {
		return "", nil
	}

	return connectionClause + "OPTIONS (" + strings.Join(options, ", ") + ")", nil
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	mat := asset.Materialization
	switch asset.Materialization.Strategy {
	case pipeline.MaterializationStrategySCD2ByTime:
		return buildSCD2ByTimefullRefresh(asset, query)
	case pipeline.MaterializationStrategySCD2ByColumn:
		return buildSCD2ByColumnfullRefresh(asset, query)
	default:
		partitionClause := ""

		if mat.PartitionBy != "" {
			partitionClause = "PARTITION BY " + mat.PartitionBy
		}

		clusterByClause := ""
		if len(mat.ClusterBy) > 0 {
			clusterByClause = "CLUSTER BY " + strings.Join(mat.ClusterBy, ", ")
		}

		optionsClause, err := buildTableOptions(asset, mat.PartitionBy != "")
		if err != nil {
			return "", err
		}
		grantsClause, err := buildGrantStatements(asset, "TABLE")
		if err != nil {
			return "", err
		}
		var stmt string
		if optionsClause == "" {
			stmt = fmt.Sprintf("CREATE OR REPLACE TABLE %s %s %s AS\n%s", asset.Name, partitionClause, clusterByClause, query)
		} else {
			stmt = fmt.Sprintf("CREATE OR REPLACE TABLE %s %s %s %s AS\n%s", asset.Name, partitionClause, clusterByClause, optionsClause, query)
		}
		return appendGrantStatements(stmt, grantsClause), nil
	}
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
	if err := validateRequirePartitionFilter(asset, asset.Materialization.PartitionBy != ""); err != nil {
		return "", err
	}

	insert, err := byname.InsertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}

	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf(`DELETE FROM %s WHERE %s BETWEEN '%s' AND '%s'`,
			asset.Name,
			asset.Materialization.IncrementalKey,
			startVar,
			endVar),
		insert,
		"COMMIT TRANSACTION",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildDDLQuery(asset *pipeline.Asset, query string) (string, error) {
	columnDefs := make([]string, 0, len(asset.Columns))
	primaryKeys := []string{}

	foreignKeys := []string{}

	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())

		// BigQuery's column_schema grammar is: type [COLLATE] [DEFAULT] [NOT NULL] [OPTIONS].
		if col.Collation != "" {
			def += fmt.Sprintf(" COLLATE %q", col.Collation)
		}
		if col.Default != "" {
			def += " DEFAULT " + col.Default
		}
		if !col.Nullable.Bool() {
			def += " NOT NULL"
		}
		if col.Description != "" {
			def += fmt.Sprintf(` OPTIONS(description=%q)`, col.Description)
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
		if col.ForeignKey != nil && col.ForeignKey.Table != "" && col.ForeignKey.Column != "" {
			foreignKeys = append(foreignKeys, fmt.Sprintf(
				"FOREIGN KEY (%s) REFERENCES %s(%s) NOT ENFORCED",
				col.Name, col.ForeignKey.Table, col.ForeignKey.Column,
			))
		}
		columnDefs = append(columnDefs, def)
	}

	if len(primaryKeys) > 0 {
		primaryKeyClause := fmt.Sprintf("PRIMARY KEY (%s) NOT ENFORCED", strings.Join(primaryKeys, ", "))
		columnDefs = append(columnDefs, primaryKeyClause)
	}

	columnDefs = append(columnDefs, foreignKeys...)

	q := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n  %s\n)",
		asset.Name,
		strings.Join(columnDefs, ",\n  "),
	)

	if asset.Materialization.PartitionBy != "" {
		q += "\nPARTITION BY " + asset.Materialization.PartitionBy
	}
	if len(asset.Materialization.ClusterBy) > 0 {
		q += "\nCLUSTER BY " + strings.Join(asset.Materialization.ClusterBy, ", ")
	}

	optionsClause, err := buildTableOptions(asset, asset.Materialization.PartitionBy != "")
	if err != nil {
		return "", err
	}
	if optionsClause != "" {
		q += "\n" + optionsClause
	}
	grantsClause, err := buildGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}

	return appendGrantStatements(q, grantsClause), nil
}

func buildSCD2QueryByTime(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimRight(query, ";")

	if err := validateRequirePartitionFilter(asset, assetIsPartitioned(asset)); err != nil {
		return "", err
	}

	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2_by_time strategy")
	}

	var (
		primaryKeys  = make([]string, 0, 4)
		joinConds    = make([]string, 0, 5)
		insertCols   = make([]string, 0, 12)
		insertValues = make([]string, 0, 12)
	)
	for _, col := range asset.Columns {
		switch col.Name {
		case "_valid_from", "_valid_until", "_is_current":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.Name == asset.Materialization.IncrementalKey {
			lcType := strings.ToLower(col.Type)
			if lcType != "timestamp" && lcType != "date" {
				return "", errors.New("incremental_key must be TIMESTAMP or DATE in SCD2_by_time strategy")
			}
		}

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
	}

	// with schema evolution on, the query's columns, new ones included; SCD2 writes its own columns itself
	written, err := byname.WriteColumns(asset, byname.SCD2Columns...)
	if err != nil {
		return "", err
	}
	for _, c := range written {
		insertCols = append(insertCols, c)
		insertValues = append(insertValues, "source."+c)
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf(
			"materialization strategy %s requires the primary_key field to be set on at least one column",
			asset.Materialization.Strategy,
		)
	}
	pkList := strings.Join(primaryKeys, ", ")
	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")
	insertValues = append(
		insertValues,
		"CAST(source."+asset.Materialization.IncrementalKey+" AS TIMESTAMP)",
		"TIMESTAMP('9999-12-31')",
		"TRUE",
	)

	for _, pk := range primaryKeys {
		joinConds = append(joinConds, fmt.Sprintf("target.%[1]s = source.%[1]s", pk))
	}
	joinConds = append(joinConds, "target._is_current AND source._is_current")
	onCondition := strings.Join(joinConds, " AND ")
	tbl := fmt.Sprintf("`%s`", asset.Name)

	queryStr := fmt.Sprintf(
		`
MERGE INTO %s AS target
USING (
  WITH s1 AS (
    %s
  )
  SELECT s1.*, TRUE AS _is_current
  FROM   s1
  UNION ALL
  SELECT s1.*, FALSE AS _is_current
  FROM s1
  JOIN   %s AS t1 USING (%s)
  WHERE  t1._valid_from < CAST (s1.%s AS TIMESTAMP) AND t1._is_current
) AS source
ON  %s

WHEN MATCHED AND (
  target._valid_from < CAST (source.%s AS TIMESTAMP)
) THEN
  UPDATE SET
    target._valid_until = CAST (source.%s AS TIMESTAMP),
    target._is_current  = FALSE

WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN
  UPDATE SET 
    target._valid_until = CURRENT_TIMESTAMP(),
    target._is_current  = FALSE

WHEN NOT MATCHED BY TARGET THEN
  INSERT (%s)
  VALUES (%s);`,
		tbl,
		strings.TrimSpace(query),
		tbl,
		pkList,
		asset.Materialization.IncrementalKey,
		onCondition,
		asset.Materialization.IncrementalKey,
		asset.Materialization.IncrementalKey,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
	)

	return strings.TrimSpace(queryStr), nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimRight(query, ";")
	if err := validateRequirePartitionFilter(asset, assetIsPartitioned(asset)); err != nil {
		return "", err
	}

	var (
		primaryKeys      = make([]string, 0, 4)
		compareConds     = make([]string, 0, 12)
		compareCondsS1T1 = make([]string, 0, 4)
		insertCols       = make([]string, 0, 12)
		insertValues     = make([]string, 0, 12)
	)

	incrementalKey := asset.Materialization.IncrementalKey

	for _, col := range asset.Columns {
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if !col.PrimaryKey {
			compareConds = append(compareConds,
				fmt.Sprintf("target.%[1]s != source.%[1]s", col.Name))
			compareCondsS1T1 = append(compareCondsS1T1,
				fmt.Sprintf("t1.%[1]s != s1.%[1]s", col.Name))
		}
	}

	// with schema evolution on, the query's columns, new ones included; SCD2 writes its own columns itself
	written, err := byname.WriteColumns(asset, byname.SCD2Columns...)
	if err != nil {
		return "", err
	}
	for _, c := range written {
		insertCols = append(insertCols, c)
		insertValues = append(insertValues, "source."+c)
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column",
			asset.Materialization.Strategy)
	}

	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")

	validFromExpr := "CURRENT_TIMESTAMP()"
	validUntilUpdateExpr := "CURRENT_TIMESTAMP()"
	if incrementalKey != "" {
		validFromExpr = fmt.Sprintf("CAST(source.%s AS TIMESTAMP)", incrementalKey)
		validUntilUpdateExpr = fmt.Sprintf("CAST(source.%s AS TIMESTAMP)", incrementalKey)
	}
	insertValues = append(insertValues, validFromExpr, "TIMESTAMP('9999-12-31')", "TRUE")

	pkList := strings.Join(primaryKeys, ", ")
	for i, pk := range primaryKeys {
		primaryKeys[i] = fmt.Sprintf("target.%[1]s = source.%[1]s", pk)
	}
	onCondition := strings.Join(primaryKeys, " AND ")
	onCondition += " AND target._is_current AND source._is_current"

	tbl := fmt.Sprintf("`%s`", asset.Name)
	whereCondition := strings.Join(compareCondsS1T1, " OR ")
	whereCondition = "(" + whereCondition + ")" + " AND t1._is_current"
	queryStr := fmt.Sprintf(
		`
MERGE INTO %s AS target
USING (
  WITH s1 AS (
    %s
  )
  SELECT *, TRUE AS _is_current
  FROM   s1
  UNION ALL
  SELECT s1.*, FALSE AS _is_current
  FROM   s1
  JOIN   %s AS t1 USING (%s)
  WHERE  %s
) AS source
ON  %s

WHEN MATCHED AND (
    %s
) THEN
  UPDATE SET
    target._valid_until = %s,
    target._is_current  = FALSE

WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN
  UPDATE SET 
    target._valid_until = CURRENT_TIMESTAMP(),
    target._is_current  = FALSE


WHEN NOT MATCHED BY TARGET THEN
  INSERT (%s)
  VALUES (%s);`,
		tbl,
		strings.TrimSpace(query),
		tbl,
		pkList,
		whereCondition,
		onCondition,
		strings.Join(compareConds, " OR "),
		validUntilUpdateExpr,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
	)

	return strings.TrimSpace(queryStr), nil
}

func buildSCD2ByTimefullRefresh(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2 strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}
	tbl := fmt.Sprintf("`%s`", asset.Name)
	cluster := strings.Join(primaryKeys, ", ")

	// Build partition clause - use user-specified partition or default to DATE(_valid_from)
	var partitionClause string
	if asset.Materialization.PartitionBy != "" {
		partitionClause = "PARTITION BY " + asset.Materialization.PartitionBy
	} else {
		partitionClause = "PARTITION BY DATE(_valid_from)"
	}

	// Build cluster clause - use user-specified cluster or default to _is_current + primary keys
	var clusterClause string
	if len(asset.Materialization.ClusterBy) > 0 {
		clusterClause = "CLUSTER BY " + strings.Join(asset.Materialization.ClusterBy, ", ")
	} else {
		clusterClause = "CLUSTER BY _is_current, " + cluster
	}

	optionsClause, err := buildTableOptions(asset, assetIsPartitioned(asset))
	if err != nil {
		return "", err
	}
	if optionsClause != "" {
		optionsClause = "\n" + optionsClause
	}

	stmt := fmt.Sprintf(
		`CREATE OR REPLACE TABLE %s
%s
%s%s AS
SELECT
  CAST (%s AS TIMESTAMP) AS _valid_from,
  src.*,
  TIMESTAMP('9999-12-31') AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src;`,
		tbl,
		partitionClause,
		clusterClause,
		optionsClause,
		asset.Materialization.IncrementalKey,
		strings.TrimSpace(query),
	)

	grantsClause, err := buildGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	return appendGrantStatements(strings.TrimSpace(stmt), grantsClause), nil
}

func buildSCD2ByColumnfullRefresh(asset *pipeline.Asset, query string) (string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}
	tbl := fmt.Sprintf("`%s`", asset.Name)
	cluster := strings.Join(primaryKeys, ", ")

	// Build partition clause - use user-specified partition or default to DATE(_valid_from)
	var partitionClause string
	if asset.Materialization.PartitionBy != "" {
		partitionClause = "PARTITION BY " + asset.Materialization.PartitionBy
	} else {
		partitionClause = "PARTITION BY DATE(_valid_from)"
	}

	// Build cluster clause - use user-specified cluster or default to _is_current + primary keys
	var clusterClause string
	if len(asset.Materialization.ClusterBy) > 0 {
		clusterClause = "CLUSTER BY " + strings.Join(asset.Materialization.ClusterBy, ", ")
	} else {
		clusterClause = "CLUSTER BY _is_current, " + cluster
	}

	optionsClause, err := buildTableOptions(asset, assetIsPartitioned(asset))
	if err != nil {
		return "", err
	}
	if optionsClause != "" {
		optionsClause = "\n" + optionsClause
	}

	validFromExpr := "CURRENT_TIMESTAMP()"
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = fmt.Sprintf("CAST (%s AS TIMESTAMP)", asset.Materialization.IncrementalKey)
	}

	stmt := fmt.Sprintf(
		`CREATE OR REPLACE TABLE %s
%s
%s%s AS
SELECT
  %s AS _valid_from,
  src.*,
  TIMESTAMP('9999-12-31') AS _valid_until,
  TRUE                    AS _is_current
FROM (
%s
) AS src;`,
		tbl,
		partitionClause,
		clusterClause,
		optionsClause,
		validFromExpr,
		strings.TrimSpace(query),
	)

	grantsClause, err := buildGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	return appendGrantStatements(strings.TrimSpace(stmt), grantsClause), nil
}

// AddColumnsSQL adds all the new columns in one ALTER, as ingestr does: BigQuery allows few metadata updates
// per table at a time.
func (d *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "bigquery")
		if err != nil {
			return nil, err
		}
		clauses[i] = fmt.Sprintf("ADD COLUMN IF NOT EXISTS %s %s", name, col.Type)
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", asset.Name, strings.Join(clauses, ", "))}, nil
}

// DropNotNullSQL drops NOT NULL from all the columns in one ALTER; BigQuery doesn't mix it with ADD COLUMN.
func (d *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "bigquery")
		if err != nil {
			return nil, err
		}
		clauses[i] = "ALTER COLUMN " + name + " DROP NOT NULL"
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", asset.Name, strings.Join(clauses, ", "))}, nil
}

// bigQueryWidens are the type changes ALTER COLUMN SET DATA TYPE makes, besides a longer or more precise type of the
// same kind (STRING(10) to STRING, NUMERIC(10, 2) to NUMERIC(20, 4)).
var bigQueryWidens = map[sqlengine.DType][]sqlengine.DType{
	sqlengine.DT_BIGINT:  {sqlengine.DT_DECIMAL, sqlengine.DT_BIGDECIMAL, sqlengine.DT_DOUBLE},
	sqlengine.DT_DECIMAL: {sqlengine.DT_BIGDECIMAL, sqlengine.DT_DOUBLE},
}

// bigQueryWidensType reports whether BigQuery can ALTER a column from one type to the other. An array's element can
// only get a larger length or precision.
func bigQueryWidensType(from, to *sqlengine.Expr) bool {
	if from == nil || to == nil {
		return false
	}
	if from.DTypeOf() == sqlengine.DT_ARRAY && to.DTypeOf() == sqlengine.DT_ARRAY {
		a, b := from.Expressions(), to.Expressions()
		return len(a) == 1 && len(b) == 1 && a[0].DTypeOf() == b[0].DTypeOf()
	}
	return from.DTypeOf() == to.DTypeOf() || slices.Contains(bigQueryWidens[from.DTypeOf()], to.DTypeOf())
}

// WidenColumnsSQL widens all the columns in one ALTER, as AddColumnsSQL adds them. BigQuery changes a column's type
// only to a wider number or a larger length or precision; any other change fails here.
func (d *Client) WidenColumnsSQL(asset *pipeline.Asset, changes []byname.TypeChange) ([]string, error) {
	clauses := make([]string, len(changes))
	for i, ch := range changes {
		if !bigQueryWidensType(byname.ParseColumnType(ch.From, "bigquery"), byname.ParseColumnType(ch.To, "bigquery")) {
			return nil, fmt.Errorf("BigQuery can't change the column %s from %s to %s: it only widens INT64 and NUMERIC to a wider number and makes a length or precision larger, and can't change an array's element type. Convert it in the query: %s, or run a full refresh",
				ch.Column, ch.From, ch.To, byname.ConvertHint(ch.Column, ch.From, "bigquery"))
		}
		name, err := byname.QuoteColumn(ch.Column, "bigquery")
		if err != nil {
			return nil, err
		}
		clauses[i] = fmt.Sprintf("ALTER COLUMN %s SET DATA TYPE %s", name, ch.To)
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", asset.Name, strings.Join(clauses, ", "))}, nil
}
