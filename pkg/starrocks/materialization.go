package starrocks

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

const (
	starRocksTableModelDuplicateKey = "duplicate_key"
	starRocksTableModelUniqueKey    = "unique_key"
	starRocksTableModelPrimaryKey   = "primary_key"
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
		pipeline.MaterializationStrategySCD2ByColumn:   errorMaterializer,
		pipeline.MaterializationStrategySCD2ByTime:     errorMaterializer,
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
	return fmt.Sprintf(
		"DROP VIEW IF EXISTS %s;\nCREATE VIEW %s AS\n%s;",
		quoteIdentifier(asset.Name),
		quoteIdentifier(asset.Name),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
	), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return fmt.Sprintf(
		"INSERT INTO %s%s %s;",
		quoteIdentifier(asset.Name),
		typedTableInsertColumns(asset),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
	), nil
}

func buildIncrementalQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(asset, "StarRocks"); err != nil {
		return "", err
	}

	if asset.Materialization.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", pipeline.MaterializationStrategyDeleteInsert)
	}

	trimmedQuery := strings.TrimSuffix(strings.TrimSpace(query), ";")
	runID := temporaryTableRunID()
	newRowsTable := temporaryTableName(asset.Name, runID, "new")
	replacementTable := temporaryTableName(asset.Name, runID, "replacement")
	incrementalKey := quoteColumnName(asset.Materialization.IncrementalKey)
	targetAlias := quoteColumnName("target")
	newRowsAlias := quoteColumnName("new_rows")

	// A table created from typed columns puts its key columns first, so its
	// order can differ from the query's. For such a table, the insert names the
	// declared columns and reads the target's by name. The staged rows keep the
	// query's own column names, which may differ from the declared ones, so they
	// are read by position: the query returns the declared columns in order.
	insertColumns := typedTableInsertColumns(asset)
	targetColumns := targetAlias + ".*"
	if createsTypedTable(asset) {
		quoted := quoteColumnNames(asset.ColumnNames())
		qualified := make([]string, 0, len(quoted))
		for _, column := range quoted {
			qualified = append(qualified, targetAlias+"."+column)
		}
		targetColumns = strings.Join(qualified, ", ")
	}

	queries := []string{
		"DROP TABLE IF EXISTS " + quoteIdentifier(newRowsTable),
		fmt.Sprintf(`CREATE TABLE %s
PROPERTIES ("replication_num" = "1")
AS
%s`, quoteIdentifier(newRowsTable), trimmedQuery),
		"DROP TABLE IF EXISTS " + quoteIdentifier(replacementTable),
		// The replacement copies the target's definition, so the swap keeps its
		// key model, partitioning, distribution and properties.
		createTableLikeQuery(replacementTable, asset.Name),
		// StarRocks rejects a correlated NOT EXISTS whose predicate is not a plain
		// equality, so the rows to keep come from a null-safe anti join.
		fmt.Sprintf(
			`INSERT INTO %s%s
SELECT %s
FROM %s AS %s
LEFT ANTI JOIN %s AS %s
  ON %s.%s <=> %s.%s
UNION ALL
SELECT * FROM %s`,
			quoteIdentifier(replacementTable),
			insertColumns,
			targetColumns,
			quoteIdentifier(asset.Name),
			targetAlias,
			quoteIdentifier(newRowsTable),
			newRowsAlias,
			targetAlias,
			incrementalKey,
			newRowsAlias,
			incrementalKey,
			quoteIdentifier(newRowsTable),
		),
		replaceTableQuery(asset.Name, replacementTable),
		"DROP TABLE IF EXISTS " + quoteIdentifier(newRowsTable),
	}

	return strings.Join(queries, ";\n") + ";", nil
}

// buildTruncateInsertQuery replaces the table's rows with INSERT OVERWRITE,
// which StarRocks runs atomically and which keeps the table's definition. A
// missing table is created by the first run, which uses create+replace. When
// that creates the table from typed columns, the insert names them, because
// such a table puts its key columns first.
func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	return fmt.Sprintf(
		"INSERT OVERWRITE %s%s %s;",
		quoteIdentifier(asset.Name),
		typedTableInsertColumns(asset),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
	), nil
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	trimmedQuery := strings.TrimSuffix(strings.TrimSpace(query), ";")
	if createsTypedTable(asset) {
		createTable, err := buildCreateTableStatement(asset, false)
		if err != nil {
			return "", err
		}

		return fmt.Sprintf(
			`DROP TABLE IF EXISTS %s;
%s;
INSERT INTO %s (%s)
%s;`,
			quoteIdentifier(asset.Name),
			createTable,
			quoteIdentifier(asset.Name),
			strings.Join(quoteColumnNames(asset.ColumnNames()), ", "),
			trimmedQuery,
		), nil
	}

	layout, err := buildQueryTableLayout(asset)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf(
		`DROP TABLE IF EXISTS %s;
CREATE TABLE %s
%sAS
%s;`,
		quoteIdentifier(asset.Name),
		quoteIdentifier(asset.Name),
		layout,
		trimmedQuery,
	), nil
}

// buildMergeQuery upserts into a StarRocks PRIMARY KEY table. StarRocks has no
// MERGE INTO statement; instead its primary-key model replaces rows whose key
// matches an incoming row and inserts the rest, so a plain INSERT is the
// idiomatic merge. The target table is created if missing so first runs work.
func buildMergeQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := validateMergeAsset(asset); err != nil {
		return "", err
	}

	for _, col := range ansisql.GetColumnsWithMergeLogic(asset) {
		if col.MergeSQL != "" {
			return "", fmt.Errorf(
				"StarRocks merge uses primary-key upsert and does not support per-column merge expressions (column %q); encode the logic in the asset query instead",
				col.Name,
			)
		}
	}

	createTable, err := buildCreateTableStatement(asset, true)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf(
		`%s;
INSERT INTO %s (%s)
%s;`,
		createTable,
		quoteIdentifier(asset.Name),
		strings.Join(quoteColumnNames(asset.ColumnNames()), ", "),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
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

	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	// StarRocks rejects BETWEEN in a DELETE on duplicate key tables, but accepts
	// the same range as two comparisons.
	incrementalKey := quoteColumnName(asset.Materialization.IncrementalKey)
	queries := []string{
		fmt.Sprintf(
			"DELETE FROM %s WHERE %s >= '%s' AND %s <= '%s'",
			quoteIdentifier(asset.Name),
			incrementalKey,
			startVar,
			incrementalKey,
			endVar,
		),
		fmt.Sprintf(
			"INSERT INTO %s%s %s",
			quoteIdentifier(asset.Name),
			typedTableInsertColumns(asset),
			strings.TrimSuffix(strings.TrimSpace(query), ";"),
		),
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildDDLQuery(asset *pipeline.Asset, _ string) (string, error) {
	statement, err := buildCreateTableStatement(asset, true)
	if err != nil {
		return "", err
	}

	return statement + ";", nil
}

// createsTypedTable reports whether create+replace creates the table from the
// declared columns, with its key columns first, rather than from the query.
// Only then do the table's columns match the declared ones.
func createsTypedTable(asset *pipeline.Asset) bool {
	return len(asset.Columns) > 0 && requiresTypedCreateTable(asset)
}

// typedTableInsertColumns returns the column list, with a leading space, that
// an insert into the asset's table names. A table created from typed columns
// puts its key columns first, so its order can differ from the declared order
// the query returns; naming the declared columns maps each one to its own
// table column. A table created from the query needs no list, so it is empty.
func typedTableInsertColumns(asset *pipeline.Asset) string {
	if !createsTypedTable(asset) {
		return ""
	}
	return " (" + strings.Join(quoteColumnNames(asset.ColumnNames()), ", ") + ")"
}

func requiresTypedCreateTable(asset *pipeline.Asset) bool {
	return asset.Materialization.Strategy == pipeline.MaterializationStrategyMerge ||
		strings.TrimSpace(asset.StarRocks.TableModel) != "" ||
		len(asset.StarRocks.Keys) > 0 ||
		len(asset.Materialization.ClusterBy) > 0 ||
		strings.TrimSpace(asset.Materialization.PartitionBy) != "" ||
		asset.StarRocks.Buckets != 0 ||
		len(asset.StarRocks.OrderBy) > 0
}

func validateMergeAsset(asset *pipeline.Asset) error {
	if _, err := starRocksTableModel(asset); err != nil {
		return err
	}
	if len(asset.Columns) == 0 {
		return fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}
	if len(declaredKeyColumns(asset, starRocksTableModelPrimaryKey)) == 0 {
		return fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column, or `starrocks.keys`", asset.Materialization.Strategy)
	}
	return validateColumnDefinitions(asset, starRocksTableModelPrimaryKey)
}

func buildCreateTableStatement(asset *pipeline.Asset, ifNotExists bool) (string, error) {
	model, err := starRocksTableModel(asset)
	if err != nil {
		return "", err
	}
	if len(asset.Columns) == 0 {
		return "", errors.New("DDL strategy requires `columns` to be specified")
	}
	if err := validateColumnDefinitions(asset, model); err != nil {
		return "", err
	}

	keyColumns, err := starRocksKeyColumns(asset, model)
	if err != nil {
		return "", err
	}
	layout, err := buildTableLayout(asset, model, keyColumns)
	if err != nil {
		return "", err
	}

	keyColumnSet := columnSet(keyColumns)
	orderedColumns := starRocksColumnOrder(asset, keyColumns)
	columnDefs := make([]string, 0, len(orderedColumns))
	for _, col := range orderedColumns {
		columnDefs = append(columnDefs, starRocksColumnDefinition(col, model, keyColumnSet[col.Name]))
	}

	createPrefix := "CREATE TABLE "
	if ifNotExists {
		createPrefix += "IF NOT EXISTS "
	}

	return fmt.Sprintf(
		"%s%s (\n%s\n)\n%s",
		createPrefix,
		quoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
		strings.TrimSuffix(layout, "\n"),
	), nil
}

// buildQueryTableLayout returns the layout clauses of a table created from the
// asset query with CREATE TABLE ... AS SELECT, which takes the column types
// from the query. Only the clauses the asset sets are emitted, and StarRocks
// picks the rest.
func buildQueryTableLayout(asset *pipeline.Asset) (string, error) {
	model, err := starRocksTableModel(asset)
	if err != nil {
		return "", err
	}
	if model == starRocksTableModelUniqueKey {
		return "", fmt.Errorf("starrocks table_model %q requires typed `columns`: StarRocks cannot create unique key tables from a query", model)
	}

	keyColumns := declaredKeyColumns(asset, model)
	if len(keyColumns) == 0 && modelUsesPrimaryKeyColumns(model) {
		return "", fmt.Errorf("starrocks table_model %q requires `starrocks.keys` or at least one column with `primary_key: true`", model)
	}

	return buildTableLayout(asset, model, keyColumns)
}

// buildTableLayout renders the clauses that follow the column list of a
// CREATE TABLE statement: the key, partitioning, distribution, sort key and
// properties, each on its own line. The key clause is left out when keyColumns is empty.
func buildTableLayout(asset *pipeline.Asset, model string, keyColumns []string) (string, error) {
	if err := validateColumnNames("starrocks.keys", keyColumns); err != nil {
		return "", err
	}
	if err := validateColumnNames("cluster_by", asset.Materialization.ClusterBy); err != nil {
		return "", err
	}
	if err := validateColumnNames("starrocks.order_by", asset.StarRocks.OrderBy); err != nil {
		return "", err
	}
	if asset.StarRocks.Buckets < 0 {
		return "", errors.New("starrocks buckets must be greater than zero")
	}

	var layout strings.Builder
	if len(keyColumns) > 0 {
		fmt.Fprintf(&layout, "%s(%s)\n", starRocksKeyClause(model), strings.Join(quoteColumnNames(keyColumns), ", "))
	}
	if partitionBy := strings.TrimSpace(asset.Materialization.PartitionBy); partitionBy != "" {
		fmt.Fprintf(&layout, "PARTITION BY %s\n", starRocksPartitionExpression(partitionBy))
	}

	// The hash distribution comes from the materialization's `cluster_by`, the
	// same notion of how rows are laid out used on the other platforms, and
	// falls back to the key columns.
	distributedBy := asset.Materialization.ClusterBy
	if len(distributedBy) == 0 {
		distributedBy = keyColumns
	}
	buckets := ""
	if asset.StarRocks.Buckets > 0 {
		buckets = fmt.Sprintf(" BUCKETS %d", asset.StarRocks.Buckets)
	}
	switch {
	case len(distributedBy) > 0:
		fmt.Fprintf(&layout, "DISTRIBUTED BY HASH(%s)%s\n", strings.Join(quoteColumnNames(distributedBy), ", "), buckets)
	case buckets != "":
		fmt.Fprintf(&layout, "DISTRIBUTED BY RANDOM%s\n", buckets)
	}

	// The sort key defaults to the table key; `order_by` sets it separately,
	// e.g. to sort a primary key table that leads with an ID by time.
	if len(asset.StarRocks.OrderBy) > 0 {
		fmt.Fprintf(&layout, "ORDER BY(%s)\n", strings.Join(quoteColumnNames(asset.StarRocks.OrderBy), ", "))
	}

	fmt.Fprintf(&layout, "PROPERTIES (%s)\n", buildStarRocksProperties(asset))
	return layout.String(), nil
}

// starRocksPartitionExpression wraps column names in the parentheses StarRocks
// requires around them. Anything with parentheses of its own, such as
// date_trunc('day', ts) or RANGE(dt) (...), is emitted verbatim, because
// StarRocks rejects a function call wrapped in parentheses.
func starRocksPartitionExpression(partitionBy string) string {
	if strings.Contains(partitionBy, "(") {
		return partitionBy
	}
	return "(" + partitionBy + ")"
}

func validateColumnNames(field string, columns []string) error {
	for _, column := range columns {
		if strings.TrimSpace(column) == "" {
			return fmt.Errorf("starrocks %s columns cannot be empty", strings.TrimPrefix(field, "starrocks."))
		}
	}
	return nil
}

func starRocksKeyClause(model string) string {
	switch model {
	case starRocksTableModelUniqueKey:
		return "UNIQUE KEY"
	case starRocksTableModelPrimaryKey:
		return "PRIMARY KEY"
	default:
		return "DUPLICATE KEY"
	}
}

func starRocksTableModel(asset *pipeline.Asset) (string, error) {
	configured := normalizeStarRocksTableModel(asset.StarRocks.TableModel)
	if configured == "" {
		if asset.Materialization.Strategy == pipeline.MaterializationStrategyMerge {
			return starRocksTableModelPrimaryKey, nil
		}
		return starRocksTableModelDuplicateKey, nil
	}

	switch configured {
	case starRocksTableModelDuplicateKey, starRocksTableModelUniqueKey, starRocksTableModelPrimaryKey:
	default:
		return "", fmt.Errorf("unsupported StarRocks table_model %q: expected %q, %q or %q", asset.StarRocks.TableModel, starRocksTableModelDuplicateKey, starRocksTableModelUniqueKey, starRocksTableModelPrimaryKey)
	}

	if asset.Materialization.Strategy == pipeline.MaterializationStrategyMerge && configured != starRocksTableModelPrimaryKey {
		return "", fmt.Errorf("materialization strategy %s requires StarRocks table_model %q", pipeline.MaterializationStrategyMerge, starRocksTableModelPrimaryKey)
	}

	return configured, nil
}

func normalizeStarRocksTableModel(model string) string {
	normalized := strings.ToLower(strings.TrimSpace(model))
	normalized = strings.ReplaceAll(normalized, "-", "_")
	normalized = strings.ReplaceAll(normalized, " ", "_")
	switch normalized {
	case "duplicate":
		return starRocksTableModelDuplicateKey
	case "unique":
		return starRocksTableModelUniqueKey
	case "primary":
		return starRocksTableModelPrimaryKey
	default:
		return normalized
	}
}

// modelUsesPrimaryKeyColumns reports whether the model keys off the columns
// flagged with `primary_key: true` (unique and primary key models) rather than
// defaulting to the first column (duplicate key model).
func modelUsesPrimaryKeyColumns(model string) bool {
	return model == starRocksTableModelUniqueKey || model == starRocksTableModelPrimaryKey
}

func validateColumnDefinitions(asset *pipeline.Asset, model string) error {
	for _, col := range asset.Columns {
		if strings.TrimSpace(col.Name) == "" {
			return errors.New("starrocks table columns require a non-empty `name`")
		}
		if strings.TrimSpace(col.Type) == "" {
			return fmt.Errorf("starrocks table column %q requires the `type` field to be set", col.Name)
		}
	}

	if modelUsesPrimaryKeyColumns(model) && len(declaredKeyColumns(asset, model)) == 0 {
		return fmt.Errorf("starrocks table_model %q requires `starrocks.keys` or at least one column with `primary_key: true`", model)
	}

	declared := columnSet(asset.ColumnNames())
	for _, key := range asset.StarRocks.Keys {
		if !declared[key] {
			return fmt.Errorf("starrocks key column %q is not one of the asset's `columns`", key)
		}
	}
	for _, column := range asset.StarRocks.OrderBy {
		if !declared[column] {
			return fmt.Errorf("starrocks order_by column %q is not one of the asset's `columns`", column)
		}
	}

	return nil
}

// starRocksColumnOrder puts the key columns first, in key order, because
// StarRocks requires the key to be the leading columns of the table.
func starRocksColumnOrder(asset *pipeline.Asset, keyColumns []string) []pipeline.Column {
	byName := make(map[string]pipeline.Column, len(asset.Columns))
	for _, col := range asset.Columns {
		byName[col.Name] = col
	}

	ordered := make([]pipeline.Column, 0, len(asset.Columns))
	for _, key := range keyColumns {
		ordered = append(ordered, byName[key])
	}
	keySet := columnSet(keyColumns)
	for _, col := range asset.Columns {
		if !keySet[col.Name] {
			ordered = append(ordered, col)
		}
	}
	return ordered
}

// declaredKeyColumns returns the key columns the asset sets: `starrocks.keys`,
// or for unique and primary key models the columns marked `primary_key`.
func declaredKeyColumns(asset *pipeline.Asset, model string) []string {
	if len(asset.StarRocks.Keys) > 0 {
		return asset.StarRocks.Keys
	}
	if modelUsesPrimaryKeyColumns(model) {
		return asset.ColumnNamesWithPrimaryKey()
	}
	return nil
}

// starRocksKeyColumns returns the key of a table created from typed columns.
// A duplicate key table without `starrocks.keys` is keyed on the columns marked
// `primary_key: true`, in declaration order, or on its first column when none
// is marked. Bruin puts the key columns first in the table it creates, so they
// do not need to lead the declared columns.
func starRocksKeyColumns(asset *pipeline.Asset, model string) ([]string, error) {
	if keys := declaredKeyColumns(asset, model); len(keys) > 0 {
		return keys, nil
	}
	if modelUsesPrimaryKeyColumns(model) {
		return nil, fmt.Errorf("starrocks table_model %q requires `starrocks.keys` or at least one column with `primary_key: true`", model)
	}
	if keys := asset.ColumnNamesWithPrimaryKey(); len(keys) > 0 {
		return keys, nil
	}
	if len(asset.Columns) == 0 {
		return nil, errors.New("DDL strategy requires `columns` to be specified")
	}
	return []string{asset.Columns[0].Name}, nil
}

func starRocksColumnDefinition(col pipeline.Column, model string, isKeyColumn bool) string {
	columnType := col.Type
	if isKeyColumn && strings.EqualFold(strings.TrimSpace(columnType), "STRING") {
		columnType = "VARCHAR(65533)"
	}

	definition := fmt.Sprintf("%s %s", quoteColumnName(col.Name), columnType)
	if isKeyColumn && modelUsesPrimaryKeyColumns(model) {
		definition += " NOT NULL"
	} else if col.Nullable.Value != nil && !*col.Nullable.Value {
		definition += " NOT NULL"
	}

	if col.Description != "" {
		comment := strings.ReplaceAll(col.Description, `'`, `''`)
		definition += fmt.Sprintf(" COMMENT '%s'", comment)
	}

	return definition
}

func buildStarRocksProperties(asset *pipeline.Asset) string {
	properties := map[string]string{
		"replication_num": "1",
	}
	for key, value := range asset.StarRocks.Properties {
		properties[key] = value
	}

	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	clauses := make([]string, 0, len(keys))
	for _, key := range keys {
		clauses = append(clauses, fmt.Sprintf("\"%s\" = \"%s\"", escapeStarRocksProperty(key), escapeStarRocksProperty(properties[key])))
	}
	return strings.Join(clauses, ", ")
}

func escapeStarRocksProperty(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func columnSet(columns []string) map[string]bool {
	set := make(map[string]bool, len(columns))
	for _, column := range columns {
		set[column] = true
	}
	return set
}

func quoteColumnNames(names []string) []string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, quoteColumnName(name))
	}
	return quoted
}

func quoteIdentifier(identifier string) string {
	parts := strings.Split(identifier, ".")
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		quoted = append(quoted, quoteColumnName(part))
	}

	return strings.Join(quoted, ".")
}

func quoteColumnName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// replaceTableQuery atomically swaps the target with a staged replacement.
// StarRocks exposes this via `ALTER TABLE ... SWAP WITH ...` (unlike Doris,
// which uses `REPLACE WITH TABLE ... PROPERTIES('swap'='false')`). SWAP WITH is a
// bidirectional exchange, so after the swap the replacement table holds the old
// target data — drop it to avoid leaking a table on every run.
func replaceTableQuery(targetTable, replacementTable string) string {
	return fmt.Sprintf(
		"ALTER TABLE %s SWAP WITH %s;\nDROP TABLE IF EXISTS %s",
		quoteIdentifier(targetTable),
		quoteColumnName(lastIdentifierPart(replacementTable)),
		quoteIdentifier(replacementTable),
	)
}

func createTableLikeQuery(targetTable, sourceTable string) string {
	return fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s LIKE %s",
		quoteIdentifier(targetTable),
		quoteIdentifier(sourceTable),
	)
}

func renameTableQuery(sourceTable, targetTable string) string {
	return fmt.Sprintf(
		"ALTER TABLE %s RENAME %s",
		quoteIdentifier(sourceTable),
		quoteColumnName(lastIdentifierPart(targetTable)),
	)
}

func lastIdentifierPart(identifier string) string {
	parts := strings.Split(identifier, ".")
	for i := len(parts) - 1; i >= 0; i-- {
		part := strings.TrimSpace(parts[i])
		if part != "" {
			return part
		}
	}
	return identifier
}

func temporaryTableRunID() string {
	if flag.Lookup("test.v") != nil {
		return "abcefghi"
	}

	var bytes [4]byte
	if _, err := rand.Read(bytes[:]); err == nil {
		return hex.EncodeToString(bytes[:])
	}

	return fmt.Sprintf("%x", time.Now().UnixNano())
}

func temporaryTableName(assetName, runID, suffix string) string {
	parts := strings.Split(assetName, ".")
	tableName := "asset"
	if len(parts) > 0 && strings.TrimSpace(parts[len(parts)-1]) != "" {
		tableName = parts[len(parts)-1]
	}

	var sanitized strings.Builder
	for _, r := range tableName {
		switch {
		case r >= 'a' && r <= 'z':
			sanitized.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			sanitized.WriteRune(r)
		case r >= '0' && r <= '9':
			sanitized.WriteRune(r)
		default:
			sanitized.WriteRune('_')
		}
	}

	base := strings.Trim(sanitized.String(), "_")
	if base == "" {
		base = "asset"
	}

	prefix := "__bruin_tmp_"
	maxBaseLength := 64 - len(prefix) - len(runID) - len(suffix) - 2
	if len(base) > maxBaseLength {
		base = base[:maxBaseLength]
	}

	parts[len(parts)-1] = prefix + base + "_" + runID + "_" + suffix
	return strings.Join(parts, ".")
}
