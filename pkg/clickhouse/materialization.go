package clickhouse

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

type (
	MaterializerFunc        func(task *pipeline.Asset, query string) ([]string, error)
	AssetMaterializationMap map[pipeline.MaterializationType]map[pipeline.MaterializationStrategy]MaterializerFunc
)

var matMap = AssetMaterializationMap{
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
		pipeline.MaterializationStrategyTruncateInsert: buildTruncateInsertQuery,
		pipeline.MaterializationStrategyMerge:          buildMergeQuery,
		pipeline.MaterializationStrategyTimeInterval:   buildTimeIntervalQuery,
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
		pipeline.MaterializationStrategySCD2ByTime:     buildSCD2ByTimeQuery,
		pipeline.MaterializationStrategySCD2ByColumn:   buildSCD2ByColumnQuery,
	},
}

func errorMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	return nil, fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

func viewMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	return []string{fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query)}, nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) ([]string, error) {
	insert, err := byname.InsertInto(asset, query)
	if err != nil {
		return nil, err
	}
	return []string{insert}, nil
}

func buildIncrementalQuery(task *pipeline.Asset, query string) ([]string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(task, "ClickHouse"); err != nil {
		return nil, err
	}

	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return nil, fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	if len(task.Columns) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", strategy)
	}

	primaryKeys := task.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) != 1 {
		return nil, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at EXACTLY one column", strategy)
	}

	// Extract database name from task.Name to ensure temp table is created in the correct database
	assetNameParts := strings.Split(task.Name, ".")
	var tempTableName string
	if len(assetNameParts) == 2 {
		databaseName := assetNameParts[0]
		tempTableName = databaseName + ".__bruin_tmp_" + helpers.PrefixGenerator()
	} else {
		// Fallback for tables without explicit database
		tempTableName = "__bruin_tmp_" + helpers.PrefixGenerator()
	}

	insert, err := byname.InsertIntoWithSettings(task, "insert_deduplicate = 0", "SELECT * FROM "+tempTableName)
	if err != nil {
		return nil, err
	}
	queries := []string{
		fmt.Sprintf(
			"CREATE TABLE %s ENGINE = MergeTree() PRIMARY KEY %s AS %s",
			tempTableName,
			task.ColumnNamesWithPrimaryKey()[0],
			query,
		),
		fmt.Sprintf("DELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
		// An identical rerun must replace rows deleted above instead of being
		// discarded by ClickHouse's block-level insert deduplication.
		insert,
		"DROP TABLE IF EXISTS " + tempTableName,
	}

	return queries, nil
}

// buildMergeQuery implements the `merge` materialization strategy for ClickHouse.
//
// ClickHouse has no `MERGE INTO` statement, so the upsert is performed with a
// delete+insert pattern keyed on the asset's primary key column(s): the query
// result is staged in a temporary table, rows in the target whose primary key
// appears in the staged rows are deleted, and the staged rows are then
// inserted. This preserves the semantics of `merge` (existing rows are
// replaced, new rows are added, untouched rows remain) while staying within
// ClickHouse's SQL surface: a lightweight DELETE cannot reference other tables
// in its WHERE clause, so the match is expressed as an IN subquery against the
// temp table. The INSERT disables insert deduplication because ClickHouse's
// block-level dedup would otherwise silently drop the insert on a rerun after
// the matching rows were deleted (see issue #2396). The optional
// `incremental_predicate` is appended to the delete condition to scope which
// target rows are considered for replacement; it must reference the target
// table's columns unqualified, since ClickHouse DELETE has no table aliases.
func buildMergeQuery(task *pipeline.Asset, query string) ([]string, error) {
	if len(task.Columns) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", task.Materialization.Strategy)
	}

	primaryKeys := task.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", task.Materialization.Strategy)
	}

	// Extract database name from task.Name to ensure temp table is created in the correct database
	assetNameParts := strings.Split(task.Name, ".")
	var tempTableName string
	if len(assetNameParts) == 2 {
		databaseName := assetNameParts[0]
		tempTableName = databaseName + ".__bruin_tmp_" + helpers.PrefixGenerator()
	} else {
		// Fallback for tables without explicit database
		tempTableName = "__bruin_tmp_" + helpers.PrefixGenerator()
	}

	keys := strings.Join(primaryKeys, ", ")
	deleteCondition, hasNullableKey := mergeDeleteCondition(task, tempTableName)
	stagingSettings := ""
	if hasNullableKey {
		// Without it MergeTree rejects a staging key the query returns as Nullable.
		stagingSettings = " SETTINGS allow_nullable_key = 1"
	}

	if pred := strings.TrimSpace(task.Materialization.IncrementalPredicate); pred != "" {
		deleteCondition += " AND (" + pred + ")"
	}

	// Validate that ClickHouse can plan an insert from the staged schema before
	// deleting target rows. LIMIT 0 performs no write and avoids deduplication.
	probe, err := byname.InsertInto(task, fmt.Sprintf("SELECT * FROM %s LIMIT 0", tempTableName))
	if err != nil {
		return nil, err
	}
	insert, err := byname.InsertIntoWithSettings(task, "insert_deduplicate = 0", "SELECT * FROM "+tempTableName)
	if err != nil {
		return nil, err
	}
	queries := []string{
		fmt.Sprintf("CREATE TABLE %s ENGINE = MergeTree() PRIMARY KEY (%s)%s AS %s", tempTableName, keys, stagingSettings, query),
		probe,
	}
	if hasNullableKey {
		queries = append(queries, mergeNullKeyCheck(task, tempTableName))
	}

	return append(
		queries,
		fmt.Sprintf("DELETE FROM %s WHERE %s", task.Name, deleteCondition),
		insert,
		"DROP TABLE IF EXISTS "+tempTableName,
	), nil
}

// mergeDeleteCondition matches target rows whose key is staged, and reports
// whether any key may be NULL. Those need their own branch: IN never matches NULL.
func mergeDeleteCondition(task *pipeline.Asset, stagingTable string) (string, bool) {
	var keys, nullSafeKeys, nullChecks []string
	for i := range task.Columns {
		col := &task.Columns[i]
		if !col.PrimaryKey {
			continue
		}
		keys = append(keys, col.Name)
		if !col.Nullable.Bool() {
			nullSafeKeys = append(nullSafeKeys, col.Name)
			continue
		}
		// [] for NULL, [value] otherwise. Plain [key] fails if only the target has NULLs.
		nullSafeKeys = append(nullSafeKeys, fmt.Sprintf("arrayFilter(x -> x IS NOT NULL, [%s])", col.Name))
		nullChecks = append(nullChecks, col.Name+" IS NULL")
	}

	in := func(columns []string) string {
		list := strings.Join(columns, ", ")
		left := list
		if len(columns) > 1 {
			left = "(" + list + ")"
		}
		return fmt.Sprintf("%s IN (SELECT %s FROM %s", left, list, stagingTable)
	}

	condition := in(keys) + ")"
	if len(nullChecks) == 0 {
		return condition, false
	}

	hasNull := strings.Join(nullChecks, " OR ")
	return fmt.Sprintf("(%s OR ((%s) AND %s WHERE %s)))", condition, hasNull, in(nullSafeKeys), hasNull), true
}

// mergeNullKeyCheck fails the merge when a staged key is NULL but its target column
// cannot store NULL: the row would be inserted again on every run.
func mergeNullKeyCheck(task *pipeline.Asset, stagingTable string) string {
	escape := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	var checks []string
	for i := range task.Columns {
		col := &task.Columns[i]
		if !col.PrimaryKey {
			continue
		}
		condition := fmt.Sprintf("countIf(%s IS NULL) > 0", col.Name)
		reason := "it is declared nullable: false"
		if col.Nullable.Bool() {
			// any() returns one row with the column's type even from an empty table.
			condition += fmt.Sprintf(" AND (SELECT isNullable(any(%s)) FROM (SELECT %s FROM %s LIMIT 0)) = 0", col.Name, col.Name, task.Name)
			reason = "the column is not Nullable in " + task.Name
		}
		message := fmt.Sprintf("merge key %s is NULL in the query result, but %s", col.Name, reason)
		checks = append(checks, fmt.Sprintf("throwIf(%s, '%s')", condition, escape.Replace(message)))
	}

	// A user profile can turn these on. any() on no rows would then always be
	// Nullable, or return no row at all, and the check would never fail.
	return fmt.Sprintf("SELECT %s FROM %s SETTINGS aggregate_functions_null_for_empty = 0, empty_result_for_aggregation_by_empty_set = 0", strings.Join(checks, ", "), stagingTable)
}

func buildTruncateInsertQuery(task *pipeline.Asset, query string) ([]string, error) {
	// ClickHouse doesn't support transactions, so we return individual statements
	insert, err := byname.InsertInto(task, strings.TrimSuffix(query, ";"))
	if err != nil {
		return nil, err
	}
	return []string{"TRUNCATE TABLE " + task.Name, insert}, nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) ([]string, error) {
	clauses, err := createReplaceTableClauses(task)
	if err != nil {
		return nil, err
	}

	query = strings.TrimSuffix(query, ";")
	if declarations := tableDeclarations(task); len(declarations) > 0 {
		if isReplicatedMergeTree(task.ClickHouse.Engine) && strings.Contains(task.ClickHouse.Engine, "{table}") {
			return nil, errors.New("ClickHouse table replacement with indexes or projections cannot use a Replicated*MergeTree path containing {table}; use a {uuid} path or configure the connection's cluster")
		}
		stage := "__bruin_tmp_" + helpers.PrefixGenerator() + "_replacement"
		if database, _, qualified := strings.Cut(task.Name, "."); qualified {
			stage = database + "." + stage
		}
		// Build and load the replacement before publishing it. A declaration-only
		// column list prevents ClickHouse from inferring the SELECT's schema.
		return []string{
			fmt.Sprintf("CREATE TABLE %s %s EMPTY AS %s", stage, strings.Join(clauses, " "), query),
			addTableDeclarations(stage, "", declarations),
			fmt.Sprintf("INSERT INTO %s %s", stage, query),
			fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s AS %s", task.Name, stage),
			fmt.Sprintf("EXCHANGE TABLES %s AND %s", task.Name, stage),
			"DROP TABLE IF EXISTS " + stage,
		}, nil
	}

	return []string{
		fmt.Sprintf(
			"CREATE OR REPLACE TABLE %s %s AS %s",
			task.Name,
			strings.Join(clauses, " "),
			query,
		),
	}, nil
}

const (
	clickHouseSCD2Now = "now64(6, 'UTC')"
	// This sentinel fits DateTime64 on ClickHouse versions predating the
	// extended date range and keeps validity columns at microsecond precision.
	clickHouseSCD2Max = "toDateTime64('2299-12-31 23:59:59', 6, 'UTC')"
)

func clickHouseIncrementalKeyType(asset *pipeline.Asset) (string, error) {
	key := asset.Materialization.IncrementalKey
	if key == "" {
		return "", nil
	}
	column := asset.GetColumnWithName(key)
	if column == nil {
		return "", fmt.Errorf("incremental_key column %s not found", key)
	}
	columnType := strings.ToLower(strings.TrimSpace(column.Type))
	if strings.HasPrefix(columnType, "nullable(") && strings.HasSuffix(columnType, ")") {
		return "", fmt.Errorf("incremental_key must be non-nullable in %s strategy", asset.Materialization.Strategy)
	}
	if strings.Contains(columnType, "timestamp") || columnType == "date" || columnType == "date32" ||
		columnType == "datetime" || strings.HasPrefix(columnType, "datetime(") ||
		columnType == "datetime64" || strings.HasPrefix(columnType, "datetime64(") {
		return column.Type, nil
	}
	return "", fmt.Errorf("incremental_key must be TIMESTAMP or DATE (DateTime, DateTime64, Date or Date32) in %s strategy", asset.Materialization.Strategy)
}

// scd2SourceQuery gives first runs, incremental runs and full refreshes the
// same validity columns and validates the declared source schema.
func scd2SourceQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByTime && asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2_by_time strategy")
	}
	incrementalKeyType, err := clickHouseIncrementalKeyType(asset)
	if err != nil {
		return "", err
	}
	for _, column := range asset.Columns {
		switch strings.ToLower(unquoteKey(column.Name)) {
		case "_valid_from", "_valid_until", "_is_current":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", column.Name)
		}
	}
	written, err := byname.WriteColumns(asset, byname.SCD2Columns...) // with schema evolution on, the query's columns
	if err != nil {
		return "", err
	}
	columns := make([]string, 0, len(written)+3)
	for _, name := range written {
		columns = append(columns, "src."+name)
	}
	if len(asset.ColumnNamesWithPrimaryKey()) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}
	validFrom := clickHouseSCD2Now
	if incrementalKeyType != "" {
		validFrom = fmt.Sprintf("toDateTime64(src.%s, 6, 'UTC')", asset.Materialization.IncrementalKey)
	}
	columns = append(columns, validFrom+" AS _valid_from", clickHouseSCD2Max+" AS _valid_until", "TRUE AS _is_current")
	return "SELECT " + strings.Join(columns, ", ") + "\nFROM (" + strings.TrimSuffix(strings.TrimSpace(query), ";") + "\n) AS src", nil
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildSCD2Query(asset, query)
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildSCD2Query(asset, query)
}

func buildSCD2ByTimeFullRefreshQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildSCD2FullRefreshQuery(asset, query, "")
}

func buildSCD2ByColumnFullRefreshQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildSCD2FullRefreshQuery(asset, query, "")
}

func buildSCD2FullRefreshQuery(asset *pipeline.Asset, query, cluster string) ([]string, error) {
	source, err := scd2SourceQuery(asset, query)
	if err != nil {
		return nil, err
	}
	if cluster != "" {
		return buildClusterQuery(asset, source, pipeline.MaterializationStrategyCreateReplace, cluster, buildCreateReplaceQuery)
	}
	return buildCreateReplaceQuery(asset, source)
}

func buildSCD2Query(asset *pipeline.Asset, query string) ([]string, error) {
	source, err := scd2SourceQuery(asset, query)
	if err != nil {
		return nil, err
	}
	clauses, err := tableDefinitionClauses(asset)
	if err != nil {
		return nil, err
	}
	stage := "__bruin_tmp_" + helpers.PrefixGenerator()
	if database, _, qualified := strings.Cut(asset.Name, "."); qualified {
		stage = database + "." + stage
	}
	sourceTable, changesTable := stage+"_source", stage+"_changes"
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	keys := strings.Join(primaryKeys, ", ")
	deleteKeys := keys
	if len(primaryKeys) > 1 {
		deleteKeys = "(" + keys + ")"
	}
	joinConditions := make([]string, 0, len(primaryKeys))
	for _, key := range primaryKeys {
		joinConditions = append(joinConditions, "t."+key+" = s."+key)
	}
	joinCondition := strings.Join(joinConditions, " AND ")
	written, err := byname.WriteColumns(asset, byname.SCD2Columns...) // with schema evolution on, the query's columns
	if err != nil {
		return nil, err
	}
	columns := make([]string, 0, len(written)+3)
	targetColumns := make([]string, 0, len(written)+3)
	sourceColumns := make([]string, 0, len(written)+3)
	for _, name := range written {
		columns = append(columns, name)
		targetColumns = append(targetColumns, "t."+name)
		sourceColumns = append(sourceColumns, "s."+name)
	}
	changeConditions := make([]string, 0, len(asset.Columns))
	for _, column := range asset.Columns {
		if !column.PrimaryKey {
			changeConditions = append(changeConditions, fmt.Sprintf("(ifNull(t.%[1]s != s.%[1]s, FALSE) OR isNull(t.%[1]s) != isNull(s.%[1]s))", column.Name))
		}
	}
	changeCondition := "FALSE"
	if asset.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByTime {
		changeCondition = "s._valid_from > t._valid_from"
	} else if len(changeConditions) > 0 {
		changeCondition = strings.Join(changeConditions, " OR ")
	}
	columns = append(columns, "_valid_from", "_valid_until", "_is_current")
	allColumns := strings.Join(columns, ", ")
	// The current flag doubles as a join match marker: source rows are always
	// current, and unmatched rows are false or NULL depending on join_use_nulls.
	sourceMissing := "ifNull(s._is_current, FALSE) = FALSE"
	targetMissing := "ifNull(t._is_current, FALSE) = FALSE"
	targetColumns = append(targetColumns, "t._valid_from", "if("+sourceMissing+", "+clickHouseSCD2Now+", s._valid_from) AS _valid_until", "FALSE AS _is_current")
	sourceColumns = append(sourceColumns, "s._valid_from", "s._valid_until", "s._is_current")
	currentTarget := "(SELECT " + allColumns + " FROM " + asset.Name + " WHERE _is_current = TRUE)"
	changes := "SELECT " + strings.Join(targetColumns, ", ") + "\nFROM " + currentTarget + " AS t\n" +
		"LEFT JOIN " + sourceTable + " AS s ON " + joinCondition + "\n" +
		"WHERE " + sourceMissing + " OR (" + changeCondition + ")\nUNION ALL\n" +
		"SELECT " + strings.Join(sourceColumns, ", ") + "\nFROM " + sourceTable + " AS s\n" +
		"LEFT JOIN " + currentTarget + " AS t ON " + joinCondition + "\n" +
		"WHERE " + targetMissing + " OR (" + changeCondition + ")"
	// Materialize both sides of each replacement before deleting anything.
	// Already expired versions are never selected or rewritten.
	queries := []string{
		fmt.Sprintf("CREATE TABLE %s ENGINE = MergeTree() PRIMARY KEY (%s) AS %s", sourceTable, keys, source),
	}
	schemaTable := stage + "_schema"
	declarations := tableDeclarations(asset)
	if len(declarations) > 0 {
		// Copy a schema template so first-run creation includes declarations
		// without altering an existing target or its incremental staging tables.
		queries = append(
			queries,
			fmt.Sprintf("CREATE TABLE %s ENGINE = MergeTree() ORDER BY tuple() EMPTY AS SELECT * FROM %s", schemaTable, sourceTable),
			addTableDeclarations(schemaTable, "", declarations),
			fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s AS %s %s", asset.Name, schemaTable, strings.Join(clauses, " ")),
		)
	} else {
		queries = append(queries, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s %s EMPTY AS SELECT * FROM %s", asset.Name, strings.Join(clauses, " "), sourceTable))
	}
	queries = append(
		queries,
		fmt.Sprintf("CREATE TABLE %s ENGINE = MergeTree() PRIMARY KEY (%s) AS %s", changesTable, keys, changes),
		fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s LIMIT 0", asset.Name, allColumns, allColumns, changesTable),
		fmt.Sprintf("DELETE FROM %s WHERE _is_current = TRUE AND %s IN (SELECT %s FROM %s)", asset.Name, deleteKeys, keys, changesTable),
		// A rerun after DELETE must not lose replacement rows to block deduplication.
		fmt.Sprintf("INSERT INTO %s (%s) SETTINGS insert_deduplicate = 0 SELECT %s FROM %s", asset.Name, allColumns, allColumns, changesTable),
		"DROP TABLE IF EXISTS "+changesTable,
		"DROP TABLE IF EXISTS "+sourceTable,
	)
	if len(declarations) > 0 {
		queries = append(queries, "DROP TABLE IF EXISTS "+schemaTable)
	}
	return queries, nil
}

func createReplaceTableClauses(task *pipeline.Asset) ([]string, error) {
	if len(task.Columns) == 0 && len(task.ClickHouse.PrimaryKey) == 0 && len(sortingKey(task)) == 0 && task.ClickHouse.Engine == "" {
		return nil, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", task.Materialization.Strategy)
	}
	primaryKeys := tablePrimaryKey(task)
	if len(primaryKeys) == 0 && len(sortingKey(task)) == 0 && task.ClickHouse.Engine == "" {
		return nil, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", task.Materialization.Strategy)
	}
	return tableDefinitionClauses(task)
}

// tablePrimaryKey resolves the physical index independently of the column keys
// used to match rows by incremental strategies.
func tablePrimaryKey(asset *pipeline.Asset) []string {
	if len(asset.ClickHouse.PrimaryKey) > 0 {
		return asset.ClickHouse.PrimaryKey
	}
	return asset.ColumnNamesWithPrimaryKey()
}

func tableDeclarations(asset *pipeline.Asset) []string {
	declarations := make([]string, 0, len(asset.ClickHouse.Indexes)+len(asset.ClickHouse.Projections))
	for _, index := range asset.ClickHouse.Indexes {
		declaration := fmt.Sprintf("INDEX %s %s TYPE %s", index.Name, index.Expression, index.Type)
		if index.Granularity > 0 {
			declaration += fmt.Sprintf(" GRANULARITY %d", index.Granularity)
		}
		declarations = append(declarations, declaration)
	}
	for _, projection := range asset.ClickHouse.Projections {
		declarations = append(declarations, fmt.Sprintf("PROJECTION %s (%s)", projection.Name, projection.Select))
	}
	return declarations
}

func addTableDeclarations(table, clusterClause string, declarations []string) string {
	return fmt.Sprintf("ALTER TABLE %s%s ADD %s", table, clusterClause, strings.Join(declarations, ", ADD "))
}

// sortingKey resolves the target's ClickHouse sorting key. A ClickHouse
// ORDER BY determines physical row order the same way `materialization.cluster_by`
// does on the warehouses that support clustering, so cluster_by stands in when
// clickhouse.order_by is absent.
func sortingKey(asset *pipeline.Asset) []string {
	if len(asset.ClickHouse.OrderBy) > 0 {
		return asset.ClickHouse.OrderBy
	}
	return asset.Materialization.ClusterBy
}

// sortingKeyField names the field the sorting key came from, so errors point at
// what the asset actually declared.
func sortingKeyField(asset *pipeline.Asset) string {
	if len(asset.ClickHouse.OrderBy) > 0 {
		return "clickhouse.order_by"
	}
	return "materialization.cluster_by"
}

// tableDefinitionClauses is shared by the strategies that create the target
// table. Temporary staging tables use their own MergeTree definition.
func tableDefinitionClauses(asset *pipeline.Asset) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	options := asset.ClickHouse
	primaryKeys := tablePrimaryKey(asset)
	orderBy := sortingKey(asset)

	var clauses []string
	if options.Engine != "" {
		clauses = append(clauses, "ENGINE = "+options.Engine)
	} else if len(options.Settings) > 0 {
		// ClickHouse requires an explicit engine to apply table SETTINGS in
		// schema copies and to parse SETTINGS before EMPTY AS SELECT.
		clauses = append(clauses, "ENGINE = MergeTree()")
	}
	if asset.Materialization.PartitionBy != "" {
		clauses = append(clauses, "PARTITION BY ("+asset.Materialization.PartitionBy+")")
	}
	if len(primaryKeys) > 0 {
		clauses = append(clauses, "PRIMARY KEY ("+strings.Join(primaryKeys, ", ")+")")
	}
	if len(orderBy) > 0 {
		clauses = append(clauses, "ORDER BY ("+strings.Join(orderBy, ", ")+")")
	}
	if options.TTL != "" {
		clauses = append(clauses, "TTL "+options.TTL)
	}
	if len(options.Settings) > 0 {
		keys := make([]string, 0, len(options.Settings))
		for key := range options.Settings {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		settings := make([]string, 0, len(keys))
		for _, key := range keys {
			settings = append(settings, key+" = "+options.Settings[key])
		}
		clauses = append(clauses, "SETTINGS "+strings.Join(settings, ", "))
	}
	return clauses, nil
}

func unquoteKey(key string) string {
	key = strings.TrimSpace(key)
	if len(key) >= 2 && (key[0] == '`' || key[0] == '"') && key[len(key)-1] == key[0] {
		return key[1 : len(key)-1]
	}
	return key
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildTimeIntervalQueryForCluster(asset, query, "")
}

func buildTimeIntervalQueryForCluster(asset *pipeline.Asset, query, clusterClause string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity == "" {
		return nil, errors.New("time_granularity is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp && asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return nil, errors.New("time_granularity must be either 'date', or 'timestamp'")
	}

	startVar := "toDateTime64('{{ start_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}', 6)"
	endVar := "toDateTime64('{{ end_timestamp | date_format('%Y-%m-%d %H:%M:%S.%f') }}', 6)"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "'{{start_date}}'"
		endVar = "'{{end_date}}'"
	}

	predicate := fmt.Sprintf("%s BETWEEN %s AND %s", asset.Materialization.IncrementalKey, startVar, endVar)
	deleteQuery := fmt.Sprintf("DELETE FROM %s WHERE %s", asset.Name, predicate)
	if clusterClause != "" {
		deleteQuery = fmt.Sprintf("ALTER TABLE %s%s DELETE WHERE %s SETTINGS mutations_sync = 2", asset.Name, clusterClause, predicate)
	}
	insert, err := byname.InsertIntoWithSettings(asset, "insert_deduplicate = 0", query)
	if err != nil {
		return nil, err
	}
	return []string{deleteQuery, insert}, nil
}

func buildDDLQuery(asset *pipeline.Asset, query string) ([]string, error) {
	return buildDDLQueryForCluster(asset, "")
}

func buildDDLQueryForCluster(asset *pipeline.Asset, clusterClause string) ([]string, error) {
	columnDefs := make([]string, 0, len(asset.Columns))

	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())

		if col.Default != "" {
			def += " DEFAULT " + col.Default
		}
		if col.Description != "" {
			def += fmt.Sprintf(" COMMENT '%s'", col.Description)
		}
		columnDefs = append(columnDefs, def)
	}
	columnDefs = append(columnDefs, tableDeclarations(asset)...)

	clauses, err := tableDefinitionClauses(asset)
	if err != nil {
		return nil, err
	}

	ddl := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s%s (\n"+
			"%s\n"+
			")",
		asset.Name,
		clusterClause,
		strings.Join(columnDefs, ",\n"),
	)
	if len(clauses) > 0 {
		ddl += "\n" + strings.Join(clauses, "\n")
	}

	return []string{ddl}, nil
}

func buildClusterQuery(asset *pipeline.Asset, query string, strategy pipeline.MaterializationStrategy, cluster string, fallback MaterializerFunc) ([]string, error) {
	clusterClause := onClusterClause(cluster)
	if asset.Materialization.Type == pipeline.MaterializationTypeView && strategy == pipeline.MaterializationStrategyNone {
		return []string{fmt.Sprintf("CREATE OR REPLACE VIEW %s%s AS\n%s", asset.Name, clusterClause, query)}, nil
	}
	if asset.Materialization.Type != pipeline.MaterializationTypeTable {
		return fallback(asset, query)
	}

	switch strategy {
	case pipeline.MaterializationStrategyDeleteInsert, pipeline.MaterializationStrategyMerge,
		pipeline.MaterializationStrategySCD2ByTime, pipeline.MaterializationStrategySCD2ByColumn:
		return nil, fmt.Errorf("ClickHouse materialization strategy %s is not supported with cluster: staging data cannot be shared safely across replicas; use append, time_interval, or a full refresh", strategy)
	case pipeline.MaterializationStrategyNone, pipeline.MaterializationStrategyCreateReplace:
		if !isReplicatedMergeTree(asset.ClickHouse.Engine) {
			return nil, errors.New("ClickHouse cluster table replacement requires an explicit Replicated*MergeTree engine in clickhouse.engine, including Keeper arguments or configured server defaults")
		}
		if len(tablePrimaryKey(asset)) == 0 && len(sortingKey(asset)) == 0 {
			return nil, errors.New("ClickHouse cluster table replacement requires primary_key columns, clickhouse.order_by or materialization.cluster_by for the replicated engine")
		}
		clauses, err := createReplaceTableClauses(asset)
		if err != nil {
			return nil, err
		}
		// SYNC releases the old replica's Keeper path before it is reused.
		// EMPTY keeps the SELECT from inserting once per cluster member.
		queries := []string{
			fmt.Sprintf("DROP TABLE IF EXISTS %s%s SYNC", asset.Name, clusterClause),
			fmt.Sprintf("CREATE TABLE %s%s %s EMPTY AS %s", asset.Name, clusterClause, strings.Join(clauses, " "), query),
		}
		if declarations := tableDeclarations(asset); len(declarations) > 0 {
			queries = append(queries, addTableDeclarations(asset.Name, clusterClause, declarations))
		}
		return append(queries, fmt.Sprintf("INSERT INTO %s %s", asset.Name, query)), nil
	case pipeline.MaterializationStrategyDDL:
		if strings.TrimSpace(asset.ClickHouse.Engine) == "" {
			return nil, errors.New("ClickHouse cluster ddl requires an explicit clickhouse.engine")
		}
		return buildDDLQueryForCluster(asset, clusterClause)
	case pipeline.MaterializationStrategyTruncateInsert, pipeline.MaterializationStrategyTimeInterval:
		if asset.ClickHouse.Engine != "" && !isReplicatedMergeTree(asset.ClickHouse.Engine) {
			return nil, fmt.Errorf("ClickHouse cluster %s requires a local Replicated*MergeTree engine on a single shard; Distributed and non-replicated targets are not supported", strategy)
		}
		if strategy == pipeline.MaterializationStrategyTimeInterval {
			return buildTimeIntervalQueryForCluster(asset, query, clusterClause)
		}
		insert, err := byname.InsertInto(asset, query)
		if err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("TRUNCATE TABLE %s%s SYNC", asset.Name, clusterClause), insert}, nil
	default:
		return fallback(asset, query)
	}
}

func isReplicatedMergeTree(engine string) bool {
	name, _, _ := strings.Cut(strings.TrimSpace(engine), "(")
	name = strings.TrimSpace(name)
	return strings.HasPrefix(name, "Replicated") && strings.HasSuffix(name, "MergeTree")
}

// AddColumnsSQL adds all the new columns in one ALTER, ON CLUSTER when the connection has a cluster, nullable as
// ingestr adds them, so existing rows get NULL instead of the type's default. IF NOT EXISTS keeps a concurrent run
// that found the same column from failing.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "clickhouse")
		if err != nil {
			return nil, err
		}
		typ := col.Type
		if nullable := nullableType(typ); nullable != "" {
			typ = nullable
		}
		clauses[i] = fmt.Sprintf("ADD COLUMN IF NOT EXISTS %s %s", name, typ)
	}
	onCluster := ""
	if cluster := c.GetCluster(); cluster != "" {
		onCluster = onClusterClause(cluster)
	}
	return []string{fmt.Sprintf("ALTER TABLE %s%s %s", asset.Name, onCluster, strings.Join(clauses, ", "))}, nil
}

// DropNotNullSQL makes the columns Nullable in one ALTER; MODIFY COLUMN with only the type keeps each column's
// comment and codec.
func (c *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(columns))
	for i, col := range columns {
		if col.Definition == "" {
			return nil, fmt.Errorf("can't make the column %s nullable: its ClickHouse type can't be Nullable", col.Name)
		}
		clauses[i] = "MODIFY COLUMN " + col.Definition
	}
	onCluster := ""
	if cluster := c.GetCluster(); cluster != "" {
		onCluster = onClusterClause(cluster)
	}
	return []string{fmt.Sprintf("ALTER TABLE %s%s %s", asset.Name, onCluster, strings.Join(clauses, ", "))}, nil
}

func onClusterClause(cluster string) string {
	return " ON CLUSTER `" + strings.NewReplacer("\\", "\\\\", "`", "\\`").Replace(cluster) + "`"
}

// nullableType wraps a ClickHouse type so it takes NULL, with main's parser and generator; "" for types that can't be
// Nullable: the generator's NON_NULLABLE_TYPES, and the ones ingestr also keeps that the list misses.
func nullableType(t string) string {
	dt := byname.ParseColumnType(t, "clickhouse")
	if dt == nil {
		return ""
	}
	if nullable, _ := dt.Arg("nullable").(bool); nullable {
		return t
	}
	switch dt.DTypeOf() {
	case sqlengine.DT_LOWCARDINALITY: // LowCardinality(Nullable(T)), never Nullable(LowCardinality(T))
		if inner := dt.Expressions(); len(inner) == 1 {
			inner[0].Set("nullable", true)
			return generateClickHouseType(dt)
		}
		return ""
	case sqlengine.DT_AGGREGATEFUNCTION, sqlengine.DT_SIMPLEAGGREGATEFUNCTION, sqlengine.DT_NESTED,
		sqlengine.DT_JSON, sqlengine.DT_DYNAMIC, sqlengine.DT_VARIANT, sqlengine.DT_OBJECT:
		return ""
	default:
	}
	d, err := sqlengine.GetDialect("clickhouse")
	if err != nil {
		return ""
	}
	nonNullable := []any{}
	for _, kind := range d.G.NON_NULLABLE_TYPES.Items() {
		nonNullable = append(nonNullable, kind)
	}
	if sqlengine.DataTypeIsType(dt, nonNullable, false) {
		return ""
	}
	dt.Set("nullable", true)
	return generateClickHouseType(dt)
}

func generateClickHouseType(dt *sqlengine.Expr) string {
	out, err := dt.SQL("clickhouse", nil)
	if err != nil {
		return ""
	}
	return out
}
