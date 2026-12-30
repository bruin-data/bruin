package starrocks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

const (
	starRocksTableModelDuplicateKey = "duplicate_key"
	starRocksTableModelUniqueKey    = "unique_key"
	starRocksTableModelPrimaryKey   = "primary_key"
	starRocksTableModelAggregateKey = "aggregate_key"
)

func NewMaterializer(fullRefresh bool) *pipeline.Materializer {
	return &pipeline.Materializer{
		MaterializationMap: newMaterializationMap(fullRefresh),
		FullRefresh:        fullRefresh,
	}
}

// newMaterializationMap returns the materializers for a run. A materialized view
// is only rebuilt on a full refresh, so its materializer needs to know whether
// the run requested one.
func newMaterializationMap(fullRefresh bool) pipeline.AssetMaterializationMap {
	mats := make(pipeline.AssetMaterializationMap, len(matMap))
	for materializationType, strategies := range matMap {
		mats[materializationType] = make(map[pipeline.MaterializationStrategy]pipeline.MaterializerFunc, len(strategies))
		for strategy, fn := range strategies {
			mats[materializationType][strategy] = fn
		}
	}
	mats[pipeline.MaterializationTypeMaterializedView][pipeline.MaterializationStrategyNone] = func(asset *pipeline.Asset, query string) (string, error) {
		return materializedViewMaterializer(asset, query, asset.FullRefreshEnabled(fullRefresh))
	}
	return mats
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
	pipeline.MaterializationTypeMaterializedView: {
		pipeline.MaterializationStrategyNone:           errorMaterializer, // replaced in newMaterializationMap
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

// ValidateTableOptions validates StarRocks-specific asset configuration options so `bruin validate`
// and `bruin run` agree on which configurations are supported.
func ValidateTableOptions(asset *pipeline.Asset) error {
	if asset.StarRocks.IsZero() {
		return nil
	}

	cfg := asset.StarRocks
	if cfg.Buckets < 0 {
		return errors.New("starrocks buckets must be greater than zero")
	}
	if err := validateColumnNames("starrocks.keys", cfg.Keys); err != nil {
		return err
	}
	if err := validateColumnNames("starrocks.distributed_by", cfg.DistributedBy); err != nil {
		return err
	}
	if err := validateColumnNames("starrocks.order_by", cfg.OrderBy); err != nil {
		return err
	}
	if dt := strings.TrimSpace(cfg.DistributedType); dt != "" {
		switch strings.ToLower(dt) {
		case "hash", "random":
		default:
			return fmt.Errorf("starrocks.distributed_type must be 'hash' or 'random', got %q", cfg.DistributedType)
		}
		if strings.EqualFold(dt, "random") && len(cfg.DistributedBy) > 0 {
			return errors.New("starrocks.distributed_type 'random' cannot be combined with starrocks.distributed_by")
		}
	}
	if pt := strings.TrimSpace(cfg.PartitionType); pt != "" {
		switch strings.ToUpper(pt) {
		case "RANGE", "LIST", "EXPR":
		default:
			return fmt.Errorf("starrocks.partition_type must be 'RANGE', 'LIST', or 'EXPR', got %q", cfg.PartitionType)
		}
	}
	if err := validateStarRocksIndexes(cfg.Indexes); err != nil {
		return err
	}
	if err := validateStarRocksAggregationMethods(cfg.Aggregations); err != nil {
		return err
	}
	if _, err := buildStarRocksGrantStatements(asset, "TABLE"); err != nil {
		return err
	}

	switch asset.Materialization.Type {
	case pipeline.MaterializationTypeView:
		if cfg.Engine != "" || cfg.TableModel != "" || len(cfg.Keys) > 0 ||
			len(cfg.DistributedBy) > 0 || cfg.DistributedType != "" || cfg.Buckets != 0 ||
			cfg.PartitionType != "" || len(cfg.OrderBy) > 0 ||
			len(cfg.Aggregations) > 0 || len(cfg.Indexes) > 0 || cfg.RefreshMethod != "" ||
			cfg.DynamicOverwrite != nil {
			return errors.New("table and materialized view options under starrocks are not supported for views")
		}
	case pipeline.MaterializationTypeMaterializedView:
		if cfg.Engine != "" || cfg.TableModel != "" || len(cfg.Keys) > 0 || len(cfg.OrderBy) > 0 ||
			len(cfg.Aggregations) > 0 || len(cfg.Indexes) > 0 || cfg.DynamicOverwrite != nil {
			return errors.New("starrocks table-only options (engine, table_model, keys, order_by, aggregations, indexes, dynamic_overwrite) are not supported for materialized views")
		}
	case pipeline.MaterializationTypeTable:
		if strings.TrimSpace(cfg.RefreshMethod) != "" {
			return errors.New("starrocks.refresh_method is only supported for materialized_view assets")
		}
		model, err := starRocksTableModel(asset)
		if err != nil {
			return err
		}
		if len(cfg.Aggregations) > 0 && model != starRocksTableModelAggregateKey {
			return fmt.Errorf("starrocks.aggregations is only supported with table_model %q", starRocksTableModelAggregateKey)
		}
		if len(cfg.Indexes) > 0 && len(asset.Columns) == 0 {
			return errors.New("starrocks.indexes requires typed `columns`: a table created from the query cannot declare indexes")
		}
		if model == starRocksTableModelAggregateKey && len(asset.Columns) > 0 {
			if err := validateStarRocksAggregations(asset, declaredKeyColumns(asset, model)); err != nil {
				return err
			}
		}
	default:
	}

	return nil
}

// starRocksAggregationMethods are the aggregation methods StarRocks accepts for
// the value columns of an aggregate key table.
var starRocksAggregationMethods = map[string]bool{
	"SUM":                 true,
	"MAX":                 true,
	"MIN":                 true,
	"REPLACE":             true,
	"REPLACE_IF_NOT_NULL": true,
	"HLL_UNION":           true,
	"BITMAP_UNION":        true,
	"PERCENTILE_UNION":    true,
}

func validateStarRocksAggregationMethods(aggregations map[string]string) error {
	columns := make([]string, 0, len(aggregations))
	for column := range aggregations {
		columns = append(columns, column)
	}
	sort.Strings(columns)
	for _, column := range columns {
		if strings.TrimSpace(column) == "" {
			return errors.New("starrocks.aggregations column names cannot be empty")
		}
		method := strings.ToUpper(strings.TrimSpace(aggregations[column]))
		if !starRocksAggregationMethods[method] {
			return fmt.Errorf("starrocks.aggregations[%q] has unsupported method %q: expected one of SUM, MAX, MIN, REPLACE, REPLACE_IF_NOT_NULL, HLL_UNION, BITMAP_UNION, PERCENTILE_UNION", column, aggregations[column])
		}
	}
	return nil
}

// validateStarRocksAggregations checks that every value column of an aggregate
// key table has an aggregation method, because StarRocks rejects the table
// otherwise, and that methods are only set on declared value columns.
func validateStarRocksAggregations(asset *pipeline.Asset, keyColumns []string) error {
	if err := validateStarRocksAggregationMethods(asset.StarRocks.Aggregations); err != nil {
		return err
	}
	keys := columnSet(keyColumns)
	declared := columnSet(asset.ColumnNames())
	columns := make([]string, 0, len(asset.StarRocks.Aggregations))
	for column := range asset.StarRocks.Aggregations {
		columns = append(columns, column)
	}
	sort.Strings(columns)
	for _, column := range columns {
		if !declared[column] {
			return fmt.Errorf("starrocks.aggregations column %q is not one of the asset's `columns`", column)
		}
		if keys[column] {
			return fmt.Errorf("starrocks.aggregations column %q is a key column; only value columns take an aggregation method", column)
		}
	}
	for _, col := range asset.Columns {
		if keys[col.Name] {
			continue
		}
		if _, ok := asset.StarRocks.Aggregations[col.Name]; !ok {
			return fmt.Errorf("starrocks table_model %q requires an aggregation method for value column %q in `starrocks.aggregations` (e.g. SUM, MAX, MIN, REPLACE)", starRocksTableModelAggregateKey, col.Name)
		}
	}
	return nil
}

func validateStarRocksIndexes(indexes []pipeline.StarRocksIndex) error {
	seen := make(map[string]bool, len(indexes))
	for i, idx := range indexes {
		name := strings.TrimSpace(idx.Name)
		if name == "" {
			return fmt.Errorf("starrocks.indexes[%d].name is required", i)
		}
		if seen[name] {
			return fmt.Errorf("duplicate StarRocks index name %q", name)
		}
		seen[name] = true
		if len(idx.Columns) == 0 {
			return fmt.Errorf("starrocks.indexes[%d].columns must not be empty", i)
		}
		if err := validateColumnNames("starrocks.indexes.columns", idx.Columns); err != nil {
			return err
		}
	}
	return nil
}

func formatStarRocksIndexDefinition(idx pipeline.StarRocksIndex) string {
	indexType := strings.ToUpper(strings.TrimSpace(idx.Type))
	if indexType == "" {
		indexType = "BITMAP"
	}
	def := fmt.Sprintf("INDEX %s (%s) USING %s", quoteColumnName(idx.Name), strings.Join(quoteColumnNames(idx.Columns), ", "), indexType)
	if len(idx.Properties) > 0 {
		keys := make([]string, 0, len(idx.Properties))
		for k := range idx.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(keys))
		for _, k := range keys {
			pairs = append(pairs, fmt.Sprintf("\"%s\" = \"%s\"", escapeStarRocksProperty(k), escapeStarRocksProperty(idx.Properties[k])))
		}
		def += fmt.Sprintf(" (%s)", strings.Join(pairs, ", "))
	}
	if comment := strings.TrimSpace(idx.Comment); comment != "" {
		def += fmt.Sprintf(" COMMENT '%s'", strings.ReplaceAll(comment, "'", "''"))
	}
	return def
}

func buildStarRocksGrantStatements(asset *pipeline.Asset, objectType string) ([]string, error) {
	if len(asset.StarRocks.Grants) == 0 {
		return nil, nil
	}
	privs := make([]string, 0, len(asset.StarRocks.Grants))
	for priv := range asset.StarRocks.Grants {
		if strings.TrimSpace(priv) == "" {
			return nil, errors.New("starrocks.grants privilege must not be empty")
		}
		privs = append(privs, priv)
	}
	sort.Strings(privs)

	statements := make([]string, 0, len(privs))
	for _, priv := range privs {
		roles := asset.StarRocks.Grants[priv]
		if len(roles) == 0 {
			return nil, fmt.Errorf("starrocks.grants[%q] must specify at least one role", priv)
		}
		for _, role := range roles {
			r := strings.TrimSpace(role)
			if r == "" {
				return nil, fmt.Errorf("starrocks.grants[%q] contains an empty role", priv)
			}
			statements = append(statements, fmt.Sprintf("GRANT %s ON %s %s TO ROLE %s", strings.ToUpper(strings.TrimSpace(priv)), objectType, quoteIdentifier(asset.Name), r))
		}
	}
	return statements, nil
}

func appendStarRocksGrants(stmt string, grants []string) string {
	if len(grants) == 0 {
		return stmt
	}
	return stmt + "\n" + strings.Join(grants, ";\n") + ";"
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	grants, err := buildStarRocksGrantStatements(asset, "VIEW")
	if err != nil {
		return "", err
	}
	stmt := fmt.Sprintf(
		"DROP VIEW IF EXISTS %s;\nCREATE VIEW %s AS\n%s;",
		quoteIdentifier(asset.Name),
		quoteIdentifier(asset.Name),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
	)
	return appendStarRocksGrants(stmt, grants), nil
}

// materializedViewMaterializer creates the materialized view when it is missing
// and refreshes it synchronously, so downstream assets read fresh data and a
// manual or deferred view is never left empty. The view is only dropped and
// rebuilt on a full refresh, which keeps its data on normal runs; a change to
// its query or layout therefore needs a full refresh to take effect.
func materializedViewMaterializer(asset *pipeline.Asset, query string, fullRefresh bool) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	var layout strings.Builder
	if partClause := buildStarRocksPartitionClause(asset); partClause != "" {
		layout.WriteString(partClause)
		layout.WriteByte('\n')
	}
	if distClause := buildStarRocksDistributionClause(asset, nil); distClause != "" {
		layout.WriteString(distClause)
		layout.WriteByte('\n')
	}
	refreshMethod := strings.TrimSpace(asset.StarRocks.RefreshMethod)
	if refreshMethod == "" {
		refreshMethod = "MANUAL"
	}
	fmt.Fprintf(&layout, "REFRESH %s\n", refreshMethod)
	if len(asset.StarRocks.Properties) > 0 {
		fmt.Fprintf(&layout, "PROPERTIES (%s)\n", buildStarRocksPropertiesWithDefaults(asset.StarRocks.Properties, false))
	}

	grants, err := buildStarRocksGrantStatements(asset, "MATERIALIZED VIEW")
	if err != nil {
		return "", err
	}
	createPrefix := "CREATE MATERIALIZED VIEW IF NOT EXISTS "
	dropStatement := ""
	if fullRefresh {
		createPrefix = "CREATE MATERIALIZED VIEW "
		dropStatement = fmt.Sprintf("DROP MATERIALIZED VIEW IF EXISTS %s;\n", quoteIdentifier(asset.Name))
	}
	stmt := fmt.Sprintf(
		"%s%s%s\n%sAS\n%s;\nREFRESH MATERIALIZED VIEW %s WITH SYNC MODE;",
		dropStatement,
		createPrefix,
		quoteIdentifier(asset.Name),
		layout.String(),
		strings.TrimSuffix(strings.TrimSpace(query), ";"),
		quoteIdentifier(asset.Name),
	)
	return appendStarRocksGrants(stmt, grants), nil
}

// withTableGrants appends the asset's configured grants to the statements of a
// table strategy. Grants are applied on every run, not only when the table is
// created, so a role added to an existing table gets access on its next run.
// The delete+insert swap also replaces the table object, which needs them again.
func withTableGrants(asset *pipeline.Asset, stmt string) (string, error) {
	grants, err := buildStarRocksGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	return appendStarRocksGrants(stmt, grants), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	columns, source, err := insertParts(asset, query)
	if err != nil {
		return "", err
	}
	return withTableGrants(asset, fmt.Sprintf("INSERT INTO %s%s %s;", quoteIdentifier(asset.Name), columns, source))
}

// insertParts returns the column list, with a leading space, and the source of an insert into the asset's table:
// by column name when the run found the query's names, otherwise the typed-table list and the query as before.
func insertParts(asset *pipeline.Asset, query string) (string, string, error) {
	list, selected, ok, err := byname.ByName(asset, query)
	if err != nil || ok {
		return " " + list, selected, err
	}
	return typedTableInsertColumns(asset), strings.TrimSuffix(strings.TrimSpace(query), ";"), nil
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

	list, selected, byName, err := byname.ByName(asset, "SELECT * FROM "+quoteIdentifier(newRowsTable))
	if err != nil {
		return "", err
	}
	// By name, the kept rows copy the target as is (the replacement is LIKE it) and the new rows go in by name.
	insertRows := fmt.Sprintf(
		`INSERT INTO %s%s
SELECT %s
FROM %s AS %s
LEFT ANTI JOIN %s AS %s
  ON %s.%s <=> %s.%s
UNION ALL
SELECT * FROM %s`,
		quoteIdentifier(replacementTable), insertColumns, targetColumns, quoteIdentifier(asset.Name), targetAlias,
		quoteIdentifier(newRowsTable), newRowsAlias, targetAlias, incrementalKey, newRowsAlias, incrementalKey,
		quoteIdentifier(newRowsTable),
	)
	if byName {
		insertRows = fmt.Sprintf(
			`INSERT INTO %s
SELECT %s.*
FROM %s AS %s
LEFT ANTI JOIN %s AS %s
  ON %s.%s <=> %s.%s;
INSERT INTO %s %s %s`,
			quoteIdentifier(replacementTable), targetAlias, quoteIdentifier(asset.Name), targetAlias,
			quoteIdentifier(newRowsTable), newRowsAlias, targetAlias, incrementalKey, newRowsAlias, incrementalKey,
			quoteIdentifier(replacementTable), list, selected,
		)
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
		insertRows,
		replaceTableQuery(asset.Name, replacementTable),
		"DROP TABLE IF EXISTS " + quoteIdentifier(newRowsTable),
	}

	return withTableGrants(asset, strings.Join(queries, ";\n")+";")
}

// buildTruncateInsertQuery replaces the table's rows with INSERT OVERWRITE,
// which StarRocks runs atomically and which keeps the table's definition. A
// missing table is created by the first run, which uses create+replace. When
// that creates the table from typed columns, the insert names them, because
// such a table puts its key columns first.
//
// `starrocks.dynamic_overwrite` is not rendered here: a session variable set by
// one statement would leak through the shared connection pool to other assets.
// The operator sets it on a dedicated connection for the INSERT OVERWRITE alone;
// see insertOverwriteSessionVariables.
func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	columns, source, err := insertParts(asset, query)
	if err != nil {
		return "", err
	}
	return withTableGrants(asset, fmt.Sprintf("INSERT OVERWRITE %s%s %s;", quoteIdentifier(asset.Name), columns, source))
}

// insertOverwriteSessionVariables returns the session variables a statement of
// the asset must run with. Only an INSERT OVERWRITE into a table whose asset
// sets `starrocks.dynamic_overwrite` needs any; an explicit false is sent too, so
// the statement does not pick up a server or user default of true.
var insertOverwritePattern = regexp.MustCompile(`(?i)\bINSERT\s+OVERWRITE\b`)

func insertOverwriteSessionVariables(asset *pipeline.Asset, statement string) []string {
	if asset.Materialization.Type != pipeline.MaterializationTypeTable || asset.StarRocks.DynamicOverwrite == nil {
		return nil
	}
	// StarRocks runs the asset as one script, so hooks can precede the INSERT OVERWRITE;
	// the whole script then runs on the dedicated connection that carries the setting.
	if !insertOverwritePattern.MatchString(statement) {
		return nil
	}
	return []string{fmt.Sprintf("SET dynamic_overwrite = %t", *asset.StarRocks.DynamicOverwrite)}
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	grants, err := buildStarRocksGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	trimmedQuery := strings.TrimSuffix(strings.TrimSpace(query), ";")
	if createsTypedTable(asset) {
		createTable, err := buildCreateTableStatement(asset, false)
		if err != nil {
			return "", err
		}

		stmt := fmt.Sprintf(
			`DROP TABLE IF EXISTS %s;
%s;
INSERT INTO %s (%s)
%s;`,
			quoteIdentifier(asset.Name),
			createTable,
			quoteIdentifier(asset.Name),
			strings.Join(quoteColumnNames(asset.ColumnNames()), ", "),
			trimmedQuery,
		)
		return appendStarRocksGrants(stmt, grants), nil
	}

	layout, err := buildQueryTableLayout(asset)
	if err != nil {
		return "", err
	}

	stmt := fmt.Sprintf(
		`DROP TABLE IF EXISTS %s;
CREATE TABLE %s
%sAS
%s;`,
		quoteIdentifier(asset.Name),
		quoteIdentifier(asset.Name),
		layout,
		trimmedQuery,
	)
	return appendStarRocksGrants(stmt, grants), nil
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

	list, selected, ok, err := byname.ByName(asset, query)
	if err != nil {
		return "", err
	}
	if !ok {
		list = "(" + strings.Join(quoteColumnNames(asset.ColumnNames()), ", ") + ")"
		selected = strings.TrimSuffix(strings.TrimSpace(query), ";")
	}
	return withTableGrants(asset, fmt.Sprintf(
		`%s;
INSERT INTO %s %s
%s;`,
		createTable,
		quoteIdentifier(asset.Name),
		list,
		selected,
	))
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

	columns, source, err := insertParts(asset, query)
	if err != nil {
		return "", err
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
		fmt.Sprintf("INSERT INTO %s%s %s", quoteIdentifier(asset.Name), columns, source),
	}

	return withTableGrants(asset, strings.Join(queries, ";\n")+";")
}

func buildDDLQuery(asset *pipeline.Asset, _ string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	statement, err := buildCreateTableStatement(asset, true)
	if err != nil {
		return "", err
	}
	grants, err := buildStarRocksGrantStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}

	return appendStarRocksGrants(statement+";", grants), nil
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
		strings.TrimSpace(asset.StarRocks.Engine) != "" ||
		strings.TrimSpace(asset.StarRocks.TableModel) != "" ||
		len(asset.StarRocks.Keys) > 0 ||
		len(asset.StarRocks.DistributedBy) > 0 ||
		strings.TrimSpace(asset.StarRocks.DistributedType) != "" ||
		len(asset.Materialization.ClusterBy) > 0 ||
		strings.TrimSpace(asset.StarRocks.PartitionType) != "" ||
		strings.TrimSpace(asset.Materialization.PartitionBy) != "" ||
		asset.StarRocks.Buckets != 0 ||
		len(asset.StarRocks.OrderBy) > 0 ||
		len(asset.StarRocks.Indexes) > 0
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
	if model == starRocksTableModelAggregateKey {
		if err := validateStarRocksAggregations(asset, keyColumns); err != nil {
			return "", err
		}
	} else if len(asset.StarRocks.Aggregations) > 0 {
		return "", fmt.Errorf("starrocks.aggregations is only supported with table_model %q", starRocksTableModelAggregateKey)
	}
	layout, err := buildTableLayout(asset, model, keyColumns)
	if err != nil {
		return "", err
	}

	keyColumnSet := columnSet(keyColumns)
	orderedColumns := starRocksColumnOrder(asset, keyColumns)
	columnDefs := make([]string, 0, len(orderedColumns)+len(asset.StarRocks.Indexes))
	for _, col := range orderedColumns {
		aggregation := ""
		if model == starRocksTableModelAggregateKey && !keyColumnSet[col.Name] {
			aggregation = strings.ToUpper(strings.TrimSpace(asset.StarRocks.Aggregations[col.Name]))
		}
		columnDefs = append(columnDefs, starRocksColumnDefinition(col, model, keyColumnSet[col.Name], aggregation))
	}
	for _, idx := range asset.StarRocks.Indexes {
		columnDefs = append(columnDefs, formatStarRocksIndexDefinition(idx))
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
	if model == starRocksTableModelUniqueKey || model == starRocksTableModelAggregateKey {
		return "", fmt.Errorf("starrocks table_model %q requires typed `columns`: StarRocks cannot create %s tables from a query", model, strings.ReplaceAll(model, "_", " "))
	}

	keyColumns := declaredKeyColumns(asset, model)
	if len(keyColumns) == 0 && modelUsesPrimaryKeyColumns(model) {
		return "", fmt.Errorf("starrocks table_model %q requires `starrocks.keys` or at least one column with `primary_key: true`", model)
	}

	return buildTableLayout(asset, model, keyColumns)
}

func buildStarRocksPartitionClause(asset *pipeline.Asset) string {
	partitionBy := strings.TrimSpace(asset.Materialization.PartitionBy)
	if partitionBy == "" {
		return ""
	}
	exprs := splitTopLevelExpressions(partitionBy)
	if len(exprs) == 0 {
		return ""
	}
	joined := strings.Join(exprs, ", ")
	pt := strings.ToUpper(strings.TrimSpace(asset.StarRocks.PartitionType))
	switch pt {
	case "RANGE", "LIST":
		return fmt.Sprintf("PARTITION BY %s(%s)", pt, joined)
	default:
		if len(exprs) == 1 {
			return "PARTITION BY " + starRocksPartitionExpression(exprs[0])
		}
		return "PARTITION BY (" + joined + ")"
	}
}

// splitTopLevelExpressions splits a comma-separated list of SQL expressions while
// ignoring commas nested inside parentheses or quotes.
func splitTopLevelExpressions(raw string) []string {
	var parts []string
	var cur strings.Builder
	depth := 0
	var quote rune
	for _, r := range raw {
		switch {
		case quote != 0:
			cur.WriteRune(r)
			if r == quote {
				quote = 0
			}
		case r == '\'' || r == '`' || r == '"':
			quote = r
			cur.WriteRune(r)
		case r == '(':
			depth++
			cur.WriteRune(r)
		case r == ')':
			if depth > 0 {
				depth--
			}
			cur.WriteRune(r)
		case r == ',' && depth == 0:
			if part := strings.TrimSpace(cur.String()); part != "" {
				parts = append(parts, part)
			}
			cur.Reset()
		default:
			cur.WriteRune(r)
		}
	}
	if part := strings.TrimSpace(cur.String()); part != "" {
		parts = append(parts, part)
	}
	return parts
}

func buildStarRocksDistributionClause(asset *pipeline.Asset, keyColumns []string) string {
	buckets := ""
	if asset.StarRocks.Buckets > 0 {
		buckets = fmt.Sprintf(" BUCKETS %d", asset.StarRocks.Buckets)
	}

	if strings.EqualFold(strings.TrimSpace(asset.StarRocks.DistributedType), "random") {
		return "DISTRIBUTED BY RANDOM" + buckets
	}

	distributedBy := asset.StarRocks.DistributedBy
	if len(distributedBy) == 0 {
		distributedBy = asset.Materialization.ClusterBy
	}
	if len(distributedBy) == 0 {
		distributedBy = keyColumns
	}

	switch {
	case len(distributedBy) > 0:
		return fmt.Sprintf("DISTRIBUTED BY HASH(%s)%s", strings.Join(quoteColumnNames(distributedBy), ", "), buckets)
	case buckets != "":
		return "DISTRIBUTED BY RANDOM" + buckets
	default:
		return ""
	}
}

// buildTableLayout renders the clauses that follow the column list of a
// CREATE TABLE statement: engine, key, partitioning, distribution, sort key and
// properties, each on its own line. The key clause is left out when keyColumns is empty.
func buildTableLayout(asset *pipeline.Asset, model string, keyColumns []string) (string, error) {
	if err := validateColumnNames("starrocks.keys", keyColumns); err != nil {
		return "", err
	}
	if err := validateColumnNames("starrocks.distributed_by", asset.StarRocks.DistributedBy); err != nil {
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
	if engine := strings.TrimSpace(asset.StarRocks.Engine); engine != "" {
		fmt.Fprintf(&layout, "ENGINE = %s\n", engine)
	}
	if len(keyColumns) > 0 {
		fmt.Fprintf(&layout, "%s(%s)\n", starRocksKeyClause(model), strings.Join(quoteColumnNames(keyColumns), ", "))
	}
	if partClause := buildStarRocksPartitionClause(asset); partClause != "" {
		layout.WriteString(partClause)
		layout.WriteByte('\n')
	}
	if distClause := buildStarRocksDistributionClause(asset, keyColumns); distClause != "" {
		layout.WriteString(distClause)
		layout.WriteByte('\n')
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
	case starRocksTableModelAggregateKey:
		return "AGGREGATE KEY"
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
	case starRocksTableModelDuplicateKey, starRocksTableModelUniqueKey, starRocksTableModelPrimaryKey, starRocksTableModelAggregateKey:
	default:
		return "", fmt.Errorf("unsupported StarRocks table_model %q: expected %q, %q, %q or %q", asset.StarRocks.TableModel, starRocksTableModelDuplicateKey, starRocksTableModelUniqueKey, starRocksTableModelPrimaryKey, starRocksTableModelAggregateKey)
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
	case "aggregate":
		return starRocksTableModelAggregateKey
	default:
		return normalized
	}
}

// modelUsesPrimaryKeyColumns reports whether the model keys off the columns
// flagged with `primary_key: true` (unique, primary, and aggregate key models)
// rather than defaulting to the first column (duplicate key model).
func modelUsesPrimaryKeyColumns(model string) bool {
	return model == starRocksTableModelUniqueKey || model == starRocksTableModelPrimaryKey || model == starRocksTableModelAggregateKey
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
	for _, idx := range asset.StarRocks.Indexes {
		for _, column := range idx.Columns {
			if !declared[column] {
				return fmt.Errorf("starrocks index %q column %q is not one of the asset's `columns`", idx.Name, column)
			}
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

func starRocksColumnDefinition(col pipeline.Column, model string, isKeyColumn bool, aggregation string) string {
	columnType := col.SQLType()
	if isKeyColumn && strings.EqualFold(strings.TrimSpace(columnType), "STRING") {
		columnType = "VARCHAR(65533)"
	}

	definition := fmt.Sprintf("%s %s", quoteColumnName(col.Name), columnType)
	if aggregation != "" {
		definition += " " + aggregation
	}
	if isKeyColumn && (model == starRocksTableModelUniqueKey || model == starRocksTableModelPrimaryKey) {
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
	return buildStarRocksPropertiesWithDefaults(asset.StarRocks.Properties, true)
}

func buildStarRocksPropertiesWithDefaults(configured map[string]string, includeDefaultReplication bool) string {
	properties := make(map[string]string, len(configured)+1)
	if includeDefaultReplication {
		properties["replication_num"] = "1"
	}
	for key, value := range configured {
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

// AddColumnsSQL adds the query's new columns, one ALTER per column as ingestr writes them (main's parser, which a dev
// run rewrites them with, doesn't read ADD COLUMN (...)), each written as CREATE TABLE writes a value column, with its
// starrocks.aggregations method. A string type without a length, as the SQL types give a literal's, is STRING.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		typ := col.Type
		if byname.IsUnsizedText(typ, "starrocks") {
			typ = "STRING"
		}
		def := starRocksColumnDefinition(pipeline.Column{Name: col.Name, Type: typ}, "", false, aggregationOf(asset, col.Name))
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s NULL", quoteIdentifier(asset.Name), def)
	}
	return stmts, nil
}

// DropNotNullSQL makes the columns nullable in one ALTER, whose MODIFY COLUMN restates each whole column (type,
// aggregation, comment) as SHOW CREATE TABLE wrote it.
func (c *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	clauses := make([]string, len(columns))
	for i, col := range columns {
		if col.Definition == "" {
			return nil, fmt.Errorf("can't make the column %s nullable: Bruin couldn't restate it for StarRocks' MODIFY COLUMN", col.Name)
		}
		clauses[i] = "MODIFY COLUMN " + col.Definition
	}
	return []string{fmt.Sprintf("ALTER TABLE %s %s", quoteIdentifier(asset.Name), strings.Join(clauses, ", "))}, nil
}

// aggregationOf is a column's starrocks.aggregations method, matched as StarRocks matches column names: case ignored.
func aggregationOf(asset *pipeline.Asset, column string) string {
	for name, method := range asset.StarRocks.Aggregations {
		if strings.EqualFold(name, column) {
			return strings.ToUpper(strings.TrimSpace(method))
		}
	}
	return ""
}

// RunSchemaChange runs the ALTER that adds the new columns and waits for its schema change job, so the insert sees them.
func (c *Client) RunSchemaChange(ctx context.Context, q *query.Query) error {
	return query.RunSchemaChange(ctx, c.RunQueryWithoutResult, c.SelectWithSchema, "starrocks", "JobId", q)
}
