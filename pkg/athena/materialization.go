package athena

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

type (
	MaterializerFunc        func(task *pipeline.Asset, query, location string) ([]string, error)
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
		pipeline.MaterializationStrategySCD2ByColumn:   buildSCD2ByColumnQuery,
		pipeline.MaterializationStrategySCD2ByTime:     buildSCD2ByTimeQuery,
	},
}

func errorMaterializer(asset *pipeline.Asset, query, location string) ([]string, error) {
	return nil, fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

var validAthenaFormats = map[string]bool{
	"PARQUET":  true,
	"ORC":      true,
	"AVRO":     true,
	"JSON":     true,
	"TEXTFILE": true,
}

func escapeAthenaString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func resolveAthenaTableType(asset *pipeline.Asset) string {
	tt := strings.ToLower(strings.TrimSpace(asset.Athena.TableType))
	if tt == "" {
		return "iceberg"
	}
	return tt
}

func resolveAthenaLocation(asset *pipeline.Asset, defaultLocation string) string {
	loc := strings.TrimSpace(asset.Athena.Location)
	if loc == "" {
		loc = strings.TrimSpace(defaultLocation)
	}
	return strings.TrimRight(loc, "/")
}

func effectivePartitionColumns(asset *pipeline.Asset) []string {
	if len(asset.Athena.PartitionedBy) > 0 {
		out := make([]string, 0, len(asset.Athena.PartitionedBy))
		for _, p := range asset.Athena.PartitionedBy {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	}
	if pb := strings.TrimSpace(asset.Materialization.PartitionBy); pb != "" {
		return []string{pb}
	}
	return nil
}

func formatAthenaStringArray(items []string) string {
	quoted := make([]string, len(items))
	for i, item := range items {
		quoted[i] = fmt.Sprintf("'%s'", escapeAthenaString(strings.TrimSpace(item)))
	}
	return "ARRAY[" + strings.Join(quoted, ", ") + "]"
}

// ValidateTableOptions validates Athena-specific asset configuration options so `bruin validate`
// and `bruin run` agree on which configurations are supported.
func ValidateTableOptions(asset *pipeline.Asset) error {
	if asset.Athena.IsZero() {
		return nil
	}

	cfg := asset.Athena

	if tt := strings.ToLower(strings.TrimSpace(cfg.TableType)); tt != "" && tt != "iceberg" && tt != "hive" {
		return fmt.Errorf("athena.table_type must be 'iceberg' or 'hive', got %q", cfg.TableType)
	}

	if f := strings.TrimSpace(cfg.Format); f != "" && !validAthenaFormats[strings.ToUpper(f)] {
		return fmt.Errorf("athena.format %q is not supported; supported formats are PARQUET, ORC, AVRO, JSON, TEXTFILE", cfg.Format)
	}

	for i, col := range cfg.PartitionedBy {
		if strings.TrimSpace(col) == "" {
			return fmt.Errorf("athena.partitioned_by[%d] must not be empty", i)
		}
	}
	for i, col := range cfg.BucketedBy {
		if strings.TrimSpace(col) == "" {
			return fmt.Errorf("athena.bucketed_by[%d] must not be empty", i)
		}
	}
	if cfg.BucketCount < 0 {
		return errors.New("athena.bucket_count must be greater than 0")
	}
	if len(cfg.BucketedBy) > 0 && cfg.BucketCount <= 0 {
		return errors.New("athena.bucket_count must be greater than 0 when athena.bucketed_by is set")
	}
	if cfg.BucketCount > 0 && len(cfg.BucketedBy) == 0 {
		return errors.New("athena.bucketed_by is required when athena.bucket_count is set")
	}

	for k := range cfg.TableProperties {
		if strings.TrimSpace(k) == "" {
			return errors.New("athena.table_properties keys must not be empty")
		}
	}

	tableType := resolveAthenaTableType(asset)
	if (len(cfg.BucketedBy) > 0 || cfg.BucketCount > 0) && tableType != "hive" {
		return errors.New("athena.bucketed_by and athena.bucket_count are only supported when athena.table_type is 'hive'")
	}
	if ((cfg.Optimize != nil && *cfg.Optimize) || (cfg.Vacuum != nil && *cfg.Vacuum)) && tableType != "iceberg" {
		return errors.New("athena.optimize and athena.vacuum are only supported for Iceberg tables")
	}

	if asset.Materialization.Type == pipeline.MaterializationTypeView {
		if cfg.TableType != "" || cfg.Format != "" || cfg.WriteCompression != "" ||
			len(cfg.PartitionedBy) > 0 || len(cfg.BucketedBy) > 0 || cfg.BucketCount != 0 ||
			len(cfg.TableProperties) > 0 || (cfg.Optimize != nil && *cfg.Optimize) || (cfg.Vacuum != nil && *cfg.Vacuum) {
			return errors.New("table options under athena are not supported for views")
		}
	}

	return nil
}

func buildAthenaMaintenanceStatements(asset *pipeline.Asset) []string {
	var stmts []string
	if asset.Athena.Optimize != nil && *asset.Athena.Optimize {
		stmts = append(stmts, fmt.Sprintf("OPTIMIZE %s REWRITE DATA USING BIN_PACK", asset.Name))
	}
	if asset.Athena.Vacuum != nil && *asset.Athena.Vacuum {
		stmts = append(stmts, "VACUUM "+asset.Name)
	}
	return stmts
}

func buildSortedAthenaWithProperties(props map[string]string) []string {
	if len(props) == 0 {
		return nil
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, fmt.Sprintf("%s='%s'", k, escapeAthenaString(props[k])))
	}
	return out
}

func viewMaterializer(asset *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	return []string{fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query)}, nil
}

func buildAppendQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	stmts := []string{fmt.Sprintf("INSERT INTO %s %s", asset.Name, query)}
	return append(stmts, buildAthenaMaintenanceStatements(asset)...), nil
}

func buildIncrementalQuery(task *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}
	if err := ansisql.RejectDeleteInsertPredicate(task, "Athena"); err != nil {
		return nil, err
	}

	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	effectiveLoc := resolveAthenaLocation(task, location)

	queries := []string{
		fmt.Sprintf("CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s') AS %s\n", tempTableName, effectiveLoc, tempTableName, query),
		fmt.Sprintf("\nDELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
		fmt.Sprintf("INSERT INTO %s SELECT * FROM %s", task.Name, tempTableName),
		"DROP TABLE IF EXISTS " + tempTableName,
	}

	return append(queries, buildAthenaMaintenanceStatements(task)...), nil
}

func buildTruncateInsertQuery(task *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}
	// Athena doesn't support TRUNCATE for external tables, use DELETE instead
	queries := []string{
		"DELETE FROM " + task.Name,
		fmt.Sprintf("INSERT INTO %s %s", task.Name, query),
	}
	return append(queries, buildAthenaMaintenanceStatements(task)...), nil
}

func buildMergeQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	if len(asset.Columns) == 0 {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", asset.Materialization.Strategy)
	}

	mergeColumns := ansisql.GetColumnsWithMergeLogic(asset)
	columnNames := asset.ColumnNames()

	on := make([]string, 0, len(primaryKeys))
	for _, key := range primaryKeys {
		on = append(on, fmt.Sprintf("target.%s = source.%s", key, key))
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

	columnNamesWithSource := make([]string, len(columnNames))
	for i, col := range columnNames {
		columnNamesWithSource[i] = "source." + col
	}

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

	queries := []string{
		fmt.Sprintf("MERGE INTO %s target", asset.Name),
		fmt.Sprintf("USING (%s) source ON %s", strings.TrimSuffix(query, ";"), onQuery),
		whenMatchedThenQuery,
		fmt.Sprintf("WHEN NOT MATCHED THEN INSERT(%s) VALUES(%s)", allColumnValues, strings.Join(columnNamesWithSource, ", ")),
	}

	return append([]string{strings.Join(queries, " ")}, buildAthenaMaintenanceStatements(asset)...), nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}
	switch task.Materialization.Strategy {
	case pipeline.MaterializationStrategySCD2ByTime:
		return buildSCD2ByTimeFullRefresh(task, query, location)
	case pipeline.MaterializationStrategySCD2ByColumn:
		return buildSCD2ByColumnFullRefresh(task, query, location)
	default:
		query = strings.TrimSuffix(query, ";")

		tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
		effectiveLoc := resolveAthenaLocation(task, location)
		partCols := effectivePartitionColumns(task)

		var withProps []string
		if resolveAthenaTableType(task) == "hive" {
			format := strings.ToUpper(strings.TrimSpace(task.Athena.Format))
			if format == "" {
				format = "PARQUET"
			}
			withProps = append(
				withProps,
				"table_type='HIVE'",
				fmt.Sprintf("format='%s'", format),
				fmt.Sprintf("external_location='%s/%s'", effectiveLoc, tempTableName),
			)
			if comp := strings.ToUpper(strings.TrimSpace(task.Athena.WriteCompression)); comp != "" {
				withProps = append(withProps, fmt.Sprintf("write_compression='%s'", comp))
			}
			if len(partCols) > 0 {
				withProps = append(withProps, "partitioned_by = "+formatAthenaStringArray(partCols))
			}
			if len(task.Athena.BucketedBy) > 0 && task.Athena.BucketCount > 0 {
				withProps = append(
					withProps,
					"bucketed_by = "+formatAthenaStringArray(task.Athena.BucketedBy),
					fmt.Sprintf("bucket_count = %d", task.Athena.BucketCount),
				)
			}
			withProps = append(withProps, buildSortedAthenaWithProperties(task.Athena.TableProperties)...)
		} else {
			withProps = append(
				withProps,
				"table_type='ICEBERG'",
				"is_external=false",
				fmt.Sprintf("location='%s/%s'", effectiveLoc, tempTableName),
			)
			if format := strings.ToUpper(strings.TrimSpace(task.Athena.Format)); format != "" {
				withProps = append(withProps, fmt.Sprintf("format='%s'", format))
			}
			if comp := strings.ToUpper(strings.TrimSpace(task.Athena.WriteCompression)); comp != "" {
				withProps = append(withProps, fmt.Sprintf("write_compression='%s'", comp))
			}
			if len(partCols) > 0 {
				withProps = append(withProps, "partitioning = "+formatAthenaStringArray(partCols))
			}
			withProps = append(withProps, buildSortedAthenaWithProperties(task.Athena.TableProperties)...)
		}

		stmts := []string{
			fmt.Sprintf("CREATE TABLE %s WITH (%s) AS %s", tempTableName, strings.Join(withProps, ", "), query),
			"DROP TABLE IF EXISTS " + task.Name,
			fmt.Sprintf("ALTER TABLE %s RENAME TO %s", tempTableName, task.Name),
		}
		return append(stmts, buildAthenaMaintenanceStatements(task)...), nil
	}
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string, location string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for time_interval strategy")
	}
	if asset.Materialization.TimeGranularity == "" {
		return nil, errors.New("time_granularity is required for time_interval strategy")
	}
	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp && asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return nil, errors.New("time_granularity must be either 'date', or 'timestamp'")
	}

	timePrefix := "timestamp"
	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
		timePrefix = "date"
	}

	queries := []string{
		fmt.Sprintf(`DELETE FROM %s WHERE %s BETWEEN %s '%s' AND %s '%s'`,
			asset.Name,
			asset.Materialization.IncrementalKey,
			timePrefix,
			startVar,
			timePrefix,
			endVar),
		fmt.Sprintf(`INSERT INTO %s %s`,
			asset.Name, query),
	}

	return append(queries, buildAthenaMaintenanceStatements(asset)...), nil
}

func buildDDLQuery(asset *pipeline.Asset, query string, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())
		if col.Description != "" {
			desc := strings.ReplaceAll(col.Description, `'`, `''`)
			def += fmt.Sprintf(" COMMENT '%s'", desc)
		}
		columnDefs = append(columnDefs, def)
	}

	effectiveLoc := resolveAthenaLocation(asset, location)
	partCols := effectivePartitionColumns(asset)
	partitionedBy := ""
	if len(partCols) > 0 {
		partitionedBy = fmt.Sprintf("\nPARTITIONED BY (%s)", strings.Join(partCols, ", "))
	}

	if resolveAthenaTableType(asset) == "hive" {
		format := strings.ToUpper(strings.TrimSpace(asset.Athena.Format))
		if format == "" {
			format = "PARQUET"
		}
		clusteredBy := ""
		if len(asset.Athena.BucketedBy) > 0 && asset.Athena.BucketCount > 0 {
			clusteredBy = fmt.Sprintf("\nCLUSTERED BY (%s) INTO %d BUCKETS", strings.Join(asset.Athena.BucketedBy, ", "), asset.Athena.BucketCount)
		}
		props := make(map[string]string, len(asset.Athena.TableProperties)+1)
		for k, v := range asset.Athena.TableProperties {
			props[k] = v
		}
		if comp := strings.ToUpper(strings.TrimSpace(asset.Athena.WriteCompression)); comp != "" {
			if _, exists := props["parquet.compression"]; !exists && format == "PARQUET" {
				props["parquet.compression"] = comp
			} else if _, exists := props["orc.compress"]; !exists && format == "ORC" {
				props["orc.compress"] = comp
			}
		}
		tblPropsClause := ""
		if len(props) > 0 {
			keys := make([]string, 0, len(props))
			for k := range props {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			pairs := make([]string, 0, len(keys))
			for _, k := range keys {
				pairs = append(pairs, fmt.Sprintf("'%s'='%s'", escapeAthenaString(k), escapeAthenaString(props[k])))
			}
			tblPropsClause = "\nTBLPROPERTIES(" + strings.Join(pairs, ", ") + ")"
		}
		ddlQuery := fmt.Sprintf(
			"CREATE EXTERNAL TABLE IF NOT EXISTS %s (\n"+
				"%s\n"+
				")%s%s\nSTORED AS %s\nLOCATION '%s/%s'%s",
			asset.Name,
			strings.Join(columnDefs, ",\n"),
			partitionedBy,
			clusteredBy,
			format,
			effectiveLoc,
			asset.Name,
			tblPropsClause,
		)
		return []string{ddlQuery}, nil
	}

	tblProps := []string{"'table_type'='ICEBERG'"}
	if format := strings.ToUpper(strings.TrimSpace(asset.Athena.Format)); format != "" {
		tblProps = append(tblProps, fmt.Sprintf("'format'='%s'", format))
	}
	if comp := strings.ToUpper(strings.TrimSpace(asset.Athena.WriteCompression)); comp != "" {
		tblProps = append(tblProps, fmt.Sprintf("'write_compression'='%s'", comp))
	}
	if len(asset.Athena.TableProperties) > 0 {
		keys := make([]string, 0, len(asset.Athena.TableProperties))
		for k := range asset.Athena.TableProperties {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			tblProps = append(tblProps, fmt.Sprintf("'%s'='%s'", escapeAthenaString(k), escapeAthenaString(asset.Athena.TableProperties[k])))
		}
	}

	ddlQuery := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n"+
			"%s\n"+
			")"+
			"%s"+
			"\nLOCATION '%s/%s'"+
			"\nTBLPROPERTIES(%s)",
		asset.Name,
		strings.Join(columnDefs, ",\n"),
		partitionedBy,
		effectiveLoc,
		asset.Name,
		strings.Join(tblProps, ", "),
	)

	return []string{ddlQuery}, nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	query = strings.TrimSuffix(query, ";")

	var (
		primaryKeys = make([]string, 0, 4)
		userCols    = make([]string, 0, 12)
		nonPKCols   = make([]string, 0, 12)
	)

	incrementalKey := asset.Materialization.IncrementalKey

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return nil, fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		} else {
			nonPKCols = append(nonPKCols, col.Name)
		}
		userCols = append(userCols, col.Name)
	}

	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}

	location = resolveAthenaLocation(asset, location)
	var partitionBy string
	if partCols := effectivePartitionColumns(asset); len(partCols) > 0 {
		partitionBy = ", partitioning = " + formatAthenaStringArray(partCols)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	onConds := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		onConds[i] = fmt.Sprintf("t.%s = s.%s", pk, pk)
	}
	joinCondition := strings.Join(onConds, " AND ")

	sourcePKCols := make([]string, len(primaryKeys))
	targetPKCols := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		sourcePKCols[i] = "s." + pk
		targetPKCols[i] = "t." + pk
	}

	changeConditions := make([]string, 0, len(nonPKCols))
	for _, col := range nonPKCols {
		changeConditions = append(changeConditions, fmt.Sprintf("t.%s != s.%s", col, col))
	}
	changeCondition := ""
	if len(changeConditions) > 0 {
		changeCondition = strings.Join(changeConditions, " OR ")
	}

	userColList := strings.Join(userCols, ", ")
	allCols := append([]string{}, userCols...)
	allCols = append(allCols, "_valid_from", "_valid_until", "_is_current")
	allColList := strings.Join(allCols, ", ")

	toKeepSelectCols := make([]string, 0, len(userCols)+3)
	for _, col := range userCols {
		toKeepSelectCols = append(toKeepSelectCols, "t."+col)
	}

	toInsertSelectCols := make([]string, 0, len(userCols)+3)
	for _, col := range userCols {
		toInsertSelectCols = append(toInsertSelectCols, fmt.Sprintf("s.%s AS %s", col, col))
	}

	validFromExpr := "(SELECT now FROM time_now)"
	validUntilUpdateExpr := "(SELECT now FROM time_now)"
	if incrementalKey != "" {
		validFromExpr = fmt.Sprintf("with_timezone(CAST(s.%s AS TIMESTAMP), 'UTC')", incrementalKey)
		validUntilUpdateExpr = fmt.Sprintf("with_timezone(CAST(s.%s AS TIMESTAMP), 'UTC')", incrementalKey)
	}

	sqlLines := []string{
		fmt.Sprintf("CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s'%s) AS", tempTableName, location, tempTableName, partitionBy),
		"WITH",
		"time_now AS (",
		"\tSELECT CURRENT_TIMESTAMP AS now",
		"),",
		"source AS (",
		fmt.Sprintf("\tSELECT %s,", userColList),
		"\tTRUE as _matched_by_source",
		"\tFROM (" + strings.TrimSpace(query),
		"\t)",
		"),",
		"target AS (",
		fmt.Sprintf("\tSELECT %s,", allColList),
		"\tTRUE as _matched_by_target FROM " + asset.Name,
		"),",
		"current_data AS (",
		fmt.Sprintf("\tSELECT %s, _matched_by_target", allColList),
		"\tFROM target as t",
		"\tWHERE _is_current = TRUE",
		"),",
		"--current or updated (expired) existing rows from target",
		"to_keep AS (",
		fmt.Sprintf("\tSELECT %s,", strings.Join(toKeepSelectCols, ", ")),
		"\tt._valid_from,",
		"\t\tCASE",
		fmt.Sprintf("\t\t\tWHEN _matched_by_source IS NOT NULL AND (%s) THEN %s", changeCondition, validUntilUpdateExpr),
		"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)",
		"\t\t\tELSE t._valid_until",
		"\t\tEND AS _valid_until,",
		"\t\tCASE",
		fmt.Sprintf("\t\t\tWHEN _matched_by_source IS NOT NULL AND (%s) THEN FALSE", changeCondition),
		"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE",
		"\t\t\tELSE t._is_current",
		"\t\tEND AS _is_current",
		"\tFROM target t",
		fmt.Sprintf("\tLEFT JOIN source s ON (%s) AND t._is_current = TRUE", joinCondition),
		"),",
		"--new/updated rows from source",
		"to_insert AS (",
		fmt.Sprintf("\tSELECT %s,", strings.Join(toInsertSelectCols, ", ")),
		fmt.Sprintf("\t%s AS _valid_from,", validFromExpr),
		"\twith_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,",
		"\tTRUE AS _is_current",
		"\tFROM source s",
		fmt.Sprintf("\tLEFT JOIN current_data t ON (%s)", joinCondition),
		fmt.Sprintf("\tWHERE (_matched_by_target IS NULL) OR (%s)", changeCondition),
		")",
		fmt.Sprintf("SELECT %s FROM to_keep", allColList),
		"UNION ALL",
		fmt.Sprintf("SELECT %s FROM to_insert;", allColList),
	}
	createQuery := strings.Join(sqlLines, "\n")
	return []string{
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS " + asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	}, nil
}

func buildSCD2ByColumnFullRefresh(asset *pipeline.Asset, query, location string) ([]string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	location = resolveAthenaLocation(asset, location)
	var partitionBy string
	if partCols := effectivePartitionColumns(asset); len(partCols) > 0 {
		partitionBy = ", partitioning = " + formatAthenaStringArray(partCols)
	} else {
		partitionBy = ", partitioning = ARRAY['_valid_from']"
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	validFromExpr := "CURRENT_TIMESTAMP"
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = fmt.Sprintf("with_timezone(CAST(src.%s AS TIMESTAMP), 'UTC')", asset.Materialization.IncrementalKey)
	}

	createQuery := fmt.Sprintf(
		"CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s'%s) AS\n"+
			"SELECT %s,\n"+
			"%s AS _valid_from,\n"+
			"with_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src",
		tempTableName,
		location,
		tempTableName,
		partitionBy,
		strings.Join(srcCols, ", "),
		validFromExpr,
		strings.TrimSpace(query),
	)

	return []string{
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS " + asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	}, nil
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	query = strings.TrimSuffix(query, ";")

	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for SCD2_by_time strategy")
	}

	incrementalKey := asset.Materialization.IncrementalKey

	var (
		primaryKeys = make([]string, 0, 4)
		userCols    = make([]string, 0, 12)
	)

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return nil, fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.Name == asset.Materialization.IncrementalKey {
			lcType := strings.ToLower(col.Type)
			if !strings.Contains(lcType, "timestamp") && lcType != "date" {
				return nil, errors.New("incremental_key must be TIMESTAMP or DATE in SCD2_by_time strategy")
			}
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
		userCols = append(userCols, col.Name)
	}

	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}

	location = resolveAthenaLocation(asset, location)
	var partitionBy string
	if partCols := effectivePartitionColumns(asset); len(partCols) > 0 {
		partitionBy = ", partitioning = " + formatAthenaStringArray(partCols)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	// Build join conditions for primary keys
	onConds := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		onConds[i] = fmt.Sprintf("t.%s = s.%s", pk, pk)
	}
	joinCondition := strings.Join(onConds, " AND ")

	changeCondition := fmt.Sprintf("with_timezone(CAST(s.%s AS TIMESTAMP), 'UTC') > t._valid_from", incrementalKey)

	// Build user column list for SELECTs
	userColList := strings.Join(userCols, ", ")
	allCols := append([]string{}, userCols...)
	allCols = append(allCols, "_valid_from", "_valid_until", "_is_current")
	allColList := strings.Join(allCols, ", ")

	// to_keep SELECT
	toKeepSelectCols := make([]string, 0, len(userCols)+3)
	for _, col := range userCols {
		toKeepSelectCols = append(toKeepSelectCols, "t."+col)
	}

	// to_insert SELECT
	toInsertSelectCols := make([]string, 0, len(userCols)+3)
	for _, col := range userCols {
		toInsertSelectCols = append(toInsertSelectCols, fmt.Sprintf("s.%s AS %s", col, col))
	}

	// Build the SQL using array formatting
	sqlLines := []string{
		fmt.Sprintf("CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s'%s) AS", tempTableName, location, tempTableName, partitionBy),
		"WITH",
		"time_now AS (",
		"\tSELECT CURRENT_TIMESTAMP AS now",
		"),",
		"source AS (",
		fmt.Sprintf("\tSELECT %s,", userColList),
		"\tTRUE as _matched_by_source",
		"\tFROM (" + strings.TrimSpace(query),
		"\t)",
		"),",
		"target AS (",
		fmt.Sprintf("\tSELECT %s,", allColList),
		"\tTRUE as _matched_by_target FROM " + asset.Name,
		"),",
		"current_data AS (",
		fmt.Sprintf("\tSELECT %s, _matched_by_target", allColList),
		"\tFROM target as t",
		"\tWHERE _is_current = TRUE",
		"),",
		"--current or updated (expired) existing rows from target",
		"to_keep AS (",
		fmt.Sprintf("\tSELECT %s,", strings.Join(toKeepSelectCols, ", ")),
		"\tt._valid_from,",
		"\t\tCASE",
		fmt.Sprintf("\t\t\tWHEN _matched_by_source IS NOT NULL AND (%s) THEN with_timezone(CAST(s.%s AS TIMESTAMP), 'UTC')", changeCondition, incrementalKey),
		"\t\t\tWHEN _matched_by_source IS NULL AND t._is_current THEN (SELECT now FROM time_now)",
		"\t\t\tELSE t._valid_until",
		"\t\tEND AS _valid_until,",
		"\t\tCASE",
		fmt.Sprintf("\t\t\tWHEN _matched_by_source IS NOT NULL AND (%s) THEN FALSE", changeCondition),
		"\t\t\tWHEN _matched_by_source IS NULL THEN FALSE",
		"\t\t\tELSE t._is_current",
		"\t\tEND AS _is_current",
		"\tFROM target t",
		fmt.Sprintf("\tLEFT JOIN source s ON (%s) AND t._is_current = TRUE", joinCondition),
		"),",
		"--new/updated rows from source",
		"to_insert AS (",
		fmt.Sprintf("\tSELECT %s,", strings.Join(toInsertSelectCols, ", ")),
		fmt.Sprintf("\twith_timezone(CAST(s.%s AS TIMESTAMP), 'UTC') AS _valid_from,", incrementalKey),
		"\twith_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,",
		"\tTRUE AS _is_current",
		"\tFROM source s",
		fmt.Sprintf("\tLEFT JOIN current_data t ON (%s)", joinCondition),
		fmt.Sprintf("\tWHERE (_matched_by_target IS NULL) OR (%s)", changeCondition),
		")",
		fmt.Sprintf("SELECT %s FROM to_keep", allColList),
		"UNION ALL",
		fmt.Sprintf("SELECT %s FROM to_insert;", allColList),
	}
	// Join all lines into a single string
	createQuery := strings.Join(sqlLines, "\n")
	return []string{
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS " + asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	}, nil
}

func buildSCD2ByTimeFullRefresh(asset *pipeline.Asset, query, location string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for SCD2 strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'SCD2_by_time' requires the `primary_key` field to be set on at least one column")
	}

	location = resolveAthenaLocation(asset, location)
	var partitionBy string
	if partCols := effectivePartitionColumns(asset); len(partCols) > 0 {
		partitionBy = ", partitioning = " + formatAthenaStringArray(partCols)
	} else {
		// Default partitioning for SCD2 by time
		partitionBy = ", partitioning = ARRAY['_valid_from']"
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	createQuery := fmt.Sprintf(
		"CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s'%s) AS\n"+
			"SELECT %s,\n"+
			"with_timezone(CAST(src.%s AS TIMESTAMP), 'UTC') AS _valid_from,\n"+
			"with_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src",
		tempTableName,
		location,
		tempTableName,
		partitionBy,
		strings.Join(srcCols, ", "),
		asset.Materialization.IncrementalKey,
		strings.TrimSpace(query),
	)

	return []string{
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS " + asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	}, nil
}
