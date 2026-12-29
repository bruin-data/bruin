package athena

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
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

// validAthenaIcebergFormats lists the data file formats Athena can write for Iceberg tables.
var validAthenaIcebergFormats = map[string]bool{
	"PARQUET": true,
	"ORC":     true,
	"AVRO":    true,
}

// athenaIcebergOnlyStrategies issue MERGE/DELETE statements or rebuild the table as Iceberg,
// so they cannot run against Hive tables.
var athenaIcebergOnlyStrategies = map[pipeline.MaterializationStrategy]bool{
	pipeline.MaterializationStrategyDeleteInsert:   true,
	pipeline.MaterializationStrategyTruncateInsert: true,
	pipeline.MaterializationStrategyMerge:          true,
	pipeline.MaterializationStrategyTimeInterval:   true,
	pipeline.MaterializationStrategySCD2ByColumn:   true,
	pipeline.MaterializationStrategySCD2ByTime:     true,
}

func escapeAthenaString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

const (
	tableTypeIceberg = "iceberg"
	tableTypeHive    = "hive"
)

func resolveAthenaTableType(asset *pipeline.Asset) string {
	tt := strings.ToLower(strings.TrimSpace(asset.Athena.TableType))
	if tt == "" {
		return tableTypeIceberg
	}
	return tt
}

// resolveAthenaLocation returns the asset location (or the connection default) without a trailing
// slash, escaped for use inside a single-quoted SQL string literal.
func resolveAthenaLocation(asset *pipeline.Asset, defaultLocation string) string {
	loc := strings.TrimSpace(asset.Athena.Location)
	if loc == "" {
		loc = strings.TrimSpace(defaultLocation)
	}
	return escapeAthenaString(strings.TrimRight(loc, "/"))
}

func effectivePartitionColumns(asset *pipeline.Asset) []string {
	pb := strings.TrimSpace(asset.Materialization.PartitionBy)
	if pb == "" {
		return nil
	}
	return splitTopLevelPartitionExprs(pb)
}

// splitTopLevelPartitionExprs splits comma-separated partition columns or Iceberg
// transform expressions (such as "bucket(16, user_id), day(order_ts)") while
// ignoring commas nested inside parentheses or quotes.
func splitTopLevelPartitionExprs(raw string) []string {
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

	if err := ValidateEngine(cfg.Engine); err != nil {
		return err
	}

	if asset.Materialization.Type == pipeline.MaterializationTypeView {
		if cfg.TableType != "" || cfg.Format != "" || cfg.WriteCompression != "" ||
			len(cfg.BucketedBy) > 0 || cfg.BucketCount != 0 ||
			len(cfg.TableProperties) > 0 || (cfg.Optimize != nil && *cfg.Optimize) || (cfg.Vacuum != nil && *cfg.Vacuum) {
			return errors.New("table options under athena are not supported for views")
		}
		return nil
	}

	if IsDuckDBEngine(asset) {
		return validateDuckDBTableOptions(asset)
	}

	if tt := strings.ToLower(strings.TrimSpace(cfg.TableType)); tt != "" && tt != tableTypeIceberg && tt != tableTypeHive {
		return fmt.Errorf("athena.table_type must be 'iceberg' or 'hive', got %q", cfg.TableType)
	}
	tableType := resolveAthenaTableType(asset)

	if f := strings.ToUpper(strings.TrimSpace(cfg.Format)); f != "" {
		if !validAthenaFormats[f] {
			return fmt.Errorf("athena.format %q is not supported; supported formats are PARQUET, ORC, AVRO, JSON, TEXTFILE", cfg.Format)
		}
		if tableType == tableTypeIceberg && !validAthenaIcebergFormats[f] {
			return fmt.Errorf("athena.format %q is not supported for Iceberg tables; supported formats are PARQUET, ORC, AVRO", cfg.Format)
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

	if (len(cfg.BucketedBy) > 0 || cfg.BucketCount > 0) && tableType != tableTypeHive {
		return errors.New("athena.bucketed_by and athena.bucket_count are only supported when athena.table_type is 'hive'")
	}
	if ((cfg.Optimize != nil && *cfg.Optimize) || (cfg.Vacuum != nil && *cfg.Vacuum)) && tableType != tableTypeIceberg {
		return errors.New("athena.optimize and athena.vacuum are only supported for Iceberg tables")
	}
	if (len(cfg.BucketedBy) > 0 || cfg.BucketCount > 0) && asset.Materialization.Strategy == pipeline.MaterializationStrategyAppend {
		return errors.New("athena.bucketed_by and athena.bucket_count are not supported with the append strategy; Athena cannot INSERT INTO bucketed Hive tables")
	}
	if tableType == tableTypeHive && athenaIcebergOnlyStrategies[asset.Materialization.Strategy] {
		return fmt.Errorf("materialization strategy %s is not supported when athena.table_type is 'hive'; Athena supports it only for Iceberg tables", asset.Materialization.Strategy)
	}
	if tableType == tableTypeHive && asset.Materialization.Strategy == pipeline.MaterializationStrategyDDL {
		if _, _, err := splitHiveDDLColumns(asset, effectivePartitionColumns(asset)); err != nil {
			return err
		}
	}

	return nil
}

// splitHiveDDLColumns returns the regular and partition column definitions for a Hive DDL table.
// Hive declares partition columns, with their types, only in PARTITIONED BY.
func splitHiveDDLColumns(asset *pipeline.Asset, partCols []string) ([]string, []string, error) {
	columnsByName := make(map[string]pipeline.Column, len(asset.Columns))
	for _, col := range asset.Columns {
		columnsByName[strings.ToLower(col.Name)] = col
	}

	isPartition := make(map[string]bool, len(partCols))
	partitionDefs := make([]string, 0, len(partCols))
	for _, name := range partCols {
		col, ok := columnsByName[strings.ToLower(name)]
		if !ok || strings.TrimSpace(col.Type) == "" {
			return nil, nil, fmt.Errorf("athena hive ddl requires partition column %q to be declared in columns with a type", name)
		}
		isPartition[strings.ToLower(name)] = true
		partitionDefs = append(partitionDefs, athenaDDLColumnDef(col))
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		if isPartition[strings.ToLower(col.Name)] {
			continue
		}
		columnDefs = append(columnDefs, athenaDDLColumnDef(col))
	}
	if len(partitionDefs) > 0 && len(columnDefs) == 0 {
		return nil, nil, errors.New("athena hive ddl requires at least one non-partition column")
	}
	return columnDefs, partitionDefs, nil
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

// withAthenaMaintenance appends the asset's OPTIMIZE/VACUUM statements after the given statements.
func withAthenaMaintenance(asset *pipeline.Asset, stmts ...string) []string {
	maintenance := buildAthenaMaintenanceStatements(asset)
	out := make([]string, 0, len(stmts)+len(maintenance))
	out = append(out, stmts...)
	return append(out, maintenance...)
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
		out = append(out, fmt.Sprintf("%s=%s", k, athenaCTASPropertyValue(k, props[k])))
	}
	return out
}

// athenaCTASNumericProperties are the CTAS WITH properties Athena types as numbers; every other
// property, including delimiters such as field_delimiter, is a string even when it looks numeric.
var athenaCTASNumericProperties = map[string]bool{
	"bucket_count":                              true,
	"compression_level":                         true,
	"vacuum_min_snapshots_to_keep":              true,
	"vacuum_max_snapshot_age_seconds":           true,
	"vacuum_max_metadata_files_to_keep":         true,
	"optimize_rewrite_min_data_file_size_bytes": true,
	"optimize_rewrite_max_data_file_size_bytes": true,
	"optimize_rewrite_data_file_threshold":      true,
	"optimize_rewrite_delete_file_threshold":    true,
}

// athenaCTASBooleanProperties are the CTAS WITH properties Athena types as booleans.
var athenaCTASBooleanProperties = map[string]bool{
	"is_external": true,
}

// athenaCTASPropertyValue formats a CTAS WITH property value, choosing its type from the property
// name: known numeric and boolean properties are emitted as literals when the value parses as one,
// and everything else is a quoted string.
func athenaCTASPropertyValue(key, value string) string {
	name := strings.ToLower(strings.TrimSpace(key))
	trimmed := strings.TrimSpace(value)
	if athenaCTASNumericProperties[name] {
		if _, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
			return trimmed
		}
	}
	if athenaCTASBooleanProperties[name] {
		if b, err := strconv.ParseBool(trimmed); err == nil {
			return strconv.FormatBool(b)
		}
	}
	return fmt.Sprintf("'%s'", escapeAthenaString(value))
}

// buildAthenaCTASWithProperties builds the WITH (...) properties of a CTAS statement that writes
// tempTableName under location, honoring the asset's table type and storage settings.
// location must already be resolved and escaped via resolveAthenaLocation.
func buildAthenaCTASWithProperties(asset *pipeline.Asset, location, tempTableName string, partCols []string) []string {
	cfg := asset.Athena
	var props []string
	if resolveAthenaTableType(asset) == tableTypeHive {
		format := strings.ToUpper(strings.TrimSpace(cfg.Format))
		if format == "" {
			format = "PARQUET"
		}
		props = append(
			props,
			"table_type='HIVE'",
			fmt.Sprintf("format='%s'", format),
			fmt.Sprintf("external_location='%s/%s'", location, tempTableName),
		)
		if comp := strings.ToUpper(strings.TrimSpace(cfg.WriteCompression)); comp != "" {
			props = append(props, fmt.Sprintf("write_compression='%s'", comp))
		}
		if len(partCols) > 0 {
			props = append(props, "partitioned_by = "+formatAthenaStringArray(partCols))
		}
		if len(cfg.BucketedBy) > 0 && cfg.BucketCount > 0 {
			props = append(
				props,
				"bucketed_by = "+formatAthenaStringArray(cfg.BucketedBy),
				fmt.Sprintf("bucket_count = %d", cfg.BucketCount),
			)
		}
		return append(props, buildSortedAthenaWithProperties(cfg.TableProperties)...)
	}

	props = append(
		props,
		"table_type='ICEBERG'",
		"is_external=false",
		fmt.Sprintf("location='%s/%s'", location, tempTableName),
	)
	if format := strings.ToUpper(strings.TrimSpace(cfg.Format)); format != "" {
		props = append(props, fmt.Sprintf("format='%s'", format))
	}
	if comp := strings.ToUpper(strings.TrimSpace(cfg.WriteCompression)); comp != "" {
		props = append(props, fmt.Sprintf("write_compression='%s'", comp))
	}
	if len(partCols) > 0 {
		props = append(props, "partitioning = "+formatAthenaStringArray(partCols))
	}
	return append(props, buildSortedAthenaWithProperties(cfg.TableProperties)...)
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
	insert, err := byname.InsertInto(asset, query)
	if err != nil {
		return nil, err
	}
	return withAthenaMaintenance(asset, insert), nil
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
	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return nil, err
	}

	if IsDuckDBEngine(task) {
		effectiveLoc, err = requireAthenaTableLocation(task, location)
		if err != nil {
			return nil, err
		}
		return []string{
			buildDuckDBTempCTAS(tempTableName, effectiveLoc, query),
			fmt.Sprintf("\nDELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
			insert,
			"DROP TABLE IF EXISTS " + tempTableName,
		}, nil
	}

	return withAthenaMaintenance(
		task,
		fmt.Sprintf("CREATE TABLE %s WITH (table_type='ICEBERG', is_external=false, location='%s/%s') AS %s\n", tempTableName, effectiveLoc, tempTableName, query),
		fmt.Sprintf("\nDELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s)", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
		insert,
		"DROP TABLE IF EXISTS "+tempTableName,
	), nil
}

func buildTruncateInsertQuery(task *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}
	insert, err := byname.InsertInto(task, query)
	if err != nil {
		return nil, err
	}
	// Athena doesn't support TRUNCATE for external tables, use DELETE instead
	return withAthenaMaintenance(
		task,
		"DELETE FROM "+task.Name,
		insert,
	), nil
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
	columnNames, err := byname.WriteColumns(asset) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return nil, err
	}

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

	return withAthenaMaintenance(asset, strings.Join(queries, " ")), nil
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
		if IsDuckDBEngine(task) {
			return buildDuckDBCreateReplaceQuery(task, query, location)
		}

		query = strings.TrimSuffix(query, ";")

		tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
		withProps := buildAthenaCTASWithProperties(task, resolveAthenaLocation(task, location), tempTableName, effectivePartitionColumns(task))

		return withAthenaMaintenance(
			task,
			fmt.Sprintf("CREATE TABLE %s WITH (%s) AS %s", tempTableName, strings.Join(withProps, ", "), query),
			"DROP TABLE IF EXISTS "+task.Name,
			fmt.Sprintf("ALTER TABLE %s RENAME TO %s", tempTableName, task.Name),
		), nil
	}
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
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

	insert, err := byname.InsertInto(asset, query)
	if err != nil {
		return nil, err
	}

	return withAthenaMaintenance(
		asset,
		fmt.Sprintf(`DELETE FROM %s WHERE %s BETWEEN %s '%s' AND %s '%s'`,
			asset.Name,
			asset.Materialization.IncrementalKey,
			timePrefix,
			startVar,
			timePrefix,
			endVar),
		insert,
	), nil
}

func athenaDDLColumnDef(col pipeline.Column) string {
	def := fmt.Sprintf("%s %s", col.Name, col.SQLType())
	if col.Description != "" {
		def += fmt.Sprintf(" COMMENT '%s'", escapeAthenaString(col.Description))
	}
	return def
}

// athenaHiveStorageClause returns the ROW FORMAT / STORED AS clause for a Hive DDL table.
func athenaHiveStorageClause(format string) string {
	if format == "JSON" {
		// Athena has no `STORED AS JSON`; JSON tables use the Hive JSON SerDe over text files.
		return "\nROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'" +
			"\nSTORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'" +
			"\nOUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'"
	}
	return "\nSTORED AS " + format
}

func buildDDLQuery(asset *pipeline.Asset, query string, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	effectiveLoc := resolveAthenaLocation(asset, location)
	partCols := effectivePartitionColumns(asset)

	if IsDuckDBEngine(asset) {
		return buildDuckDBDDLQuery(asset, location, partCols)
	}

	if resolveAthenaTableType(asset) == tableTypeHive {
		ddl, err := buildHiveDDLQuery(asset, effectiveLoc, partCols)
		if err != nil {
			return nil, err
		}
		return []string{ddl}, nil
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		columnDefs = append(columnDefs, athenaDDLColumnDef(col))
	}

	partitionedBy := ""
	if len(partCols) > 0 {
		partitionedBy = fmt.Sprintf("\nPARTITIONED BY (%s)", strings.Join(partCols, ", "))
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

	return withAthenaMaintenance(asset, ddlQuery), nil
}

// buildHiveDDLQuery builds a CREATE EXTERNAL TABLE statement with partition columns moved out of
// the main column list into a typed PARTITIONED BY clause.
func buildHiveDDLQuery(asset *pipeline.Asset, effectiveLoc string, partCols []string) (string, error) {
	columnDefs, partitionDefs, err := splitHiveDDLColumns(asset, partCols)
	if err != nil {
		return "", err
	}

	partitionedBy := ""
	if len(partitionDefs) > 0 {
		partitionedBy = fmt.Sprintf("\nPARTITIONED BY (%s)", strings.Join(partitionDefs, ", "))
	}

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

	return fmt.Sprintf(
		"CREATE EXTERNAL TABLE IF NOT EXISTS %s (\n"+
			"%s\n"+
			")%s%s%s\nLOCATION '%s/%s'%s",
		asset.Name,
		strings.Join(columnDefs, ",\n"),
		partitionedBy,
		clusteredBy,
		athenaHiveStorageClause(format),
		effectiveLoc,
		asset.Name,
		tblPropsClause,
	), nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	query = strings.TrimSuffix(query, ";")

	var (
		primaryKeys = make([]string, 0, 4)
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
	}

	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}
	userCols, err := byname.WriteColumns(asset, byname.SCD2Columns...) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return nil, err
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	withProps := buildAthenaCTASWithProperties(asset, resolveAthenaLocation(asset, location), tempTableName, effectivePartitionColumns(asset))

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
		fmt.Sprintf("CREATE TABLE %s WITH (%s) AS", tempTableName, strings.Join(withProps, ", ")),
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
	return withAthenaMaintenance(
		asset,
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS "+asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	), nil
}

// scd2FullRefreshPartitionColumns defaults SCD2 full refreshes to partitioning by _valid_from.
func scd2FullRefreshPartitionColumns(asset *pipeline.Asset) []string {
	if partCols := effectivePartitionColumns(asset); len(partCols) > 0 {
		return partCols
	}
	return []string{"_valid_from"}
}

func buildSCD2ByColumnFullRefresh(asset *pipeline.Asset, query, location string) ([]string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	withProps := buildAthenaCTASWithProperties(asset, resolveAthenaLocation(asset, location), tempTableName, scd2FullRefreshPartitionColumns(asset))

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	validFromExpr := "CURRENT_TIMESTAMP"
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = fmt.Sprintf("with_timezone(CAST(src.%s AS TIMESTAMP), 'UTC')", asset.Materialization.IncrementalKey)
	}

	createQuery := fmt.Sprintf(
		"CREATE TABLE %s WITH (%s) AS\n"+
			"SELECT %s,\n"+
			"%s AS _valid_from,\n"+
			"with_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src",
		tempTableName,
		strings.Join(withProps, ", "),
		strings.Join(srcCols, ", "),
		validFromExpr,
		strings.TrimSpace(query),
	)

	return withAthenaMaintenance(
		asset,
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS "+asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	), nil
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query, location string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	query = strings.TrimSuffix(query, ";")

	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for SCD2_by_time strategy")
	}

	incrementalKey := asset.Materialization.IncrementalKey

	primaryKeys := make([]string, 0, 4)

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
	}

	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}
	userCols, err := byname.WriteColumns(asset, byname.SCD2Columns...) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return nil, err
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	withProps := buildAthenaCTASWithProperties(asset, resolveAthenaLocation(asset, location), tempTableName, effectivePartitionColumns(asset))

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
		fmt.Sprintf("CREATE TABLE %s WITH (%s) AS", tempTableName, strings.Join(withProps, ", ")),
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
	return withAthenaMaintenance(
		asset,
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS "+asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	), nil
}

func buildSCD2ByTimeFullRefresh(asset *pipeline.Asset, query, location string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for SCD2 strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'SCD2_by_time' requires the `primary_key` field to be set on at least one column")
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	withProps := buildAthenaCTASWithProperties(asset, resolveAthenaLocation(asset, location), tempTableName, scd2FullRefreshPartitionColumns(asset))

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	createQuery := fmt.Sprintf(
		"CREATE TABLE %s WITH (%s) AS\n"+
			"SELECT %s,\n"+
			"with_timezone(CAST(src.%s AS TIMESTAMP), 'UTC') AS _valid_from,\n"+
			"with_timezone(TIMESTAMP '9999-12-31 23:59:59', 'UTC') AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src",
		tempTableName,
		strings.Join(withProps, ", "),
		strings.Join(srcCols, ", "),
		asset.Materialization.IncrementalKey,
		strings.TrimSpace(query),
	)

	return withAthenaMaintenance(
		asset,
		strings.TrimSpace(createQuery),
		"\nDROP TABLE IF EXISTS "+asset.Name,
		fmt.Sprintf("\nALTER TABLE %s RENAME TO %s;", tempTableName, asset.Name),
	), nil
}

// AddColumnsSQL adds the query's new columns in one ALTER, in the DDL Athena runs ALTERs with: main's Hive generator
// writes the types (ROW as STRUCT, ARRAY(T) as ARRAY<T>), and any string as STRING, the only one Iceberg tables take.
// On Athena powered by DuckDB it emits one DuckDB-style ALTER TABLE ... ADD COLUMN IF NOT EXISTS per column.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	if IsDuckDBEngine(assetWithEngine(asset, db.GetEngine())) {
		return buildDuckDBAddColumnsSQL(asset, cols)
	}
	defs := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "hive")
		if err != nil {
			return nil, err
		}
		defs[i] = name + " " + athenaDDLType(col.Type)
	}
	return []string{fmt.Sprintf("ALTER TABLE %s ADD COLUMNS (%s)", asset.Name, strings.Join(defs, ", "))}, nil
}

func athenaDDLType(t string) string {
	dt := byname.ParseColumnType(t, "athena")
	if dt == nil {
		return t
	}
	if sqlengine.DataType_TEXT_TYPES.Has(dt.DTypeOf()) {
		return "STRING"
	}
	ddl, err := dt.SQL("hive", nil)
	if err != nil {
		return t
	}
	return ddl
}
