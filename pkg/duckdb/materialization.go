package duck

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

// Materializer wraps pipeline.Materializer to validate DuckDB options and prepend
// per-asset DuckDB session statements (extensions, settings, attach). It wraps
// hooks itself so pre-hooks run after the session setup and can use attachments.
type Materializer struct {
	*pipeline.Materializer
	Hoister pipeline.DeclareHoister
}

func NewMaterializer(fullRefresh bool) *Materializer {
	return &Materializer{
		Materializer: &pipeline.Materializer{
			MaterializationMap: matMap,
			FullRefresh:        fullRefresh,
		},
	}
}

// WrapsHooks tells callers not to wrap hooks around the rendered query again.
func (m *Materializer) WrapsHooks() bool {
	return true
}

func (m *Materializer) Render(asset *pipeline.Asset, query string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}

	rendered, err := m.Materializer.Render(asset, query)
	if err != nil {
		return "", err
	}
	rendered = pipeline.WrapHooks(rendered, asset.Hooks, m.Hoister, asset.Type)

	preamble := SessionPreamble(asset.DuckDB)
	if preamble == "" {
		return rendered, nil
	}
	return preamble + "\n" + rendered, nil
}

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
	},
	pipeline.MaterializationTypeExternal: {
		pipeline.MaterializationStrategyNone:           externalMaterializer,
		pipeline.MaterializationStrategyAppend:         errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace:  errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:   errorMaterializer,
		pipeline.MaterializationStrategyTruncateInsert: errorMaterializer,
		pipeline.MaterializationStrategyMerge:          errorMaterializer,
		pipeline.MaterializationStrategyTimeInterval:   errorMaterializer,
		pipeline.MaterializationStrategyDDL:            errorMaterializer,
		pipeline.MaterializationStrategySCD2ByTime:     errorMaterializer,
		pipeline.MaterializationStrategySCD2ByColumn:   errorMaterializer,
	},
	pipeline.MaterializationTypeTable: {
		pipeline.MaterializationStrategyNone:               buildCreateReplaceQuery,
		pipeline.MaterializationStrategyAppend:             buildAppendQuery,
		pipeline.MaterializationStrategyCreateReplace:      buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:       buildIncrementalQuery,
		pipeline.MaterializationStrategyTruncateInsert:     ansisql.BuildTruncateInsertQuery,
		pipeline.MaterializationStrategyMerge:              buildMergeQuery,
		pipeline.MaterializationStrategyTimeInterval:       buildTimeIntervalQuery,
		pipeline.MaterializationStrategyDDL:                buildDDLQuery,
		pipeline.MaterializationStrategySCD2ByTime:         buildSCD2ByTimeQuery,
		pipeline.MaterializationStrategySCD2ByColumn:       buildSCD2ByColumnQuery,
		pipeline.MaterializationStrategyDataVaultHub:       buildDataVaultHubQuery,
		pipeline.MaterializationStrategyDataVaultLink:      buildDataVaultLinkQuery,
		pipeline.MaterializationStrategyDataVaultSatellite: buildDataVaultSatelliteQuery,
	},
}

const (
	duckDBCurrentTimestamp = "CURRENT_TIMESTAMP"
	duckDBMaxTimestamp     = "TIMESTAMPTZ '9999-12-31 23:59:59+00'"
)

func duckDBTimestampWithTimeZone(expr, columnType string) string {
	lcType := strings.ToLower(columnType)
	if strings.Contains(lcType, "time zone") || strings.Contains(lcType, "timestamptz") {
		return fmt.Sprintf("CAST(%s AS TIMESTAMPTZ)", expr)
	}

	return fmt.Sprintf("CAST(%s AS TIMESTAMP) AT TIME ZONE 'UTC'", expr)
}

func duckDBIncrementalKeyType(asset *pipeline.Asset, strategy string) (string, error) {
	incrementalKey := asset.Materialization.IncrementalKey
	if incrementalKey == "" {
		return "", nil
	}

	col := asset.GetColumnWithName(incrementalKey)
	if col == nil {
		return "", fmt.Errorf("incremental_key column %s not found", incrementalKey)
	}

	lcType := strings.ToLower(col.Type)
	if !strings.Contains(lcType, "timestamp") && lcType != "date" {
		return "", fmt.Errorf("incremental_key must be TIMESTAMP or DATE in %s strategy", strategy)
	}

	return col.Type, nil
}

func errorMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return "", fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

var validDuckDBExternalFormats = map[string]bool{
	"PARQUET": true,
	"CSV":     true,
	"JSON":    true,
}

func escapeDuckDBString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// ValidateTableOptions validates DuckDB-specific asset configuration options so `bruin validate`
// and `bruin run` agree on which configurations are supported.
func ValidateTableOptions(asset *pipeline.Asset) error {
	if asset.DuckDB.IsZero() {
		return nil
	}

	cfg := asset.DuckDB
	for i, ext := range cfg.Extensions {
		if strings.TrimSpace(ext) == "" {
			return errors.Errorf("duckdb.extensions[%d] must not be empty", i)
		}
	}
	for k := range cfg.Settings {
		if strings.TrimSpace(k) == "" {
			return errors.New("duckdb.settings keys must not be empty")
		}
	}
	for i, att := range cfg.Attach {
		if strings.TrimSpace(att.Path) == "" {
			return errors.Errorf("duckdb.attach[%d].path is required", i)
		}
	}
	for k := range cfg.Options {
		if strings.TrimSpace(k) == "" {
			return errors.New("duckdb.options keys must not be empty")
		}
	}

	if asset.Materialization.Type != pipeline.MaterializationTypeExternal {
		if cfg.Location != "" || cfg.Format != "" || cfg.Delimiter != "" ||
			len(cfg.Options) > 0 || cfg.CreateView != nil {
			return errors.New("duckdb external export options (location, format, delimiter, options, create_view) are only supported with materialization.type: external")
		}
		return nil
	}

	format := strings.ToUpper(strings.TrimSpace(cfg.Format))
	if format == "" {
		format = "PARQUET"
	}
	if !validDuckDBExternalFormats[format] {
		return errors.Errorf("duckdb.format %q is not supported; supported formats are parquet, csv, json", cfg.Format)
	}
	if cfg.Delimiter != "" && format != "CSV" {
		return errors.New("duckdb.delimiter is only supported when duckdb.format is 'csv'")
	}

	return nil
}

func formatDuckDBOptionValue(val string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "''"
	}
	lower := strings.ToLower(trimmed)
	if lower == "true" || lower == "false" {
		return lower
	}
	if _, err := strconv.ParseFloat(trimmed, 64); err == nil {
		return trimmed
	}
	if (strings.HasPrefix(trimmed, "'") && strings.HasSuffix(trimmed, "'")) ||
		(strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")")) {
		return trimmed
	}
	return fmt.Sprintf("'%s'", escapeDuckDBString(trimmed))
}

// SessionPreamble returns the per-asset DuckDB session statements (INSTALL/LOAD,
// SET, ATTACH). Every query runs on a fresh session, so these must be prepended
// to each script that depends on them, including schema creation.
func SessionPreamble(cfg pipeline.DuckDBConfig) string {
	var stmts []string

	for _, ext := range cfg.Extensions {
		name := strings.TrimSpace(ext)
		if name == "" {
			continue
		}
		stmts = append(stmts, fmt.Sprintf("INSTALL %s;", name), fmt.Sprintf("LOAD %s;", name))
	}

	if len(cfg.Settings) > 0 {
		keys := make([]string, 0, len(cfg.Settings))
		for k := range cfg.Settings {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			stmts = append(stmts, fmt.Sprintf("SET %s = %s;", k, formatDuckDBOptionValue(cfg.Settings[k])))
		}
	}

	for _, att := range cfg.Attach {
		stmt := fmt.Sprintf("ATTACH IF NOT EXISTS '%s'", escapeDuckDBString(strings.TrimSpace(att.Path)))
		if alias := strings.TrimSpace(att.Alias); alias != "" {
			stmt += " AS " + alias
		}
		var opts []string
		if t := strings.TrimSpace(att.Type); t != "" {
			opts = append(opts, "TYPE "+strings.ToUpper(t))
		}
		if att.ReadOnly {
			opts = append(opts, "READ_ONLY")
		}
		if len(opts) > 0 {
			stmt += " (" + strings.Join(opts, ", ") + ")"
		}
		stmts = append(stmts, stmt+";")
	}

	return strings.Join(stmts, "\n")
}

// CreatesRelation reports whether running the asset creates a table or view.
// External exports only write files unless duckdb.create_view is enabled.
func CreatesRelation(asset *pipeline.Asset) bool {
	switch asset.Materialization.Type {
	case pipeline.MaterializationTypeNone:
		return false
	case pipeline.MaterializationTypeExternal:
		return asset.DuckDB.CreateView != nil && *asset.DuckDB.CreateView
	default:
		return true
	}
}

func externalMaterializer(asset *pipeline.Asset, query string) (string, error) {
	cfg := asset.DuckDB
	format := strings.ToUpper(strings.TrimSpace(cfg.Format))
	if format == "" {
		format = "PARQUET"
	}
	formatLower := strings.ToLower(format)

	location := strings.TrimSpace(cfg.Location)
	if location == "" {
		location = asset.Name + "." + formatLower
	}

	copyOpts := []string{"FORMAT " + format}
	if cfg.Delimiter != "" {
		copyOpts = append(copyOpts, fmt.Sprintf("DELIMITER '%s'", escapeDuckDBString(cfg.Delimiter)))
	}

	var partitionCols []string
	if pb := strings.TrimSpace(asset.Materialization.PartitionBy); pb != "" {
		for _, part := range strings.Split(pb, ",") {
			if col := strings.TrimSpace(part); col != "" {
				partitionCols = append(partitionCols, col)
			}
		}
	}
	if len(partitionCols) > 0 {
		copyOpts = append(copyOpts, fmt.Sprintf("PARTITION_BY (%s)", strings.Join(partitionCols, ", ")))
	}

	if len(cfg.Options) > 0 {
		keys := make([]string, 0, len(cfg.Options))
		for k := range cfg.Options {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			copyOpts = append(copyOpts, fmt.Sprintf("%s %s", strings.ToUpper(strings.TrimSpace(k)), formatDuckDBOptionValue(cfg.Options[k])))
		}
	}

	trimmedQuery := strings.TrimSuffix(strings.TrimSpace(query), ";")
	copyStmt := fmt.Sprintf(
		"COPY (%s) TO '%s' (%s);",
		trimmedQuery,
		escapeDuckDBString(location),
		strings.Join(copyOpts, ", "),
	)

	if cfg.CreateView != nil && *cfg.CreateView {
		readFunc := "read_" + formatLower
		readPath := location
		readArgs := ""
		if len(partitionCols) > 0 {
			if !strings.Contains(readPath, "*") {
				readPath = strings.TrimRight(readPath, "/") + "/**/*." + formatLower
			}
			readArgs = ", hive_partitioning = true"
		}
		viewStmt := fmt.Sprintf(
			"CREATE OR REPLACE VIEW %s AS SELECT * FROM %s('%s'%s);",
			asset.Name,
			readFunc,
			escapeDuckDBString(readPath),
			readArgs,
		)
		return copyStmt + "\n" + viewStmt, nil
	}

	return copyStmt, nil
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", asset.Name, query), nil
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
	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return "", err
	}

	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf("CREATE TEMP TABLE %s AS %s", tempTableName, strings.TrimSuffix(query, ";")),
		ansisql.BuildIncrementalDelete(task.Name, fmt.Sprintf("%s in (SELECT DISTINCT %s FROM %s)", mat.IncrementalKey, mat.IncrementalKey, tempTableName), mat.IncrementalPredicate),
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
	query = strings.TrimSuffix(query, ";")
	columnNames, err := byname.WriteColumns(asset)
	if err != nil {
		return "", err
	}

	onConditions := make([]string, 0, len(primaryKeys))
	for _, pk := range primaryKeys {
		// Plain equality never matches NULL keys, which would insert those rows again on every run.
		onConditions = append(onConditions, fmt.Sprintf("target.%s IS NOT DISTINCT FROM source.%s", pk, pk))
	}
	onConditions = ansisql.AddIncrementalPredicate(onConditions, asset.Materialization.IncrementalPredicate)
	onCondition := strings.Join(onConditions, " AND ")

	allColumnNames := strings.Join(columnNames, ", ")
	tempTableName := "__bruin_merge_tmp_" + helpers.PrefixGenerator()

	if len(mergeColumns) == 0 {
		queries := []string{
			"BEGIN TRANSACTION",
			fmt.Sprintf("CREATE TEMP TABLE %s AS %s", tempTableName, query),
			fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s AS source WHERE NOT EXISTS (SELECT 1 FROM %s AS target WHERE %s)",
				asset.Name, allColumnNames, allColumnNames, tempTableName, asset.Name, onCondition),
			"DROP TABLE " + tempTableName,
			"COMMIT",
		}

		return strings.Join(queries, ";\n") + ";", nil
	}

	updateStatements := make([]string, 0, len(mergeColumns))
	for _, col := range mergeColumns {
		if col.MergeSQL != "" {
			updateStatements = append(updateStatements, fmt.Sprintf("%s = %s", col.Name, col.MergeSQL))
		} else {
			updateStatements = append(updateStatements, fmt.Sprintf("%s = source.%s", col.Name, col.Name))
		}
	}
	updateClause := strings.Join(updateStatements, ", ")

	queries := []string{
		"BEGIN TRANSACTION",
		fmt.Sprintf("CREATE TEMP TABLE %s AS %s", tempTableName, query),
		fmt.Sprintf("UPDATE %s AS target SET %s FROM %s AS source WHERE %s",
			asset.Name, updateClause, tempTableName, onCondition),
		fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s AS source WHERE NOT EXISTS (SELECT 1 FROM %s AS target WHERE %s)",
			asset.Name, allColumnNames, allColumnNames, tempTableName, asset.Name, onCondition),
		"DROP TABLE " + tempTableName,
		"COMMIT",
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) (string, error) {
	if task.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByTime {
		return buildSCD2ByTimefullRefresh(task, query)
	}
	if task.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByColumn {
		return buildSCD2ByColumnfullRefresh(task, query)
	}
	if task.Materialization.Strategy == pipeline.MaterializationStrategyDataVaultHub {
		return buildDataVaultHubQueryWithOptions(task, query, true)
	}
	if task.Materialization.Strategy == pipeline.MaterializationStrategyDataVaultLink {
		return buildDataVaultLinkQueryWithOptions(task, query, true)
	}
	if task.Materialization.Strategy == pipeline.MaterializationStrategyDataVaultSatellite {
		return buildDataVaultSatelliteQueryWithOptions(task, query, true)
	}
	query = strings.TrimSuffix(query, ";")
	return fmt.Sprintf(
		`BEGIN TRANSACTION;
DROP TABLE IF EXISTS %s; 
CREATE TABLE %s AS %s;
COMMIT;`, task.Name, task.Name, query,
	), nil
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

func buildDDLQuery(asset *pipeline.Asset, query string) (string, error) {
	columnDefs := make([]string, 0, len(asset.Columns))
	primaryKeys := []string{}
	foreignKeys := []string{}
	columnComments := []string{}

	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())
		if !col.Nullable.Bool() {
			def += " NOT NULL"
		}
		if col.Collation != "" {
			def += " COLLATE " + col.Collation
		}
		if col.Default != "" {
			def += " DEFAULT " + col.Default
		}

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
		if col.ForeignKey != nil && col.ForeignKey.Table != "" && col.ForeignKey.Column != "" {
			foreignKeys = append(foreignKeys, fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s (%s)",
				col.Name, col.ForeignKey.Table, col.ForeignKey.Column))
		}

		columnDefs = append(columnDefs, def)

		if col.Description != "" {
			comment := fmt.Sprintf("COMMENT ON COLUMN %s.%s IS '%s';", asset.Name, col.Name, strings.ReplaceAll(col.Description, "'", "''"))
			columnComments = append(columnComments, comment)
		}
	}

	if len(primaryKeys) > 0 {
		primaryKeyClause := fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(primaryKeys, ", "))
		columnDefs = append(columnDefs, primaryKeyClause)
	}

	columnDefs = append(columnDefs, foreignKeys...)

	createTableStmt := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n  %s\n)", asset.Name, strings.Join(columnDefs, ",\n  "))

	if len(columnComments) > 0 {
		createTableStmt += ";\n" + strings.Join(columnComments, "\n")
	}

	return createTableStmt, nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimSuffix(query, ";")

	var (
		primaryKeys = make([]string, 0, 4)
		userCols    []string
		nonPKCols   = make([]string, 0, 12)
	)

	incrementalKey := asset.Materialization.IncrementalKey
	incrementalKeyType, err := duckDBIncrementalKeyType(asset, "SCD2_by_column")
	if err != nil {
		return "", err
	}

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		} else {
			nonPKCols = append(nonPKCols, col.Name)
		}
	}

	// with schema evolution on, the query's columns, new ones included; SCD2 writes its own columns itself
	if userCols, err = byname.WriteColumns(asset, byname.SCD2Columns...); err != nil {
		return "", err
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}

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
		// != is NULL when either side is NULL, so changes to or from NULL would be missed.
		changeConditions = append(changeConditions, fmt.Sprintf("t.%s IS DISTINCT FROM s.%s", col, col))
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
		validFromExpr = duckDBTimestampWithTimeZone("s."+incrementalKey, incrementalKeyType)
		validUntilUpdateExpr = duckDBTimestampWithTimeZone("s."+incrementalKey, incrementalKeyType)
	}

	sqlLines := []string{
		"CREATE OR REPLACE TABLE " + asset.Name + " AS",
		"WITH",
		"time_now AS (",
		fmt.Sprintf("\tSELECT %s AS now", duckDBCurrentTimestamp),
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
		fmt.Sprintf("\t%s AS _valid_until,", duckDBMaxTimestamp),
		"\tTRUE AS _is_current",
		"\tFROM source s",
		fmt.Sprintf("\tLEFT JOIN current_data t ON (%s)", joinCondition),
		fmt.Sprintf("\tWHERE (_matched_by_target IS NULL) OR (%s)", changeCondition),
		")",
		fmt.Sprintf("SELECT %s FROM to_keep", allColList),
		"UNION ALL",
		fmt.Sprintf("SELECT %s FROM to_insert;", allColList),
	}

	return strings.Join(sqlLines, "\n"), nil
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimSuffix(query, ";")

	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2_by_time strategy")
	}

	incrementalKey := asset.Materialization.IncrementalKey
	incrementalKeyType, err := duckDBIncrementalKeyType(asset, "SCD2_by_time")
	if err != nil {
		return "", err
	}

	var (
		primaryKeys = make([]string, 0, 4)
		userCols    []string
	)

	for _, col := range asset.Columns {
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return "", fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
	}

	// with schema evolution on, the query's columns, new ones included; SCD2 writes its own columns itself
	if userCols, err = byname.WriteColumns(asset, byname.SCD2Columns...); err != nil {
		return "", err
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the primary_key field to be set on at least one column", asset.Materialization.Strategy)
	}

	// Build join conditions for primary keys
	onConds := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		onConds[i] = fmt.Sprintf("t.%s = s.%s", pk, pk)
	}
	joinCondition := strings.Join(onConds, " AND ")

	incrementalKeyTimestamp := duckDBTimestampWithTimeZone("s."+incrementalKey, incrementalKeyType)
	changeCondition := incrementalKeyTimestamp + " > t._valid_from"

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
		"CREATE OR REPLACE TABLE " + asset.Name + " AS",
		"WITH",
		"time_now AS (",
		fmt.Sprintf("\tSELECT %s AS now", duckDBCurrentTimestamp),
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
		fmt.Sprintf("\t\t\tWHEN _matched_by_source IS NOT NULL AND (%s) THEN %s", changeCondition, incrementalKeyTimestamp),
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
		fmt.Sprintf("\t%s AS _valid_from,", incrementalKeyTimestamp),
		fmt.Sprintf("\t%s AS _valid_until,", duckDBMaxTimestamp),
		"\tTRUE AS _is_current",
		"\tFROM source s",
		fmt.Sprintf("\tLEFT JOIN current_data t ON (%s)", joinCondition),
		fmt.Sprintf("\tWHERE (_matched_by_target IS NULL) OR (%s)", changeCondition),
		")",
		fmt.Sprintf("SELECT %s FROM to_keep", allColList),
		"UNION ALL",
		fmt.Sprintf("SELECT %s FROM to_insert;", allColList),
	}

	return strings.Join(sqlLines, "\n"), nil
}

func buildSCD2ByTimefullRefresh(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2 strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_time' requires the `primary_key` field to be set on at least one column")
	}
	incrementalKeyType, err := duckDBIncrementalKeyType(asset, "SCD2_by_time")
	if err != nil {
		return "", err
	}

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	createQuery := fmt.Sprintf(
		"CREATE OR REPLACE TABLE %s AS\n"+
			"SELECT %s,\n"+
			"%s AS _valid_from,\n"+
			"%s AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src;",
		asset.Name,
		strings.Join(srcCols, ", "),
		duckDBTimestampWithTimeZone("src."+asset.Materialization.IncrementalKey, incrementalKeyType),
		duckDBMaxTimestamp,
		strings.TrimSpace(query),
	)

	return strings.TrimSpace(createQuery), nil
}

func buildSCD2ByColumnfullRefresh(asset *pipeline.Asset, query string) (string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	srcCols := make([]string, len(asset.Columns))
	for i, col := range asset.Columns {
		srcCols[i] = "src." + col.Name
	}

	validFromExpr := duckDBCurrentTimestamp
	if asset.Materialization.IncrementalKey != "" {
		incrementalKeyType, err := duckDBIncrementalKeyType(asset, "SCD2_by_column")
		if err != nil {
			return "", err
		}
		validFromExpr = duckDBTimestampWithTimeZone("src."+asset.Materialization.IncrementalKey, incrementalKeyType)
	}

	createQuery := fmt.Sprintf(
		"CREATE OR REPLACE TABLE %s AS\n"+
			"SELECT %s,\n"+
			"%s AS _valid_from,\n"+
			"%s AS _valid_until,\n"+
			"TRUE AS _is_current\n"+
			"FROM (%s\n"+
			") AS src;",
		asset.Name,
		strings.Join(srcCols, ", "),
		validFromExpr,
		duckDBMaxTimestamp,
		strings.TrimSpace(query),
	)

	return strings.TrimSpace(createQuery), nil
}

// AddColumnsSQL adds each column in its own ALTER, as ingestr's DuckDB dialect does: DuckDB allows one change per
// ALTER. IF NOT EXISTS keeps a concurrent run that found the same column from failing.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "duckdb")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", asset.Name, name, col.Type)
	}
	return stmts, nil
}

// DropNotNullSQL drops NOT NULL from one column per ALTER, as DuckDB takes one change per statement.
func (c *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "duckdb")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", asset.Name, name)
	}
	return stmts, nil
}
