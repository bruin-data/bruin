package snowflake

import (
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
)

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: errorMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
	},
	pipeline.MaterializationTypeDynamicTable: {
		pipeline.MaterializationStrategyNone:           dynamicTableMaterializer,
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
		pipeline.MaterializationStrategyAppend:         withTablePostStatements(buildAppendQuery),
		pipeline.MaterializationStrategyCreateReplace:  buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:   withTablePostStatements(buildIncrementalQuery),
		pipeline.MaterializationStrategyTruncateInsert: withTablePostStatements(ansisql.BuildTruncateInsertQuery),
		pipeline.MaterializationStrategyMerge:          withTablePostStatements(buildMergeQuery),
		pipeline.MaterializationStrategyTimeInterval:   withTablePostStatements(buildTimeIntervalQuery),
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
		pipeline.MaterializationStrategySCD2ByColumn:   withTablePostStatements(buildSCD2ByColumnQuery),
		pipeline.MaterializationStrategySCD2ByTime:     withTablePostStatements(buildSCD2ByTimeQuery),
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

// withTablePostStatements runs the configured grants and reclustering setting after writes into an
// existing table, so incremental runs apply configuration changes without needing a full refresh.
// The create+replace and DDL builders append the same statements themselves.
func withTablePostStatements(build func(*pipeline.Asset, string) (string, error)) func(*pipeline.Asset, string) (string, error) {
	return func(asset *pipeline.Asset, query string) (string, error) {
		if err := ValidateTableOptions(asset); err != nil {
			return "", err
		}
		stmt, err := build(asset, query)
		if err != nil {
			return "", err
		}
		post, err := buildTablePostStatements(asset, "TABLE")
		if err != nil {
			return "", err
		}
		return appendPostStatements(stmt, post), nil
	}
}

// ValidateTableOptions validates Snowflake-specific asset configuration options so `bruin validate`
// and `bruin run` agree on which configurations are supported. It runs even without a `snowflake:`
// block because dynamic tables require settings that may be missing entirely.
func ValidateTableOptions(asset *pipeline.Asset) error {
	cfg := asset.Snowflake
	if cfg.DataRetentionTimeInDays != nil && (*cfg.DataRetentionTimeInDays < 0 || *cfg.DataRetentionTimeInDays > 90) {
		return errors.Errorf("snowflake.data_retention_time_in_days must be between 0 and 90, got %d", *cfg.DataRetentionTimeInDays)
	}
	for k := range cfg.Tags {
		if strings.TrimSpace(k) == "" {
			return errors.New("snowflake.tags keys must not be empty")
		}
	}
	if _, err := buildGrantStatements(asset, "TABLE"); err != nil {
		return err
	}

	switch asset.Materialization.Type {
	case pipeline.MaterializationTypeView:
		if cfg.Transient != nil && *cfg.Transient {
			return errors.New("snowflake.transient is not supported for views")
		}
		if cfg.AutomaticClustering != nil {
			return errors.New("snowflake.automatic_clustering is not supported for views")
		}
		if cfg.DataRetentionTimeInDays != nil {
			return errors.New("snowflake.data_retention_time_in_days is not supported for views")
		}
		if cfg.TargetLag != "" || cfg.RefreshMode != "" || cfg.Initialize != "" {
			return errors.New("snowflake dynamic table options (target_lag, refresh_mode, initialize) are only supported for dynamic_table assets")
		}
	case pipeline.MaterializationTypeTable:
		if cfg.Secure != nil && *cfg.Secure {
			return errors.New("snowflake.secure is only supported for view assets")
		}
		if cfg.Transient != nil && *cfg.Transient && asset.Materialization.IsIceberg() {
			return errors.New("snowflake.transient is not supported for Iceberg tables")
		}
		if cfg.AutomaticClustering != nil && len(asset.Materialization.ClusterBy) == 0 && !asset.Materialization.IsSCD2() {
			return errors.New("snowflake.automatic_clustering requires materialization.cluster_by to be set")
		}
		if cfg.TargetLag != "" || cfg.RefreshMode != "" || cfg.Initialize != "" {
			return errors.New("snowflake dynamic table options (target_lag, refresh_mode, initialize) are only supported for dynamic_table assets")
		}
	case pipeline.MaterializationTypeDynamicTable:
		if cfg.Secure != nil && *cfg.Secure {
			return errors.New("snowflake.secure is only supported for view assets")
		}
		if cfg.AutomaticClustering != nil {
			return errors.New("snowflake.automatic_clustering is not supported for dynamic tables")
		}
		if strings.TrimSpace(cfg.TargetLag) == "" {
			return errors.New("snowflake.target_lag is required for dynamic_table assets")
		}
		if resolveWarehouse(asset) == "" {
			return errors.New("snowflake.warehouse is required for dynamic_table assets")
		}
		if rm := strings.TrimSpace(cfg.RefreshMode); rm != "" {
			switch strings.ToUpper(rm) {
			case "AUTO", "FULL", "INCREMENTAL":
			default:
				return errors.Errorf("snowflake.refresh_mode must be AUTO, FULL, or INCREMENTAL, got %q", cfg.RefreshMode)
			}
		}
		if initMode := strings.TrimSpace(cfg.Initialize); initMode != "" {
			switch strings.ToUpper(initMode) {
			case "ON_CREATE", "ON_SCHEDULE":
			default:
				return errors.Errorf("snowflake.initialize must be ON_CREATE or ON_SCHEDULE, got %q", cfg.Initialize)
			}
		}
	default:
	}

	return nil
}

func resolveWarehouse(asset *pipeline.Asset) string {
	if wh := strings.TrimSpace(asset.Snowflake.Warehouse); wh != "" {
		return wh
	}
	if wh, ok := asset.Parameters.GetString("warehouse"); ok {
		return strings.TrimSpace(wh)
	}
	return ""
}

func buildTagClause(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, fmt.Sprintf("%s = '%s'", k, escapeSQLString(tags[k])))
	}
	return "WITH TAG (" + strings.Join(pairs, ", ") + ")"
}

func buildSnowflakeObjectClauses(asset *pipeline.Asset, includeCopyGrants, includeRetention bool) string {
	cfg := asset.Snowflake
	clauses := make([]string, 0, 5)
	if includeCopyGrants && cfg.CopyGrants != nil && *cfg.CopyGrants {
		clauses = append(clauses, "COPY GRANTS")
	}
	if includeRetention && cfg.DataRetentionTimeInDays != nil {
		clauses = append(clauses, fmt.Sprintf("DATA_RETENTION_TIME_IN_DAYS = %d", *cfg.DataRetentionTimeInDays))
	}
	if cfg.ChangeTracking != nil {
		if *cfg.ChangeTracking {
			clauses = append(clauses, "CHANGE_TRACKING = TRUE")
		} else {
			clauses = append(clauses, "CHANGE_TRACKING = FALSE")
		}
	}
	if tagClause := buildTagClause(cfg.Tags); tagClause != "" {
		clauses = append(clauses, tagClause)
	}
	if rap := strings.TrimSpace(cfg.RowAccessPolicy); rap != "" {
		clauses = append(clauses, "WITH ROW ACCESS POLICY "+rap)
	}
	if len(clauses) == 0 {
		return ""
	}
	return " " + strings.Join(clauses, " ")
}

func buildGrantStatements(asset *pipeline.Asset, objectType string) ([]string, error) {
	if len(asset.Snowflake.Grants) == 0 {
		return nil, nil
	}
	privs := make([]string, 0, len(asset.Snowflake.Grants))
	for priv := range asset.Snowflake.Grants {
		if strings.TrimSpace(priv) == "" {
			return nil, errors.New("snowflake.grants privilege must not be empty")
		}
		privs = append(privs, priv)
	}
	slices.Sort(privs)

	statements := make([]string, 0, len(privs))
	for _, priv := range privs {
		roles := asset.Snowflake.Grants[priv]
		if len(roles) == 0 {
			return nil, errors.Errorf("snowflake.grants[%q] must specify at least one role", priv)
		}
		for _, role := range roles {
			r := strings.TrimSpace(role)
			if r == "" {
				return nil, errors.Errorf("snowflake.grants[%q] contains an empty role", priv)
			}
			statements = append(statements, fmt.Sprintf("GRANT %s ON %s %s TO ROLE %s", strings.ToUpper(strings.TrimSpace(priv)), objectType, asset.Name, r))
		}
	}
	return statements, nil
}

func buildTablePostStatements(asset *pipeline.Asset, objectType string) ([]string, error) {
	var stmts []string
	if objectType == "TABLE" && asset.Snowflake.AutomaticClustering != nil {
		if *asset.Snowflake.AutomaticClustering {
			stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s RESUME RECLUSTER", asset.Name))
		} else {
			stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s SUSPEND RECLUSTER", asset.Name))
		}
	}
	grants, err := buildGrantStatements(asset, objectType)
	if err != nil {
		return nil, err
	}
	stmts = append(stmts, grants...)
	return stmts, nil
}

func appendPostStatements(stmt string, post []string) string {
	if len(post) == 0 {
		return stmt
	}
	base := strings.TrimRight(strings.TrimSpace(stmt), ";")
	return base + ";\n" + strings.Join(post, ";\n") + ";"
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	viewKeyword := "VIEW"
	if asset.Snowflake.Secure != nil && *asset.Snowflake.Secure {
		viewKeyword = "SECURE VIEW"
	}
	clauses := buildSnowflakeObjectClauses(asset, true, false)
	post, err := buildTablePostStatements(asset, "VIEW")
	if err != nil {
		return "", err
	}
	stmt := fmt.Sprintf("CREATE OR REPLACE %s %s%s AS\n%s", viewKeyword, asset.Name, clauses, query)
	return appendPostStatements(stmt, post), nil
}

func dynamicTableMaterializer(asset *pipeline.Asset, query string) (string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	cfg := asset.Snowflake
	keyword := "DYNAMIC TABLE"
	if cfg.Transient != nil && *cfg.Transient {
		keyword = "TRANSIENT DYNAMIC TABLE"
	}
	lag := strings.TrimSpace(cfg.TargetLag)
	lagExpr := fmt.Sprintf("'%s'", escapeSQLString(lag))
	if strings.EqualFold(lag, "downstream") {
		lagExpr = "DOWNSTREAM"
	}
	clauses := []string{
		"TARGET_LAG = " + lagExpr,
		"WAREHOUSE = " + resolveWarehouse(asset),
	}
	if rm := strings.TrimSpace(cfg.RefreshMode); rm != "" {
		clauses = append(clauses, "REFRESH_MODE = "+strings.ToUpper(rm))
	}
	if initMode := strings.TrimSpace(cfg.Initialize); initMode != "" {
		clauses = append(clauses, "INITIALIZE = "+strings.ToUpper(initMode))
	}
	if len(asset.Materialization.ClusterBy) > 0 {
		clauses = append(clauses, fmt.Sprintf("CLUSTER BY (%s)", strings.Join(asset.Materialization.ClusterBy, ", ")))
	}
	if extra := strings.TrimSpace(buildSnowflakeObjectClauses(asset, true, true)); extra != "" {
		clauses = append(clauses, extra)
	}
	post, err := buildTablePostStatements(asset, "DYNAMIC TABLE")
	if err != nil {
		return "", err
	}
	stmt := fmt.Sprintf("CREATE OR REPLACE %s %s\n%s\nAS\n%s", keyword, asset.Name, strings.Join(clauses, "\n"), query)
	return appendPostStatements(stmt, post), nil
}

// tableKeyword returns the object keyword used when Bruin creates the asset's table.
func tableKeyword(asset *pipeline.Asset) string {
	if asset.Materialization.IsIceberg() {
		return "ICEBERG TABLE"
	}
	if asset.Snowflake.Transient != nil && *asset.Snowflake.Transient {
		return "TRANSIENT TABLE"
	}
	return "TABLE"
}

// icebergTableOptions returns the options for a Snowflake-managed Iceberg table. Without them, Snowflake
// uses the default external volume and builds the base location from the table name.
func icebergTableOptions(asset *pipeline.Asset) string {
	if !asset.Materialization.IsIceberg() {
		return ""
	}

	options := []string{"CATALOG = 'SNOWFLAKE'"}
	if asset.Snowflake.ExternalVolume != "" {
		options = append(options, fmt.Sprintf("EXTERNAL_VOLUME = '%s'", escapeSQLString(asset.Snowflake.ExternalVolume)))
	}
	if asset.Snowflake.BaseLocation != "" {
		options = append(options, fmt.Sprintf("BASE_LOCATION = '%s'", escapeSQLString(asset.Snowflake.BaseLocation)))
	}
	return " " + strings.Join(options, " ")
}

// scd2TimestampTypes returns the SCD2 validity column type and the open-ended _valid_until value.
// Iceberg tables don't support TIMESTAMP_TZ, so they use TIMESTAMP_LTZ(6) with the session in UTC.
func scd2TimestampTypes(asset *pipeline.Asset) (string, string) {
	if asset.Materialization.IsIceberg() {
		return "TIMESTAMP_LTZ(6)", "CAST('9999-12-31 23:59:59' AS TIMESTAMP_LTZ(6))"
	}
	return "TIMESTAMP_TZ", "TO_TIMESTAMP_TZ('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS')"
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

func buildCreateReplaceQuery(task *pipeline.Asset, query string) (string, error) {
	if task.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByColumn {
		return buildSCD2ByColumnfullRefresh(task, query)
	}
	if task.Materialization.Strategy == pipeline.MaterializationStrategySCD2ByTime {
		return buildSCD2ByTimefullRefresh(task, query)
	}

	if err := ValidateTableOptions(task); err != nil {
		return "", err
	}

	mat := task.Materialization

	clusterByClause := ""
	if len(mat.ClusterBy) > 0 {
		clusterByClause = fmt.Sprintf("CLUSTER BY (%s)", strings.Join(mat.ClusterBy, ", "))
	}

	extraClauses := buildSnowflakeObjectClauses(task, true, true)
	post, err := buildTablePostStatements(task, "TABLE")
	if err != nil {
		return "", err
	}

	stmt := fmt.Sprintf("CREATE OR REPLACE %s %s %s%s%s AS\n%s", tableKeyword(task), task.Name, clusterByClause, icebergTableOptions(task), extraClauses, query)
	return appendPostStatements(stmt, post), nil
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
		// Plain equality never matches NULL keys, which would insert those rows again on every run.
		// Keys that cannot be NULL keep it, because a NULL-safe join may scan more of the target.
		operator := "IS NOT DISTINCT FROM"
		if !col.Nullable.Bool() {
			operator = "="
		}
		on = append(on, fmt.Sprintf("target.%s %s source.%s", col.Name, operator, col.Name))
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

func buildTimeIntervalQuery(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity == "" {
		return "", errors.New("time_granularity is required for time_interval strategy")
	}

	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == "date" {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}
	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp && asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return "", errors.New("time_granularity must be either 'date', or 'timestamp'")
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
	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	columnDefs := make([]string, 0, len(asset.Columns))
	primaryKeys := make([]string, 0)
	foreignKeys := make([]string, 0)
	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())
		if !col.Nullable.Bool() {
			def += " NOT NULL"
		}
		if col.Collation != "" {
			def += fmt.Sprintf(" COLLATE '%s'", col.Collation)
		}
		if col.Default != "" {
			def += " DEFAULT " + col.Default
		}
		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
		if col.ForeignKey != nil && col.ForeignKey.Table != "" && col.ForeignKey.Column != "" {
			foreignKeys = append(foreignKeys, fmt.Sprintf(
				"foreign key (%s) references %s (%s)",
				col.Name, col.ForeignKey.Table, col.ForeignKey.Column,
			))
		}
		if col.Description != "" {
			desc := strings.ReplaceAll(col.Description, `'`, `''`)
			def += fmt.Sprintf(" COMMENT '%s'", desc)
		}
		columnDefs = append(columnDefs, def)
	}
	clusterByClause := ""
	if len(asset.Materialization.ClusterBy) > 0 {
		clusterByClause = "CLUSTER BY (" + strings.Join(asset.Materialization.ClusterBy, ", ") + ") "
	}
	primaryKeyClause := ""
	if len(primaryKeys) > 0 {
		primaryKeyClause = fmt.Sprintf(",\nprimary key (%s)", strings.Join(primaryKeys, ", "))
	}
	foreignKeyClause := ""
	if len(foreignKeys) > 0 {
		foreignKeyClause = ",\n" + strings.Join(foreignKeys, ",\n")
	}
	extraClauses := buildSnowflakeObjectClauses(asset, false, true)
	post, err := buildTablePostStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	ddl := fmt.Sprintf(
		"CREATE %s IF NOT EXISTS %s %s(\n"+
			"%s%s%s\n"+
			")%s%s",
		tableKeyword(asset),
		asset.Name,
		clusterByClause,
		strings.Join(columnDefs, ",\n"),
		primaryKeyClause,
		foreignKeyClause,
		icebergTableOptions(asset),
		extraClauses,
	)

	return appendPostStatements(ddl, post), nil
}

//nolint:unparam
func buildPKConditions(primaryKeys []string, leftAlias, rightAlias string) []string {
	conditions := make([]string, len(primaryKeys))
	for i, pk := range primaryKeys {
		conditions[i] = fmt.Sprintf("%s.%s = %s.%s", leftAlias, pk, rightAlias, pk)
	}
	return conditions
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimRight(query, ";")
	var (
		primaryKeys  = make([]string, 0, 4)
		compareConds = make([]string, 0, 12)
		insertCols   = make([]string, 0, 12)
		insertValues = make([]string, 0, 12)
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
		insertCols = append(insertCols, col.Name)
		insertValues = append(insertValues, "source."+col.Name)
		if !col.PrimaryKey {
			compareConds = append(compareConds,
				fmt.Sprintf("target.%[1]s != source.%[1]s", col.Name))
		}
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column",
			asset.Materialization.Strategy)
	}

	insertCols, insertValues, err := byname.SCD2InsertColumns(asset, insertCols, insertValues, "source")
	if err != nil {
		return "", err
	}
	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")

	tbl := asset.Name
	timestampType, maxValidUntil := scd2TimestampTypes(asset)

	if incrementalKey != "" {
		validFromExpr := fmt.Sprintf("CAST(source.%s AS %s)", incrementalKey, timestampType)
		insertValues = append(insertValues, validFromExpr, maxValidUntil, "TRUE")

		queryStr := fmt.Sprintf(
			`
BEGIN TRANSACTION;

-- Step 1: Update expired records that are no longer in source
UPDATE %s AS target
SET _valid_until = CURRENT_TIMESTAMP(), _is_current = FALSE
WHERE target._is_current = TRUE
  AND NOT EXISTS (
    SELECT 1 FROM (%s) AS source 
    WHERE %s
  );

-- Step 2: Update existing records that have changes
UPDATE %s AS target
SET _valid_until = (SELECT CAST(source.%s AS %s) FROM (%s) AS source WHERE %s LIMIT 1), _is_current = FALSE
WHERE target._is_current = TRUE
  AND EXISTS (
    SELECT 1 FROM (%s) AS source
    WHERE %s AND (%s)
  );

-- Step 3: Insert new records and new versions of changed records
INSERT INTO %s (%s)
SELECT %s
FROM (%s) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM %s AS target 
  WHERE %s AND target._is_current = TRUE
);

COMMIT;`,
			tbl,
			strings.TrimSpace(query),
			strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
			tbl,
			incrementalKey,
			timestampType,
			strings.TrimSpace(query),
			strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
			strings.TrimSpace(query),
			strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
			strings.Join(compareConds, " OR "),
			tbl,
			strings.Join(insertCols, ", "),
			strings.Join(insertValues, ", "),
			strings.TrimSpace(query),
			tbl,
			strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
		)

		return "ALTER SESSION SET TIMEZONE = 'UTC';\n" + strings.TrimSpace(queryStr), nil
	}

	insertValues = append(insertValues, "$current_scd2_ts", maxValidUntil, "TRUE")

	queryStr := fmt.Sprintf(
		`
BEGIN TRANSACTION;

-- Capture timestamp once for consistency across all operations
SET current_scd2_ts = CURRENT_TIMESTAMP();

-- Step 1: Update expired records that are no longer in source
UPDATE %s AS target
SET _valid_until = $current_scd2_ts, _is_current = FALSE
WHERE target._is_current = TRUE
  AND NOT EXISTS (
    SELECT 1 FROM (%s) AS source 
    WHERE %s
  );

-- Step 2: Update existing records that have changes
UPDATE %s AS target
SET _valid_until = $current_scd2_ts, _is_current = FALSE
WHERE target._is_current = TRUE
  AND EXISTS (
    SELECT 1 FROM (%s) AS source
    WHERE %s AND (%s)
  );

-- Step 3: Insert new records and new versions of changed records
INSERT INTO %s (%s)
SELECT %s
FROM (%s) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM %s AS target 
  WHERE %s AND target._is_current = TRUE
)
OR EXISTS (
  SELECT 1 FROM %s AS target
  WHERE %s AND target._is_current = FALSE AND target._valid_until = $current_scd2_ts
);

COMMIT;`,
		tbl,
		strings.TrimSpace(query),
		strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
		tbl,
		strings.TrimSpace(query),
		strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
		strings.Join(compareConds, " OR "),
		tbl,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
		strings.TrimSpace(query),
		tbl,
		strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
		tbl,
		strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
	)

	return "ALTER SESSION SET TIMEZONE = 'UTC';\n" + strings.TrimSpace(queryStr), nil
}

func buildSCD2ByColumnfullRefresh(asset *pipeline.Asset, query string) (string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	tbl := asset.Name
	cluster := strings.Join(primaryKeys, ", ")

	var clusterByClause string
	if len(asset.Materialization.ClusterBy) > 0 {
		clusterByClause = fmt.Sprintf("CLUSTER BY (%s)", strings.Join(asset.Materialization.ClusterBy, ", "))
	} else {
		clusterByClause = fmt.Sprintf("CLUSTER BY (_is_current, %s)", cluster)
	}

	timestampType, maxValidUntil := scd2TimestampTypes(asset)
	validFromExpr := fmt.Sprintf("CAST(CURRENT_TIMESTAMP() AS %s)", timestampType)
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = fmt.Sprintf("CAST(%s AS %s)", asset.Materialization.IncrementalKey, timestampType)
	}

	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	extraClauses := buildSnowflakeObjectClauses(asset, true, true)
	post, err := buildTablePostStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	stmt := fmt.Sprintf(
		`CREATE OR REPLACE %s %s %s%s%s AS
SELECT
  %s AS _valid_from,
  src.*,
  %s AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src`,
		tableKeyword(asset),
		tbl,
		clusterByClause,
		icebergTableOptions(asset),
		extraClauses,
		validFromExpr,
		maxValidUntil,
		strings.TrimSpace(query),
	)

	return appendPostStatements("ALTER SESSION SET TIMEZONE = 'UTC';\n"+strings.TrimSpace(stmt), post), nil
}

func buildSCD2ByTimeQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimRight(query, ";")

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
			if !strings.Contains(lcType, "timestamp") && !strings.Contains(lcType, "date") {
				return "", errors.New("incremental_key must be TIMESTAMP or DATE in SCD2_by_time strategy")
			}
		}
		insertCols = append(insertCols, col.Name)
		insertValues = append(insertValues, "source."+col.Name)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
	}

	if len(primaryKeys) == 0 {
		return "", fmt.Errorf(
			"materialization strategy %s requires the primary_key field to be set on at least one column",
			asset.Materialization.Strategy,
		)
	}
	pkList := strings.Join(primaryKeys, ", ")
	timestampType, maxValidUntil := scd2TimestampTypes(asset)
	insertCols, insertValues, err := byname.SCD2InsertColumns(asset, insertCols, insertValues, "source")
	if err != nil {
		return "", err
	}
	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")
	insertValues = append(
		insertValues,
		"CAST(source."+asset.Materialization.IncrementalKey+" AS "+timestampType+")",
		maxValidUntil,
		"TRUE",
	)

	for _, pk := range primaryKeys {
		joinConds = append(joinConds, fmt.Sprintf("target.%[1]s = source.%[1]s", pk))
	}
	joinConds = append(joinConds, "target._is_current AND source._is_current")
	onCondition := strings.Join(joinConds, " AND ")
	tbl := asset.Name

	queryStr := fmt.Sprintf(
		`
BEGIN TRANSACTION;

-- Capture timestamp once for consistency across all operations
SET current_scd2_ts = CURRENT_TIMESTAMP();

-- Step 1: Update expired records that are no longer in source
UPDATE %s AS target
SET _valid_until = $current_scd2_ts, _is_current = FALSE
WHERE target._is_current = TRUE
  AND NOT EXISTS (
    SELECT 1 FROM (%s) AS source 
    WHERE %s
  );

-- Step 2: Handle new and changed records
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
  WHERE  t1._valid_from < CAST(s1.%s AS %s) AND t1._is_current
) AS source
ON  %s

WHEN MATCHED AND (
  target._valid_from < CAST(source.%s AS %s)
) THEN
  UPDATE SET
    target._valid_until = CAST(source.%s AS %s),
    target._is_current  = FALSE

WHEN NOT MATCHED THEN
  INSERT (%s)
  VALUES (%s);

COMMIT;`,
		tbl,
		strings.TrimSpace(query),
		strings.Join(buildPKConditions(primaryKeys, "target", "source"), " AND "),
		tbl,
		strings.TrimSpace(query),
		tbl,
		pkList,
		asset.Materialization.IncrementalKey,
		timestampType,
		onCondition,
		asset.Materialization.IncrementalKey,
		timestampType,
		asset.Materialization.IncrementalKey,
		timestampType,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
	)

	return "ALTER SESSION SET TIMEZONE = 'UTC';\n" + strings.TrimSpace(queryStr), nil
}

func buildSCD2ByTimefullRefresh(asset *pipeline.Asset, query string) (string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return "", errors.New("incremental_key is required for SCD2 strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return "", errors.New("materialization strategy 'SCD2_by_time' requires the `primary_key` field to be set on at least one column")
	}

	tbl := asset.Name
	cluster := strings.Join(primaryKeys, ", ")

	var clusterByClause string
	if len(asset.Materialization.ClusterBy) > 0 {
		clusterByClause = fmt.Sprintf("CLUSTER BY (%s)", strings.Join(asset.Materialization.ClusterBy, ", "))
	} else {
		clusterByClause = fmt.Sprintf("CLUSTER BY (_is_current, %s)", cluster)
	}

	if err := ValidateTableOptions(asset); err != nil {
		return "", err
	}
	extraClauses := buildSnowflakeObjectClauses(asset, true, true)
	post, err := buildTablePostStatements(asset, "TABLE")
	if err != nil {
		return "", err
	}
	timestampType, maxValidUntil := scd2TimestampTypes(asset)
	stmt := fmt.Sprintf(
		`CREATE OR REPLACE %s %s %s%s%s AS
SELECT
  CAST(%s AS %s) AS _valid_from,
  src.*,
  %s AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src`,
		tableKeyword(asset),
		tbl,
		clusterByClause,
		icebergTableOptions(asset),
		extraClauses,
		asset.Materialization.IncrementalKey,
		timestampType,
		maxValidUntil,
		strings.TrimSpace(query),
	)

	return appendPostStatements("ALTER SESSION SET TIMEZONE = 'UTC';\n"+strings.TrimSpace(stmt), post), nil
}

// AddColumnsSQL adds all the new columns in one ALTER: Snowflake lists them after one ADD COLUMN IF NOT EXISTS,
// which skips each column that exists. Names keep the query's case: the parser already folds unquoted ones.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	defs := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "snowflake")
		if err != nil {
			return nil, err
		}
		typ := col.Type
		if asset.Materialization.IsIceberg() {
			typ = icebergType(typ)
		}
		defs[i] = name + " " + typ
	}
	// Iceberg tables reject plain ALTER TABLE
	alter := "ALTER TABLE"
	if asset.Materialization.IsIceberg() {
		alter = "ALTER ICEBERG TABLE"
	}
	return []string{fmt.Sprintf("%s %s ADD COLUMN IF NOT EXISTS %s", alter, asset.Name, strings.Join(defs, ", "))}, nil
}

// icebergType writes a string or binary type at the only length Iceberg tables take, the maximum, as a CREATE
// ICEBERG TABLE ... AS SELECT does; their ALTER rejects VARCHAR(n), BINARY(n) and CHAR.
func icebergType(t string) string {
	dt := byname.ParseColumnType(t, "snowflake")
	switch {
	case dt == nil:
		return t
	case sqlengine.DataType_TEXT_TYPES.Has(dt.DTypeOf()):
		return "VARCHAR"
	case dt.DTypeOf() == sqlengine.DT_BINARY || dt.DTypeOf() == sqlengine.DT_VARBINARY:
		return "BINARY"
	default:
		return t
	}
}

// DropNotNullSQL drops NOT NULL from one column per ALTER.
func (db *DB) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	alter := "ALTER TABLE"
	if asset.Materialization.IsIceberg() {
		alter = "ALTER ICEBERG TABLE"
	}
	stmts := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "snowflake")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("%s %s ALTER COLUMN %s DROP NOT NULL", alter, asset.Name, name)
	}
	return stmts, nil
}
