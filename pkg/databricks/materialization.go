package databricks

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/bruin-data/bruin/pkg/tablename"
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
	pipeline.MaterializationTypeStreamingTable: {
		pipeline.MaterializationStrategyNone:           streamingTableMaterializer,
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
		pipeline.MaterializationStrategySCD2ByColumn:   buildSCD2ByColumnQuery,
		pipeline.MaterializationStrategySCD2ByTime:     buildSCD2QueryByTime,
	},
}

func errorMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	return nil, fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

var validDatabricksFileFormats = map[string]bool{
	"DELTA":   true,
	"PARQUET": true,
	"ORC":     true,
	"CSV":     true,
	"JSON":    true,
	"AVRO":    true,
	"ICEBERG": true,
}

// supportsReplace reports whether the asset's table format supports `CREATE OR REPLACE TABLE`
// and Delta-style DML (MERGE, DELETE, REPLACE WHERE). Databricks only supports these for Delta
// (the default format) and Iceberg tables.
func supportsReplace(asset *pipeline.Asset) bool {
	switch strings.ToUpper(strings.TrimSpace(asset.Databricks.FileFormat)) {
	case "", "DELTA", "ICEBERG":
		return true
	default:
		return false
	}
}

// strategiesRequiringDeltaDML lists table strategies that rely on MERGE or DELETE, which
// Databricks only supports for Delta and Iceberg tables.
var strategiesRequiringDeltaDML = map[pipeline.MaterializationStrategy]bool{
	pipeline.MaterializationStrategyMerge:        true,
	pipeline.MaterializationStrategyDeleteInsert: true,
	pipeline.MaterializationStrategyTimeInterval: true,
	pipeline.MaterializationStrategySCD2ByColumn: true,
	pipeline.MaterializationStrategySCD2ByTime:   true,
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// ValidateTableOptions validates Databricks-specific asset configuration options so `bruin validate`
// and `bruin run` agree on which configurations are supported.
func ValidateTableOptions(asset *pipeline.Asset) error {
	// materialization.cluster_by also enables liquid clustering, so its layout
	// conflicts must be checked even when the databricks block is empty.
	if asset.Databricks.IsZero() && len(asset.Materialization.ClusterBy) == 0 {
		return nil
	}

	cfg := asset.Databricks

	if ff := strings.TrimSpace(cfg.FileFormat); ff != "" {
		if !validDatabricksFileFormats[strings.ToUpper(ff)] {
			return fmt.Errorf("databricks.file_format %q is not supported; supported formats are delta, parquet, orc, csv, json, avro, iceberg", cfg.FileFormat)
		}
	}

	if !supportsReplace(asset) && asset.Materialization.Type == pipeline.MaterializationTypeTable {
		if strategiesRequiringDeltaDML[asset.Materialization.Strategy] {
			return fmt.Errorf("materialization strategy %s requires a delta or iceberg table; databricks.file_format %q does not support MERGE or DELETE", asset.Materialization.Strategy, cfg.FileFormat)
		}
		if strings.TrimSpace(cfg.ReplaceWhere) != "" {
			return fmt.Errorf("databricks.replace_where requires a delta or iceberg table; databricks.file_format %q does not support it", cfg.FileFormat)
		}
	}

	if strings.TrimSpace(cfg.Location) != "" && strings.TrimSpace(cfg.LocationRoot) != "" {
		return errors.New("databricks.location and databricks.location_root cannot both be set")
	}

	liquidCols := effectiveLiquidClusterBy(asset)
	autoCluster := cfg.LiquidClusteredByAuto != nil && *cfg.LiquidClusteredByAuto
	if autoCluster && len(liquidCols) > 0 {
		return errors.New("databricks.liquid_clustered_by_auto cannot be combined with liquid_clustered_by or materialization.cluster_by")
	}
	if (autoCluster || len(liquidCols) > 0) && strings.TrimSpace(asset.Materialization.PartitionBy) != "" {
		return errors.New("databricks liquid clustering cannot be combined with materialization.partition_by")
	}
	if (autoCluster || len(liquidCols) > 0) && len(cfg.BucketedBy) > 0 {
		return errors.New("databricks liquid clustering cannot be combined with databricks.bucketed_by")
	}
	if (autoCluster || len(liquidCols) > 0) && len(cfg.ZOrder) > 0 {
		return errors.New("databricks liquid clustering cannot be combined with databricks.zorder")
	}

	if len(cfg.BucketedBy) > 0 && cfg.Buckets <= 0 {
		return errors.New("databricks.buckets must be greater than 0 when databricks.bucketed_by is set")
	}
	if cfg.Buckets > 0 && len(cfg.BucketedBy) == 0 {
		return errors.New("databricks.bucketed_by is required when databricks.buckets is set")
	}
	if cfg.Buckets < 0 {
		return errors.New("databricks.buckets must be greater than 0")
	}

	for k := range cfg.TblProperties {
		if strings.TrimSpace(k) == "" {
			return errors.New("databricks.tblproperties keys must not be empty")
		}
	}
	for k := range cfg.Tags {
		if strings.TrimSpace(k) == "" {
			return errors.New("databricks.tags keys must not be empty")
		}
	}
	if _, err := buildGrantStatements(asset, "TABLE"); err != nil {
		return err
	}

	if !cfg.Schedule.IsZero() {
		if asset.Materialization.Type != pipeline.MaterializationTypeMaterializedView &&
			asset.Materialization.Type != pipeline.MaterializationTypeStreamingTable {
			return errors.New("databricks.schedule is only supported for materialized_view and streaming_table assets")
		}
		hasCron := strings.TrimSpace(cfg.Schedule.Cron) != ""
		hasEvery := strings.TrimSpace(cfg.Schedule.Every) != ""
		if hasCron && hasEvery {
			return errors.New("databricks.schedule cannot set both cron and every")
		}
		if !hasCron && !hasEvery {
			return errors.New("databricks.schedule requires either cron or every")
		}
	}

	if strings.TrimSpace(cfg.ReplaceWhere) != "" &&
		(asset.Materialization.Type != pipeline.MaterializationTypeTable || asset.Materialization.Strategy != pipeline.MaterializationStrategyAppend) {
		return errors.New("databricks.replace_where is only supported for table assets with the append strategy")
	}

	if asset.Materialization.Type == pipeline.MaterializationTypeView {
		if cfg.FileFormat != "" || cfg.Location != "" || cfg.LocationRoot != "" ||
			len(cfg.LiquidClusteredBy) > 0 || autoCluster || len(cfg.BucketedBy) > 0 ||
			len(cfg.ZOrder) > 0 || (cfg.Optimize != nil && *cfg.Optimize) {
			return errors.New("table layout and storage options under databricks are not supported for views")
		}
	}

	return nil
}

func effectiveLiquidClusterBy(asset *pipeline.Asset) []string {
	if len(asset.Databricks.LiquidClusteredBy) > 0 {
		return asset.Databricks.LiquidClusteredBy
	}
	return asset.Materialization.ClusterBy
}

func resolveLocation(asset *pipeline.Asset) string {
	if loc := strings.TrimSpace(asset.Databricks.Location); loc != "" {
		return loc
	}
	if root := strings.TrimRight(strings.TrimSpace(asset.Databricks.LocationRoot), "/"); root != "" {
		parts := strings.Split(asset.Name, ".")
		tableName := parts[len(parts)-1]
		return root + "/" + tableName
	}
	return ""
}

func formatTblProperties(props map[string]string) string {
	if len(props) == 0 {
		return ""
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, fmt.Sprintf("'%s' = '%s'", escapeSQLString(k), escapeSQLString(props[k])))
	}
	return "TBLPROPERTIES (" + strings.Join(pairs, ", ") + ")"
}

func formatScheduleClause(s *pipeline.DatabricksSchedule) string {
	if s.IsZero() {
		return ""
	}
	if cron := strings.TrimSpace(s.Cron); cron != "" {
		clause := fmt.Sprintf("SCHEDULE CRON '%s'", escapeSQLString(cron))
		if tz := strings.TrimSpace(s.Timezone); tz != "" {
			clause += fmt.Sprintf(" AT TIME ZONE '%s'", escapeSQLString(tz))
		}
		return clause
	}
	return "SCHEDULE EVERY " + strings.TrimSpace(s.Every)
}

func buildTagStatement(asset *pipeline.Asset, objectType string) string {
	if len(asset.Databricks.Tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(asset.Databricks.Tags))
	for k := range asset.Databricks.Tags {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	entries := make([]string, 0, len(keys))
	for _, k := range keys {
		v := asset.Databricks.Tags[k]
		if v == "" {
			entries = append(entries, fmt.Sprintf("'%s'", escapeSQLString(k)))
		} else {
			entries = append(entries, fmt.Sprintf("'%s' = '%s'", escapeSQLString(k), escapeSQLString(v)))
		}
	}
	return fmt.Sprintf("ALTER %s %s SET TAGS (%s)", objectType, asset.Name, strings.Join(entries, ", "))
}

func buildGrantStatements(asset *pipeline.Asset, objectType string) ([]string, error) {
	if len(asset.Databricks.Grants) == 0 {
		return nil, nil
	}
	privs := make([]string, 0, len(asset.Databricks.Grants))
	for priv := range asset.Databricks.Grants {
		if strings.TrimSpace(priv) == "" {
			return nil, errors.New("databricks.grants privilege must not be empty")
		}
		privs = append(privs, priv)
	}
	slices.Sort(privs)

	statements := make([]string, 0, len(privs))
	for _, priv := range privs {
		principals := asset.Databricks.Grants[priv]
		if len(principals) == 0 {
			return nil, fmt.Errorf("databricks.grants[%q] must specify at least one principal", priv)
		}
		for _, principal := range principals {
			p := strings.TrimSpace(principal)
			if p == "" {
				return nil, fmt.Errorf("databricks.grants[%q] contains an empty principal", priv)
			}
			cleanPrincipal := strings.Trim(p, "`")
			statements = append(statements, fmt.Sprintf("GRANT %s ON %s %s TO `%s`", strings.ToUpper(strings.TrimSpace(priv)), objectType, asset.Name, cleanPrincipal))
		}
	}
	return statements, nil
}

func buildPostStatements(asset *pipeline.Asset, tagObjectType, grantObjectType string, allowOptimize bool) ([]string, error) {
	var stmts []string
	if tagStmt := buildTagStatement(asset, tagObjectType); tagStmt != "" {
		stmts = append(stmts, tagStmt)
	}
	if allowOptimize {
		if len(asset.Databricks.ZOrder) > 0 {
			stmts = append(stmts, fmt.Sprintf("OPTIMIZE %s ZORDER BY (%s)", asset.Name, strings.Join(asset.Databricks.ZOrder, ", ")))
		} else if asset.Databricks.Optimize != nil && *asset.Databricks.Optimize {
			stmts = append(stmts, "OPTIMIZE "+asset.Name)
		}
	}
	grants, err := buildGrantStatements(asset, grantObjectType)
	if err != nil {
		return nil, err
	}
	stmts = append(stmts, grants...)
	return stmts, nil
}

// withTablePostStatements appends the table-level post statements (tags, optimize, grants)
// to the statements produced by a table materialization strategy.
func withTablePostStatements(asset *pipeline.Asset, stmts []string) ([]string, error) {
	post, err := buildPostStatements(asset, "TABLE", "TABLE", true)
	if err != nil {
		return nil, err
	}
	return append(stmts, post...), nil
}

func buildTableClauses(asset *pipeline.Asset, includeUsingAndLocation bool) []string {
	var clauses []string
	if includeUsingAndLocation {
		if ff := strings.TrimSpace(asset.Databricks.FileFormat); ff != "" {
			clauses = append(clauses, "USING "+strings.ToUpper(ff))
		}
	}
	if asset.Materialization.PartitionBy != "" {
		clauses = append(clauses, fmt.Sprintf("PARTITIONED BY (%s)", asset.Materialization.PartitionBy))
	}
	if asset.Databricks.LiquidClusteredByAuto != nil && *asset.Databricks.LiquidClusteredByAuto {
		clauses = append(clauses, "CLUSTER BY AUTO")
	} else if clusterCols := effectiveLiquidClusterBy(asset); len(clusterCols) > 0 {
		clauses = append(clauses, "CLUSTER BY ("+strings.Join(clusterCols, ", ")+")")
	}
	if len(asset.Databricks.BucketedBy) > 0 && asset.Databricks.Buckets > 0 {
		clauses = append(clauses, fmt.Sprintf("CLUSTERED BY (%s) INTO %d BUCKETS", strings.Join(asset.Databricks.BucketedBy, ", "), asset.Databricks.Buckets))
	}
	if includeUsingAndLocation {
		if loc := resolveLocation(asset); loc != "" {
			clauses = append(clauses, fmt.Sprintf("LOCATION '%s'", escapeSQLString(loc)))
		}
	}
	if tblProps := formatTblProperties(asset.Databricks.TblProperties); tblProps != "" {
		clauses = append(clauses, tblProps)
	}
	return clauses
}

func viewMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	viewStmt := "CREATE OR REPLACE VIEW " + asset.Name
	if tblProps := formatTblProperties(asset.Databricks.TblProperties); tblProps != "" {
		viewStmt += "\n" + tblProps
	}
	viewStmt += " AS " + query
	post, err := buildPostStatements(asset, "VIEW", "VIEW", false)
	if err != nil {
		return nil, err
	}
	stmts := make([]string, 0, 2+len(post))
	stmts = append(
		stmts,
		fmt.Sprintf("DROP TABLE IF EXISTS %s;", asset.Name),
		viewStmt,
	)
	return append(stmts, post...), nil
}

func materializedViewMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	parts := []string{"CREATE OR REPLACE MATERIALIZED VIEW " + asset.Name}
	parts = append(parts, buildTableClauses(asset, false)...)
	if sched := formatScheduleClause(asset.Databricks.Schedule); sched != "" {
		parts = append(parts, sched)
	}
	stmt := strings.Join(parts, "\n") + " AS\n" + query
	post, err := buildPostStatements(asset, "MATERIALIZED VIEW", "TABLE", false)
	if err != nil {
		return nil, err
	}
	return append([]string{stmt}, post...), nil
}

func streamingTableMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	parts := []string{"CREATE OR REFRESH STREAMING TABLE " + asset.Name}
	parts = append(parts, buildTableClauses(asset, false)...)
	if sched := formatScheduleClause(asset.Databricks.Schedule); sched != "" {
		parts = append(parts, sched)
	}
	stmt := strings.Join(parts, "\n") + " AS\n" + query
	post, err := buildPostStatements(asset, "STREAMING TABLE", "TABLE", false)
	if err != nil {
		return nil, err
	}
	return append([]string{stmt}, post...), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	var clause string
	if rw := strings.TrimSpace(asset.Databricks.ReplaceWhere); rw != "" {
		clause = "REPLACE WHERE " + rw
	}
	stmt, err := byname.InsertIntoWithClause(asset, clause, query)
	if err != nil {
		return nil, err
	}
	return withTablePostStatements(asset, []string{stmt})
}

func buildIncrementalQuery(task *pipeline.Asset, query string) ([]string, error) {
	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return nil, err
	}

	queries := []string{
		fmt.Sprintf("CREATE TEMPORARY VIEW %s AS %s\n", tempTableName, query),
		"\n" + ansisql.BuildIncrementalDelete(task.Name, fmt.Sprintf("%s in (SELECT DISTINCT %s FROM %s)", mat.IncrementalKey, mat.IncrementalKey, tempTableName), mat.IncrementalPredicate),
		insert,
		"DROP VIEW IF EXISTS " + tempTableName,
	}

	return withTablePostStatements(task, queries)
}

func buildTruncateInsertQuery(task *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}
	insert, err := byname.InsertInto(task, strings.TrimSuffix(query, ";"))
	if err != nil {
		return nil, err
	}
	queries := []string{
		"TRUNCATE TABLE " + task.Name,
		insert,
	}
	return withTablePostStatements(task, queries)
}

func buildMergeQuery(asset *pipeline.Asset, query string) ([]string, error) {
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
	for _, col := range asset.Columns {
		if !col.PrimaryKey {
			continue
		}
		// `=` never matches NULL, so a row with a NULL key would be inserted again on every run.
		operator := "<=>"
		if !col.Nullable.Bool() {
			operator = "="
		}
		on = append(on, fmt.Sprintf("target.%s %s source.%s", col.Name, operator, col.Name))
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

	allColumnValues := strings.Join(columnNames, ", ")

	mergeKeyword := "MERGE INTO"
	if asset.Databricks.MergeWithSchemaEvolution != nil && *asset.Databricks.MergeWithSchemaEvolution {
		mergeKeyword = "MERGE WITH SCHEMA EVOLUTION INTO"
	}

	mergeLines := []string{
		fmt.Sprintf("%s %s target", mergeKeyword, asset.Name),
		fmt.Sprintf("USING (%s) source ON %s", strings.TrimSuffix(query, ";"), onQuery),
	}

	if len(mergeColumns) > 0 {
		matchedUpdateStatements := make([]string, 0, len(mergeColumns))
		for _, col := range mergeColumns {
			if col.MergeSQL != "" {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("%s = %s", col.Name, col.MergeSQL))
			} else {
				matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("%s = source.%s", col.Name, col.Name))
			}
		}

		matchedUpdateQuery := strings.Join(matchedUpdateStatements, ", ")
		mergeLines = append(mergeLines, "WHEN MATCHED THEN UPDATE SET "+matchedUpdateQuery)
	}

	mergeLines = append(mergeLines, fmt.Sprintf("WHEN NOT MATCHED THEN INSERT(%s) VALUES(%s)", allColumnValues, allColumnValues))

	// Join all lines into a single MERGE statement
	mergeQuery := strings.Join(mergeLines, "\n")

	return withTablePostStatements(asset, []string{mergeQuery})
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) ([]string, error) {
	mat := task.Materialization

	// Handle SCD2 strategies with full refresh
	if mat.Strategy == pipeline.MaterializationStrategySCD2ByTime {
		return buildSCD2ByTimefullRefresh(task, query)
	}

	if mat.Strategy == pipeline.MaterializationStrategySCD2ByColumn {
		return buildSCD2ByColumnfullRefresh(task, query)
	}

	if err := ValidateTableOptions(task); err != nil {
		return nil, err
	}

	cb, ok := tablename.For("databricks")
	if !ok {
		return []string{}, errors.New("databricks table-name capability not found")
	}
	tn, err := cb.Parse(task.Name, tablename.Defaults{})
	if err != nil {
		return []string{}, fmt.Errorf("databricks asset names must be in the format `schema.table` or `catalog.schema.table`: %w", err)
	}

	query = strings.TrimSuffix(query, ";")

	tableClauses := buildTableClauses(task, true)
	createAs := func(createKeyword, tableName string) string {
		if len(tableClauses) == 0 {
			return fmt.Sprintf("%s %s AS %s", createKeyword, tableName, query)
		}
		parts := append([]string{createKeyword + " " + tableName}, tableClauses...)
		return strings.Join(parts, "\n") + " AS\n" + query
	}

	if len(tableClauses) > 0 && supportsReplace(task) {
		return withTablePostStatements(task, []string{createAs("CREATE OR REPLACE TABLE", task.Name)})
	}

	// Databricks supports REPLACE only for Delta and Iceberg tables, so other formats are created
	// with a plain CREATE TABLE. A table with an explicit storage location is dropped and recreated
	// in place, since a staging table cannot share the target's location.
	if !supportsReplace(task) && resolveLocation(task) != "" {
		return withTablePostStatements(task, []string{
			fmt.Sprintf(`DROP TABLE IF EXISTS %s;`, task.Name),
			createAs("CREATE TABLE", task.Name),
		})
	}

	// Stage the temp table in the same catalog/schema as the target so the existing table is only
	// replaced once the query has succeeded.
	tempTableName := tn.QualifiedSchema(".") + ".__bruin_tmp_" + helpers.PrefixGenerator()

	return withTablePostStatements(task, []string{
		createAs("CREATE TABLE", tempTableName) + ";",
		fmt.Sprintf(`DROP TABLE IF EXISTS %s;`, task.Name),
		fmt.Sprintf(`ALTER TABLE %s RENAME TO %s;`, tempTableName, task.Name),
	})
}

func buildTimeIntervalQuery(asset *pipeline.Asset, query string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity == "" {
		return nil, errors.New("time_granularity is required for time_interval strategy")
	}

	if asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityTimestamp && asset.Materialization.TimeGranularity != pipeline.MaterializationTimeGranularityDate {
		return nil, errors.New("time_granularity must be either 'date', or 'timestamp'")
	}

	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	insert, err := byname.InsertInto(asset, query)
	if err != nil {
		return nil, err
	}
	queries := []string{
		fmt.Sprintf(`DELETE FROM %s WHERE %s BETWEEN '%s' AND '%s'`,
			asset.Name,
			asset.Materialization.IncrementalKey,
			startVar,
			endVar),
		insert,
	}

	return withTablePostStatements(asset, queries)
}

func buildDDLQuery(asset *pipeline.Asset, query string) ([]string, error) {
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}
	columnDefs := make([]string, 0, len(asset.Columns))
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	inlinePK := len(primaryKeys) == 1

	for _, col := range asset.Columns {
		def := fmt.Sprintf("%s %s", col.Name, col.SQLType())
		if !col.Nullable.Bool() {
			def += " NOT NULL"
		}
		if col.PrimaryKey && inlinePK {
			def += " PRIMARY KEY"
		}
		if col.Description != "" {
			def += fmt.Sprintf(" COMMENT '%s'", escapeSQLString(col.Description))
		}
		columnDefs = append(columnDefs, def)
	}

	if len(primaryKeys) > 1 {
		columnDefs = append(columnDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	ddl := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n%s\n)",
		asset.Name,
		strings.Join(columnDefs, ",\n"),
	)

	if clauses := buildTableClauses(asset, true); len(clauses) > 0 {
		ddl += "\n" + strings.Join(clauses, "\n")
	}

	post, err := buildPostStatements(asset, "TABLE", "TABLE", false)
	if err != nil {
		return nil, err
	}
	return append([]string{ddl}, post...), nil
}

func buildSCD2ByColumnfullRefresh(asset *pipeline.Asset, query string) ([]string, error) {
	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'scd2_by_column' requires the `primary_key` field to be set on at least one column")
	}

	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	query = strings.TrimSuffix(query, ";")

	validFromExpr := "CURRENT_TIMESTAMP()"
	if asset.Materialization.IncrementalKey != "" {
		validFromExpr = asset.Materialization.IncrementalKey
	}

	stmt := fmt.Sprintf(
		`%s AS
SELECT
  %s AS _valid_from,
  src.*,
  TIMESTAMP '9999-12-31 00:00:00' AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src`,
		scd2CreateTablePrefix(asset),
		validFromExpr,
		strings.TrimSpace(query),
	)

	return withTablePostStatements(asset, []string{stmt})
}

func buildSCD2ByTimefullRefresh(asset *pipeline.Asset, query string) ([]string, error) {
	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for scd2_by_time strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, errors.New("materialization strategy 'scd2_by_time' requires the `primary_key` field to be set on at least one column")
	}

	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	query = strings.TrimSuffix(query, ";")
	incrementalKey := asset.Materialization.IncrementalKey

	stmt := fmt.Sprintf(
		`%s AS
SELECT
  %s AS _valid_from,
  src.*,
  TIMESTAMP '9999-12-31 00:00:00' AS _valid_until,
  TRUE AS _is_current
FROM (
%s
) AS src`,
		scd2CreateTablePrefix(asset),
		incrementalKey,
		strings.TrimSpace(query),
	)

	return withTablePostStatements(asset, []string{stmt})
}

// scd2CreateTablePrefix builds the `CREATE OR REPLACE TABLE` header, including any
// Databricks table clauses, used by the SCD2 full-refresh builders.
func scd2CreateTablePrefix(asset *pipeline.Asset) string {
	parts := append([]string{"CREATE OR REPLACE TABLE " + asset.Name}, buildTableClauses(asset, true)...)
	return strings.Join(parts, "\n")
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) ([]string, error) {
	query = strings.TrimRight(query, ";")

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column",
			asset.Materialization.Strategy)
	}
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	incrementalKey := asset.Materialization.IncrementalKey

	var (
		compareConds     = make([]string, 0, len(asset.Columns)-len(primaryKeys))
		compareCondsS1T1 = make([]string, 0, len(asset.Columns)-len(primaryKeys))
		insertCols       = make([]string, 0, len(asset.Columns))
		insertValues     = make([]string, 0, len(asset.Columns))
	)

	for _, col := range asset.Columns {
		colName := col.Name
		switch col.Name {
		case "_is_current", "_valid_from", "_valid_until":
			return nil, fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		insertCols = append(insertCols, colName)
		insertValues = append(insertValues, "source."+colName)
		if !col.PrimaryKey {
			compareConds = append(compareConds,
				fmt.Sprintf("target.%s != source.%s", colName, colName))
			compareCondsS1T1 = append(compareCondsS1T1,
				fmt.Sprintf("t1.%s != s1.%s", colName, colName))
		}
	}

	insertCols, insertValues, err := byname.SCD2InsertColumns(asset, insertCols, insertValues, "source")
	if err != nil {
		return nil, err
	}
	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")

	validFromExpr := "CURRENT_TIMESTAMP()"
	validUntilUpdateExpr := "CURRENT_TIMESTAMP()"
	if incrementalKey != "" {
		validFromExpr = "source." + incrementalKey
		validUntilUpdateExpr = "source." + incrementalKey
	}
	insertValues = append(insertValues, validFromExpr, "TIMESTAMP '9999-12-31 00:00:00'", "TRUE")

	pkListUsing := strings.Join(primaryKeys, ", ")

	onConditions := make([]string, 0, len(primaryKeys)+1)
	for _, pk := range primaryKeys {
		onConditions = append(onConditions, fmt.Sprintf("target.%s = source.%s", pk, pk))
	}
	onConditions = append(onConditions, "target._is_current AND source._is_current")
	onCondition := strings.Join(onConditions, " AND ")

	var whereCondition string
	var matchedCondition string
	if len(compareCondsS1T1) > 0 {
		whereCondition = "(" + strings.Join(compareCondsS1T1, " OR ") + ")" + " AND t1._is_current"
		matchedCondition = strings.Join(compareConds, " OR ")
	} else {
		whereCondition = "FALSE AND t1._is_current"
		matchedCondition = "FALSE"
	}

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
    _valid_until = %s,
    _is_current  = FALSE

WHEN NOT MATCHED THEN
  INSERT (%s)
  VALUES (%s)

WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN
  UPDATE SET 
    _valid_until = CURRENT_TIMESTAMP(),
    _is_current  = FALSE`,
		asset.Name,
		strings.TrimSpace(query),
		asset.Name,
		pkListUsing,
		whereCondition,
		onCondition,
		matchedCondition,
		validUntilUpdateExpr,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
	)

	return withTablePostStatements(asset, []string{strings.TrimSpace(queryStr)})
}

func buildSCD2QueryByTime(asset *pipeline.Asset, query string) ([]string, error) {
	query = strings.TrimRight(query, ";")

	if asset.Materialization.IncrementalKey == "" {
		return nil, errors.New("incremental_key is required for scd2_by_time strategy")
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf(
			"materialization strategy %s requires the primary_key field to be set on at least one column",
			asset.Materialization.Strategy,
		)
	}
	if err := ValidateTableOptions(asset); err != nil {
		return nil, err
	}

	var (
		insertCols   = make([]string, 0, len(asset.Columns))
		insertValues = make([]string, 0, len(asset.Columns))
	)
	for _, col := range asset.Columns {
		colName := col.Name
		switch col.Name {
		case "_valid_from", "_valid_until", "_is_current":
			return nil, fmt.Errorf("column name %s is reserved for SCD-2 and cannot be used", col.Name)
		}
		if col.Name == asset.Materialization.IncrementalKey {
			lcType := strings.ToLower(col.Type)
			if lcType != "timestamp" && lcType != "date" {
				return nil, errors.New("incremental_key must be TIMESTAMP or DATE in scd2_by_time strategy")
			}
		}
		insertCols = append(insertCols, colName)
		insertValues = append(insertValues, "source."+colName)
	}

	// Build USING clause for join
	pkListUsing := strings.Join(primaryKeys, ", ")

	incrementalKey := asset.Materialization.IncrementalKey
	insertCols, insertValues, err := byname.SCD2InsertColumns(asset, insertCols, insertValues, "source")
	if err != nil {
		return nil, err
	}
	insertCols = append(insertCols, "_valid_from", "_valid_until", "_is_current")
	insertValues = append(
		insertValues,
		"source."+incrementalKey,
		"TIMESTAMP '9999-12-31 00:00:00'",
		"TRUE",
	)

	// Build join conditions
	joinConds := make([]string, 0, len(primaryKeys)+1)
	for _, pk := range primaryKeys {
		joinConds = append(joinConds, fmt.Sprintf("target.%s = source.%s", pk, pk))
	}
	joinConds = append(joinConds, "target._is_current AND source._is_current")
	onCondition := strings.Join(joinConds, " AND ")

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
  WHERE  t1._valid_from < s1.%s AND t1._is_current
) AS source
ON  %s

WHEN MATCHED AND (
  target._valid_from < source.%s
) THEN
  UPDATE SET
    _valid_until = source.%s,
    _is_current  = FALSE

WHEN NOT MATCHED THEN
  INSERT (%s)
  VALUES (%s)

WHEN NOT MATCHED BY SOURCE AND target._is_current = TRUE THEN
  UPDATE SET 
    _valid_until = CURRENT_TIMESTAMP(),
    _is_current  = FALSE`,
		asset.Name,
		strings.TrimSpace(query),
		asset.Name,
		pkListUsing,
		incrementalKey,
		onCondition,
		incrementalKey,
		incrementalKey,
		strings.Join(insertCols, ", "),
		strings.Join(insertValues, ", "),
	)

	return withTablePostStatements(asset, []string{strings.TrimSpace(queryStr)})
}

// AddColumnsSQL adds the query's new columns in one ALTER, as ingestr does; Databricks has no ADD COLUMNS IF NOT EXISTS.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	defs := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "databricks")
		if err != nil {
			return nil, err
		}
		defs[i] = name + " " + col.Type
	}
	return []string{fmt.Sprintf("ALTER TABLE %s ADD COLUMNS (%s)", asset.Name, strings.Join(defs, ", "))}, nil
}

// DropNotNullSQL drops NOT NULL from one column per ALTER, as Databricks takes one ALTER COLUMN per statement.
func (db *DB) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(columns))
	for i, col := range columns {
		name, err := byname.QuoteColumn(col.Name, "databricks")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", asset.Name, name)
	}
	return stmts, nil
}
