package synapse

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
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
	},
}

func errorMaterializer(asset *pipeline.Asset, _ string) ([]string, error) {
	return nil, fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

func viewMaterializer(asset *pipeline.Asset, query string) ([]string, error) {
	queries := []string{
		fmt.Sprintf("DROP VIEW IF EXISTS %s;", asset.Name),
		fmt.Sprintf("CREATE VIEW %s AS %s;", asset.Name, query),
	}

	return queries, nil
}

func buildCreateReplaceQuery(task *pipeline.Asset, query string) ([]string, error) {
	mat := task.Materialization

	if len(mat.ClusterBy) > 0 {
		return []string{}, errors.New("MsSQL assets do not support `cluster_by`")
	}

	tempTableName := "#bruin_tmp_" + helpers.PrefixGenerator()

	queries := []string{
		fmt.Sprintf("SELECT tmp.* INTO %s FROM (%s) AS tmp;", tempTableName, query),
		fmt.Sprintf("IF OBJECT_ID('%s', 'U') IS NOT NULL DROP TABLE %s;", task.Name, task.Name),
		fmt.Sprintf("SELECT * INTO %s FROM %s;", task.Name, tempTableName),
		fmt.Sprintf("DROP TABLE %s;", tempTableName),
	}

	return []string{strings.Join(queries, "\n")}, nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) ([]string, error) {
	insert, err := byname.InsertInto(asset, query)
	if err != nil {
		return nil, err
	}
	return []string{insert}, nil
}

func buildIncrementalQuery(task *pipeline.Asset, query string) ([]string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(task, "Synapse"); err != nil {
		return nil, err
	}

	mat := task.Materialization
	strategy := pipeline.MaterializationStrategyDeleteInsert

	if mat.IncrementalKey == "" {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", strategy)
	}

	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()

	insert, err := byname.InsertInto(task, "SELECT * FROM "+tempTableName)
	if err != nil {
		return nil, err
	}
	queries := []string{
		fmt.Sprintf("SELECT alias.* INTO %s FROM (%s) AS alias;", tempTableName, query),
		fmt.Sprintf("DELETE FROM %s WHERE %s in (SELECT DISTINCT %s FROM %s);", task.Name, mat.IncrementalKey, mat.IncrementalKey, tempTableName),
		insert + ";",
		fmt.Sprintf("DROP TABLE %s;", tempTableName),
	}

	return queries, nil
}

func buildTruncateInsertQuery(task *pipeline.Asset, query string) ([]string, error) {
	// Use the shared ansisql implementation and split the result into individual queries
	result, err := ansisql.BuildTruncateInsertQuery(task, query)
	if err != nil {
		return nil, err
	}

	// Split the combined query into individual statements for Synapse
	// Remove the trailing semicolon and split by ";\n"
	result = strings.TrimSuffix(result, ";")
	queries := strings.Split(result, ";\n")

	// Add semicolons back to each query
	for i := range queries {
		queries[i] += ";"
	}

	return queries, nil
}

func buildMergeQuery(asset *pipeline.Asset, query string) ([]string, error) {
	if len(asset.Columns) == 0 {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	primaryKeys := asset.ColumnNamesWithPrimaryKey()
	if len(primaryKeys) == 0 {
		return []string{}, fmt.Errorf("materialization strategy %s requires the `primary_key` field to be set on at least one column", asset.Materialization.Strategy)
	}

	nonPrimaryKeys := asset.ColumnNamesWithUpdateOnMerge()
	columnNames, err := byname.WriteColumns(asset) // with schema evolution on, the query's columns, new ones included
	if err != nil {
		return nil, err
	}

	on := make([]string, 0, len(primaryKeys))
	for _, col := range asset.Columns {
		if col.PrimaryKey {
			on = append(on, mergeKeyCondition(col))
		}
	}
	on = ansisql.AddIncrementalPredicate(on, asset.Materialization.IncrementalPredicate)
	onQuery := strings.Join(on, " AND ")

	allColumnValues := strings.Join(columnNames, ", ")

	whenMatchedThenQuery := ""

	if len(nonPrimaryKeys) > 0 {
		matchedUpdateStatements := make([]string, 0, len(nonPrimaryKeys))
		for _, col := range nonPrimaryKeys {
			matchedUpdateStatements = append(matchedUpdateStatements, fmt.Sprintf("target.%s = source.%s", col, col))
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

	return []string{strings.Join(mergeLines, "\n") + ";"}, nil
}

// mergeKeyCondition matches one merge key. A key may hold NULL unless it is declared `nullable: false`, and
// `target.k = source.k` never matches NULL, so such a row would be inserted again on every run.
//
// Nullable keys need both parts. CHECKSUM is equal for equal values and for NULLs of the same type, which gives the
// optimizer an equality to hash on: the OR alone can compare every source row with every target row. The constant
// CASE gives both sides the same type, since equal values of different types can have different checksums. The second
// part decides the match, because different values can share a checksum, and lets the engine use an index on the key.
func mergeKeyCondition(col pipeline.Column) string {
	target, source := "target."+col.Name, "source."+col.Name
	if !col.Nullable.Bool() {
		return fmt.Sprintf("%s = %s", target, source)
	}

	return fmt.Sprintf(
		"CHECKSUM(CASE WHEN 1 = 0 THEN %[2]s ELSE %[1]s END) = CHECKSUM(CASE WHEN 1 = 0 THEN %[1]s ELSE %[2]s END) AND (%[1]s = %[2]s OR (%[1]s IS NULL AND %[2]s IS NULL))",
		target, source,
	)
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

	return queries, nil
}

func quoteIdentifier(identifier string) string {
	parts := strings.Split(identifier, ".")
	quotedParts := make([]string, 0, len(parts))
	for _, part := range parts {
		quotedParts = append(quotedParts, "["+strings.ReplaceAll(part, "]", "]]")+"]")
	}

	return strings.Join(quotedParts, ".")
}

func sqlStringLiteral(value string) string {
	return "N'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func buildDDLQuery(asset *pipeline.Asset, _ string) ([]string, error) {
	if len(asset.Columns) == 0 {
		return nil, fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	nameParts := strings.Split(asset.Name, ".")
	queries := make([]string, 0, 2)
	if len(nameParts) == 2 {
		schemaName := nameParts[0]
		queries = append(queries, fmt.Sprintf(
			"IF SCHEMA_ID(%s) IS NULL\n    EXEC(N'CREATE SCHEMA %s')",
			sqlStringLiteral(schemaName),
			strings.ReplaceAll(quoteIdentifier(schemaName), "'", "''"),
		))
	}

	columnDefs := make([]string, 0, len(asset.Columns)+1)
	primaryKeys := make([]string, 0)
	for _, col := range asset.Columns {
		if col.Type == "" {
			return nil, fmt.Errorf("materialization strategy %s requires column %q to have a type", asset.Materialization.Strategy, col.Name)
		}

		definition := fmt.Sprintf("    %s %s", quoteIdentifier(col.Name), col.SQLType())
		if col.Collation != "" {
			definition += " COLLATE " + col.Collation
		}
		if col.PrimaryKey || !col.Nullable.Bool() {
			definition += " NOT NULL"
		}
		if col.Default != "" {
			definition += " DEFAULT " + col.Default
		}
		columnDefs = append(columnDefs, definition)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, quoteIdentifier(col.Name))
		}
	}

	if len(primaryKeys) > 0 {
		columnDefs = append(columnDefs, fmt.Sprintf("    PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	queries = append(queries, fmt.Sprintf(
		"IF OBJECT_ID(%s, N'U') IS NULL\nBEGIN\nCREATE TABLE %s (\n%s\n)\nEND",
		sqlStringLiteral(asset.Name),
		quoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
	))

	return queries, nil
}
