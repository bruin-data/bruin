package fabric

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

var matMap = pipeline.AssetMaterializationMap{
	pipeline.MaterializationTypeView: {
		pipeline.MaterializationStrategyNone:          viewMaterializer,
		pipeline.MaterializationStrategyAppend:        errorMaterializer,
		pipeline.MaterializationStrategyCreateReplace: viewMaterializer,
		pipeline.MaterializationStrategyDeleteInsert:  errorMaterializer,
	},
	pipeline.MaterializationTypeTable: {
		pipeline.MaterializationStrategyNone:           buildCreateReplaceQuery,
		pipeline.MaterializationStrategyAppend:         buildAppendQuery,
		pipeline.MaterializationStrategyCreateReplace:  buildCreateReplaceQuery,
		pipeline.MaterializationStrategyDeleteInsert:   buildDeleteInsertQuery,
		pipeline.MaterializationStrategyMerge:          buildMergeQuery,
		pipeline.MaterializationStrategyTruncateInsert: buildTruncateInsertQuery,
		pipeline.MaterializationStrategyDDL:            buildDDLQuery,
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
	return "CREATE OR ALTER VIEW " + QuoteIdentifier(asset.Name) + " AS\n" + strings.TrimSuffix(query, ";"), nil
}

// buildCreateReplaceQuery uses a temp table swap pattern because Fabric doesn't support CREATE OR REPLACE TABLE.
func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	_, baseName := splitSchemaName(asset.Name)
	targetFullName := asset.Name
	tempFullName := asset.Name + "__bruin_tmp"
	backupFullName := asset.Name + "__bruin_backup"

	backupBase := baseName + "__bruin_backup"
	targetBase := baseName

	tempName := QuoteIdentifier(tempFullName)
	backupName := QuoteIdentifier(backupFullName)

	query = strings.TrimSuffix(query, ";")

	queries := []string{
		"DROP TABLE IF EXISTS " + tempName,
		"DROP TABLE IF EXISTS " + backupName,
		"CREATE TABLE " + tempName + " AS\n" + query,
		"IF OBJECT_ID('" + targetFullName + "', 'U') IS NOT NULL BEGIN EXEC sp_rename '" + targetFullName + "', '" + backupBase + "' END",
		"EXEC sp_rename '" + tempFullName + "', '" + targetBase + "'",
		"DROP TABLE IF EXISTS " + backupName,
	}

	return strings.Join(queries, ";\n") + ";", nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return insertInto(asset, strings.TrimSuffix(query, ";"))
}

// insertInto is byname.InsertInto with the target quoted, as Fabric's other statements write it.
func insertInto(asset *pipeline.Asset, source string) (string, error) {
	quoted := *asset
	quoted.Name = QuoteIdentifier(asset.Name)
	return byname.InsertInto(&quoted, source)
}

func buildDeleteInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(asset, "Fabric"); err != nil {
		return "", err
	}

	if len(asset.Columns) == 0 {
		return "", errors.New("delete+insert strategy requires columns to be defined")
	}

	pkCols := getPrimaryKeyColumns(asset)
	if len(pkCols) == 0 {
		return "", errors.New("delete+insert strategy requires primary key columns")
	}

	tableName := QuoteIdentifier(asset.Name)
	tempName := QuoteIdentifier(asset.Name + "__bruin_tmp")

	deleteCondition := buildDeleteCondition(pkCols, tableName, tempName)
	if asset.Materialization.Strategy == pipeline.MaterializationStrategyMerge {
		deleteCondition = buildMergeDeleteCondition(asset, tableName, tempName)
	}
	query = strings.TrimSuffix(query, ";")
	insert, err := insertInto(asset, "SELECT * FROM "+tempName)
	if err != nil {
		return "", err
	}

	queries := []string{
		"DROP TABLE IF EXISTS " + tempName,
		"CREATE TABLE " + tempName + " AS\n" + query,
		"DELETE FROM " + tableName + " WHERE EXISTS (\n  SELECT 1 FROM " + tempName + " WHERE " + deleteCondition + "\n)",
		insert,
		"DROP TABLE IF EXISTS " + tempName,
	}

	return strings.Join(queries, ";\n") + ";", nil
}

// buildMergeQuery falls back to delete+insert because Fabric MERGE is limited.
func buildMergeQuery(asset *pipeline.Asset, query string) (string, error) {
	// The delete+insert fallback has no merge match condition to attach the predicate to.
	if strings.TrimSpace(asset.Materialization.IncrementalPredicate) != "" {
		return "", errors.New("incremental_predicate is not supported for Fabric merge materialization")
	}

	return buildDeleteInsertQuery(asset, query)
}

func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	tableName := QuoteIdentifier(asset.Name)
	schemaName, _ := splitSchemaName(asset.Name)
	tempFullName := "__bruin_tmp_" + helpers.PrefixGenerator()
	if schemaName != "" {
		tempFullName = schemaName + "." + tempFullName
	}
	tempName := QuoteIdentifier(tempFullName)
	query = strings.TrimSuffix(query, ";")
	insert, err := insertInto(asset, "SELECT * FROM "+tempName)
	if err != nil {
		return "", err
	}

	queries := []string{
		"CREATE TABLE " + tempName + " AS\n" + query,
		"TRUNCATE TABLE " + tableName,
		insert,
		"DROP TABLE IF EXISTS " + tempName,
	}
	return strings.Join(queries, ";\n") + ";", nil
}

func buildDDLQuery(asset *pipeline.Asset, _ string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	columnDefs := make([]string, 0, len(asset.Columns)+1)
	primaryKeys := make([]string, 0)
	for _, col := range asset.Columns {
		if col.Type == "" {
			return "", fmt.Errorf("materialization strategy %s requires column %q to have a type", asset.Materialization.Strategy, col.Name)
		}

		definition := fmt.Sprintf("    %s %s", QuoteIdentifier(col.Name), col.SQLType())
		if col.PrimaryKey || !col.Nullable.Bool() {
			definition += " NOT NULL"
		}
		columnDefs = append(columnDefs, definition)

		if col.PrimaryKey {
			primaryKeys = append(primaryKeys, QuoteIdentifier(col.Name))
		}
	}

	if len(primaryKeys) > 0 {
		columnDefs = append(columnDefs, fmt.Sprintf("    PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	return fmt.Sprintf(
		"IF OBJECT_ID('%s', 'U') IS NULL\nBEGIN\nCREATE TABLE %s (\n%s\n)\nEND;",
		strings.ReplaceAll(asset.Name, "'", "''"),
		QuoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
	), nil
}

func getPrimaryKeyColumns(asset *pipeline.Asset) []string {
	var pkCols []string
	for _, col := range asset.Columns {
		if col.PrimaryKey {
			pkCols = append(pkCols, col.Name)
		}
	}
	return pkCols
}

func buildDeleteCondition(pkCols []string, targetAlias, sourceAlias string) string {
	conditions := make([]string, len(pkCols))
	for i, col := range pkCols {
		conditions[i] = fmt.Sprintf("%s.%s = %s.%s", targetAlias, QuoteIdentifier(col), sourceAlias, QuoteIdentifier(col))
	}
	return strings.Join(conditions, " AND ")
}

// buildMergeDeleteCondition matches the merge keys. A key may hold NULL unless it is declared `nullable: false`, and
// `target.k = source.k` never matches NULL, so such a row would be inserted again on every run.
//
// Nullable keys need both parts. CHECKSUM is equal for equal values and for NULLs of the same type, which gives the
// optimizer an equality to hash on: the OR alone can compare every source row with every target row. The constant
// CASE gives both sides the same type, since equal values of different types can have different checksums. The second
// part decides the match, because different values can share a checksum, and lets the engine use an index on the key.
func buildMergeDeleteCondition(asset *pipeline.Asset, targetName, sourceName string) string {
	conditions := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		if !col.PrimaryKey {
			continue
		}

		target, source := targetName+"."+QuoteIdentifier(col.Name), sourceName+"."+QuoteIdentifier(col.Name)
		if !col.Nullable.Bool() {
			conditions = append(conditions, fmt.Sprintf("%s = %s", target, source))
			continue
		}
		conditions = append(conditions, fmt.Sprintf(
			"CHECKSUM(CASE WHEN 1 = 0 THEN %[2]s ELSE %[1]s END) = CHECKSUM(CASE WHEN 1 = 0 THEN %[1]s ELSE %[2]s END) AND (%[1]s = %[2]s OR (%[1]s IS NULL AND %[2]s IS NULL))",
			target, source,
		))
	}
	return strings.Join(conditions, " AND ")
}

func splitSchemaName(name string) (string, string) {
	if idx := strings.LastIndex(name, "."); idx != -1 {
		return name[:idx], name[idx+1:]
	}

	return "", name
}

// AddColumnsSQL adds each new column in its own ALTER, nullable, as ingestr does: Fabric warehouses only add
// nullable columns. The table is quoted per part, as the insert writes it.
func (db *DB) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		if dt := byname.ParseColumnType(col.Type, "fabric"); dt != nil {
			if fabricType, err := dt.SQL("fabric", nil); err == nil {
				col.Type = fabricType // main's Fabric generator, e.g. NVARCHAR(40) as VARCHAR(40): Fabric stores no NVARCHAR
			}
		}
		def, err := mssql.ColumnDefinition(col, "fabric", mssql.StringLengths{Varchar: "8000", Nvarchar: "8000"})
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD %s", QuoteIdentifier(asset.Name), def)
	}
	return stmts, nil
}
