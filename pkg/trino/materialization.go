package trino

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

func quoteIdentifier(identifier string) string {
	parts := strings.Split(identifier, ".")
	quotedParts := make([]string, len(parts))
	for i, part := range parts {
		quotedParts[i] = fmt.Sprintf(`"%s"`, part)
	}
	return strings.Join(quotedParts, ".")
}

// insertInto is byname.InsertInto on the asset's name quoted part by part, as the other statements write it.
func insertInto(asset *pipeline.Asset, source string) (string, error) {
	named := *asset
	named.Name = quoteIdentifier(asset.Name)
	return byname.InsertInto(&named, source)
}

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

func errorMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return "", fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimSuffix(query, ";")
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", quoteIdentifier(asset.Name), query), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return insertInto(asset, query)
}

func buildIncrementalQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(asset, "Trino"); err != nil {
		return "", err
	}

	mat := asset.Materialization
	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", mat.Strategy)
	}

	query = strings.TrimSuffix(query, ";")
	key := mat.IncrementalKey
	insert, err := insertInto(asset, fmt.Sprintf("SELECT * FROM (%s) AS new_data", query))
	if err != nil {
		return "", err
	}

	return fmt.Sprintf(
		`
DELETE FROM %s 
WHERE %s IN (
    SELECT DISTINCT %s 
    FROM (%s) AS new_data
);

%s;`,
		quoteIdentifier(asset.Name),
		key,
		key,
		query,
		insert,
	), nil
}

func buildMergeQuery(asset *pipeline.Asset, query string) (string, error) {
	return errorMaterializer(asset, query)
}

func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	// Trino may not support TRUNCATE for all connectors, use DELETE as fallback
	insert, err := byname.InsertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	queries := []string{
		"BEGIN",
		"DELETE FROM " + asset.Name,
		insert,
		"COMMIT",
	}
	return strings.Join(queries, ";\n") + ";", nil
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	mat := asset.Materialization
	query = strings.TrimSuffix(query, ";")

	withClauses := []string{"format = 'PARQUET'"}

	if mat.PartitionBy != "" {
		withClauses = append(withClauses, fmt.Sprintf("partitioning = ARRAY['%s']", mat.PartitionBy))
	}

	withClause := ""
	if len(withClauses) > 0 {
		withClause = fmt.Sprintf("WITH (%s)", strings.Join(withClauses, ", "))
	}

	return fmt.Sprintf(
		`
DROP TABLE IF EXISTS %s;
CREATE TABLE %s %s AS
%s;`,
		quoteIdentifier(asset.Name),
		quoteIdentifier(asset.Name),
		withClause,
		query,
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
		return "", errors.New("time_granularity must be either 'date', or 'timestamp'")
	}

	query = strings.TrimSuffix(query, ";")
	key := asset.Materialization.IncrementalKey

	timePrefix := "TIMESTAMP"
	startVar := "{{start_timestamp}}"
	endVar := "{{end_timestamp}}"
	if asset.Materialization.TimeGranularity == pipeline.MaterializationTimeGranularityDate {
		timePrefix = "DATE"
		startVar = "{{start_date}}"
		endVar = "{{end_date}}"
	}

	insert, err := insertInto(asset, query)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf(
		`
DELETE FROM %s 
WHERE %s BETWEEN %s '%s' AND %s '%s';

%s;`,
		quoteIdentifier(asset.Name),
		key,
		timePrefix,
		startVar,
		timePrefix,
		endVar,
		insert,
	), nil
}

func buildDDLQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		def := fmt.Sprintf("    %s %s", col.Name, col.SQLType())
		if col.Description != "" {
			// Escape single quotes in descriptions
			desc := strings.ReplaceAll(col.Description, `'`, `''`)
			def += fmt.Sprintf(" COMMENT '%s'", desc)
		}
		columnDefs = append(columnDefs, def)
	}

	// Build WITH clause for table properties
	withClauses := []string{"format = 'PARQUET'"}
	if asset.Materialization.PartitionBy != "" {
		withClauses = append(withClauses, fmt.Sprintf("partitioning = ARRAY['%s']", asset.Materialization.PartitionBy))
	}

	return fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s (
%s
) WITH (%s)`,
		quoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
		strings.Join(withClauses, ", "),
	), nil
}

func buildSCD2ByColumnQuery(asset *pipeline.Asset, query string) (string, error) {
	return errorMaterializer(asset, query)
}

func buildSCD2QueryByTime(asset *pipeline.Asset, query string) (string, error) {
	return errorMaterializer(asset, query)
}

// AddColumnsSQL adds the query's new columns, one ALTER per column as Trino takes them (and ingestr writes them), the
// table quoted as the insert quotes it.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "trino")
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", quoteIdentifier(asset.Name), name, col.Type)
	}
	return stmts, nil
}

// plainColumn is a column name Trino reads the same unquoted, apart from reserved words.
var plainColumn = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// DropNotNullSQL drops NOT NULL from one column per ALTER, as AddColumnsSQL adds them, with the name unquoted: Trino
// 476 looks a quoted name up with its quotes here (Column '"select"' does not exist), so one that needs them fails.
func (c *Client) DropNotNullSQL(asset *pipeline.Asset, columns []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(columns))
	for i, col := range columns {
		plain := false
		unquoted, err := sqlengine.ToIdentifier(col.Name, &plain).SQL("trino", nil)
		if err != nil || !plainColumn.MatchString(col.Name) || unquoted != col.Name {
			return nil, fmt.Errorf("Trino can't drop NOT NULL from a column whose name needs quotes (%s)", col.Name)
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", quoteIdentifier(asset.Name), col.Name)
	}
	return stmts, nil
}
