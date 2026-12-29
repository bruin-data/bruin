package dremio

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// quoteIdentifier quotes a possibly dotted identifier (schema.table) using ANSI
// double quotes. Dremio's SQL is ANSI compatible, so double-quoting identifiers
// is the correct behaviour.
func quoteIdentifier(identifier string) string {
	parts := strings.Split(identifier, ".")
	quoted := make([]string, len(parts))
	for i, part := range parts {
		quoted[i] = fmt.Sprintf(`"%s"`, part)
	}
	return strings.Join(quoted, ".")
}

// NewMaterializer builds a materializer that renders Dremio (ANSI) SQL.
// insertInto is byname.InsertInto on the asset's name quoted part by part, as the other statements write it.
func insertInto(asset *pipeline.Asset, source string) (string, error) {
	named := *asset
	named.Name = quoteIdentifier(asset.Name)
	return byname.InsertInto(&named, source)
}

func NewMaterializer(fullRefresh bool) *pipeline.Materializer {
	return &pipeline.Materializer{
		MaterializationMap: matMap(),
		FullRefresh:        fullRefresh,
	}
}

func matMap() pipeline.AssetMaterializationMap {
	return pipeline.AssetMaterializationMap{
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
			pipeline.MaterializationStrategyMerge:          errorMaterializer,
			pipeline.MaterializationStrategyTimeInterval:   buildTimeIntervalQuery,
			pipeline.MaterializationStrategyDDL:            buildDDLQuery,
			pipeline.MaterializationStrategySCD2ByColumn:   errorMaterializer,
			pipeline.MaterializationStrategySCD2ByTime:     errorMaterializer,
		},
	}
}

func errorMaterializer(asset *pipeline.Asset, query string) (string, error) {
	return "", fmt.Errorf("materialization strategy %s is not supported for materialization type %s and asset type %s", asset.Materialization.Strategy, asset.Materialization.Type, asset.Type)
}

func viewMaterializer(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimSuffix(query, ";")
	return fmt.Sprintf("CREATE OR REPLACE VIEW %s AS\n%s", quoteIdentifier(asset.Name), query), nil
}

func buildAppendQuery(asset *pipeline.Asset, query string) (string, error) {
	return insertInto(asset, strings.TrimSuffix(query, ";"))
}

func buildCreateReplaceQuery(asset *pipeline.Asset, query string) (string, error) {
	query = strings.TrimSuffix(query, ";")
	name := quoteIdentifier(asset.Name)
	return fmt.Sprintf(`
DROP TABLE IF EXISTS %s;
CREATE TABLE %s AS
%s;`, name, name, query), nil
}

func buildIncrementalQuery(asset *pipeline.Asset, query string) (string, error) {
	if err := ansisql.RejectDeleteInsertPredicate(asset, "Dremio"); err != nil {
		return "", err
	}

	mat := asset.Materialization
	if mat.IncrementalKey == "" {
		return "", fmt.Errorf("materialization strategy %s requires the `incremental_key` field to be set", mat.Strategy)
	}

	query = strings.TrimSuffix(query, ";")
	key := mat.IncrementalKey
	name := quoteIdentifier(asset.Name)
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
		name, key, key, query, insert,
	), nil
}

func buildTruncateInsertQuery(asset *pipeline.Asset, query string) (string, error) {
	insert, err := insertInto(asset, strings.TrimSuffix(query, ";"))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("TRUNCATE TABLE %s;\n%s;", quoteIdentifier(asset.Name), insert), nil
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
	name := quoteIdentifier(asset.Name)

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
		name, key, timePrefix, startVar, timePrefix, endVar, insert,
	), nil
}

func buildDDLQuery(asset *pipeline.Asset, query string) (string, error) {
	if len(asset.Columns) == 0 {
		return "", fmt.Errorf("materialization strategy %s requires the `columns` field to be set", asset.Materialization.Strategy)
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		def := fmt.Sprintf("    %s %s", col.Name, col.Type)
		if col.Description != "" {
			desc := strings.ReplaceAll(col.Description, `'`, `''`)
			def += fmt.Sprintf(" COMMENT '%s'", desc)
		}
		columnDefs = append(columnDefs, def)
	}

	return fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n%s\n)",
		quoteIdentifier(asset.Name),
		strings.Join(columnDefs, ",\n"),
	), nil
}

// AddColumnsSQL adds the query's new columns in one ALTER, the table quoted as the insert quotes it; Dremio has no
// ADD COLUMNS IF NOT EXISTS.
func (c *Client) AddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	defs := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, "dremio")
		if err != nil {
			return nil, err
		}
		defs[i] = name + " " + col.Type
	}
	return []string{fmt.Sprintf("ALTER TABLE %s ADD COLUMNS (%s)", quoteIdentifier(asset.Name), strings.Join(defs, ", "))}, nil
}
