package athena

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// validDuckDBHiveFormats lists the file formats supported for Hive tables on Athena DuckDB.
// ORC and TEXTFILE are not supported (CSV replaces TEXTFILE).
var validDuckDBHiveFormats = map[string]bool{
	"PARQUET": true,
	"CSV":     true,
	"JSON":    true,
	"AVRO":    true,
}

// validDuckDBIcebergFormats lists the data file formats supported for Iceberg tables on Athena DuckDB.
var validDuckDBIcebergFormats = map[string]bool{
	"PARQUET": true,
}

// duckdbUnsupportedStrategies lists materialization strategies that require SQL features
// unsupported on Athena DuckDB (such as MERGE INTO).
var duckdbUnsupportedStrategies = map[pipeline.MaterializationStrategy]bool{
	pipeline.MaterializationStrategyMerge:        true,
	pipeline.MaterializationStrategySCD2ByColumn: true,
	pipeline.MaterializationStrategySCD2ByTime:   true,
}

// ResolveEngine returns the normalized Athena engine for an asset ("trino" or "duckdb"),
// defaulting to EngineTrino when unset.
func ResolveEngine(asset *pipeline.Asset) string {
	if asset == nil {
		return EngineTrino
	}
	return NormalizeEngine(asset.Athena.Engine)
}

// IsDuckDBEngine reports whether the asset is configured to run on Amazon Athena powered by DuckDB.
func IsDuckDBEngine(asset *pipeline.Asset) bool {
	return ResolveEngine(asset) == EngineDuckDB
}

func validateDuckDBTableOptions(asset *pipeline.Asset) error {
	cfg := asset.Athena

	if tt := strings.ToLower(strings.TrimSpace(cfg.TableType)); tt != "" && tt != tableTypeIceberg && tt != tableTypeHive {
		return fmt.Errorf("athena.table_type must be 'iceberg' or 'hive', got %q", cfg.TableType)
	}
	tableType := resolveAthenaTableType(asset)

	if f := strings.ToUpper(strings.TrimSpace(cfg.Format)); f != "" {
		if f == "TEXTFILE" {
			return errors.New("athena.format 'TEXTFILE' is not supported on Athena DuckDB; use 'CSV' instead")
		}
		if tableType == tableTypeIceberg {
			if !validDuckDBIcebergFormats[f] {
				return fmt.Errorf("athena.format %q is not supported for Iceberg tables on Athena DuckDB; supported format is PARQUET", cfg.Format)
			}
		} else if !validDuckDBHiveFormats[f] {
			return fmt.Errorf("athena.format %q is not supported for Hive tables on Athena DuckDB; supported formats are PARQUET, CSV, JSON, AVRO", cfg.Format)
		}
	}

	if len(cfg.BucketedBy) > 0 || cfg.BucketCount != 0 {
		return errors.New("athena.bucketed_by and athena.bucket_count are not supported on Athena DuckDB")
	}
	if (cfg.Optimize != nil && *cfg.Optimize) || (cfg.Vacuum != nil && *cfg.Vacuum) {
		return errors.New("athena.optimize and athena.vacuum are not supported on Athena DuckDB; run table maintenance on a Trino workgroup")
	}

	for k := range cfg.TableProperties {
		if strings.TrimSpace(k) == "" {
			return errors.New("athena.table_properties keys must not be empty")
		}
	}

	if duckdbUnsupportedStrategies[asset.Materialization.Strategy] {
		return fmt.Errorf("materialization strategy %s is not supported on Athena DuckDB (MERGE INTO is not supported)", asset.Materialization.Strategy)
	}
	if tableType == tableTypeHive && athenaIcebergOnlyStrategies[asset.Materialization.Strategy] {
		return fmt.Errorf("materialization strategy %s is not supported when athena.table_type is 'hive'; Athena supports it only for Iceberg tables", asset.Materialization.Strategy)
	}

	return nil
}

func requireAthenaTableLocation(asset *pipeline.Asset, defaultLocation string) (string, error) {
	loc := resolveAthenaLocation(asset, defaultLocation)
	if loc == "" {
		return "", errors.New("table materialization on Athena requires an S3 location: set athena.location on the asset or query_results_path on the connection")
	}
	return loc, nil
}

func isSimpleSQLIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		isLetter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
		isDigit := r >= '0' && r <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func formatDuckDBAthenaWithKey(key string) string {
	trimmed := strings.TrimSpace(key)
	if isSimpleSQLIdentifier(trimmed) {
		return trimmed
	}
	return fmt.Sprintf("'%s'", escapeAthenaString(trimmed))
}

func buildSortedDuckDBAthenaWithProperties(props map[string]string) []string {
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
		formattedKey := formatDuckDBAthenaWithKey(k)
		// Hyphenated/dotted Glue & Iceberg properties (e.g. 'format-version', 'write.update.mode')
		// are always string literals in DuckDB-Athena WITH (...).
		var formattedVal string
		if isSimpleSQLIdentifier(strings.TrimSpace(k)) {
			formattedVal = athenaCTASPropertyValue(k, props[k])
		} else {
			formattedVal = fmt.Sprintf("'%s'", escapeAthenaString(props[k]))
		}
		out = append(out, fmt.Sprintf("%s=%s", formattedKey, formattedVal))
	}
	return out
}

func buildDuckDBAthenaWithProperties(asset *pipeline.Asset, location, tableSubpath string) []string {
	cfg := asset.Athena
	tableType := resolveAthenaTableType(asset)

	var props []string
	if tableType == tableTypeHive {
		format := strings.ToLower(strings.TrimSpace(cfg.Format))
		if format == "" {
			format = "parquet"
		}
		props = append(
			props,
			"type='HIVE'",
			fmt.Sprintf("format='%s'", format),
			fmt.Sprintf("location='%s/%s/'", location, tableSubpath),
		)
	} else {
		props = append(
			props,
			"type='ICEBERG'",
			fmt.Sprintf("location='%s/%s/'", location, tableSubpath),
		)
		if format := strings.ToLower(strings.TrimSpace(cfg.Format)); format != "" {
			props = append(props, fmt.Sprintf("format='%s'", format))
		}
	}

	if comp := strings.ToUpper(strings.TrimSpace(cfg.WriteCompression)); comp != "" {
		props = append(props, fmt.Sprintf("write_compression='%s'", comp))
	}

	return append(props, buildSortedDuckDBAthenaWithProperties(cfg.TableProperties)...)
}

func buildDuckDBPartitionClause(partCols []string) string {
	if len(partCols) == 0 {
		return ""
	}
	return fmt.Sprintf(" PARTITIONED BY (%s)", strings.Join(partCols, ", "))
}

func buildDuckDBCreateReplaceQuery(task *pipeline.Asset, query, location string) ([]string, error) {
	effectiveLoc, err := requireAthenaTableLocation(task, location)
	if err != nil {
		return nil, err
	}

	query = strings.TrimSuffix(query, ";")
	tempTableName := "__bruin_tmp_" + helpers.PrefixGenerator()
	partClause := buildDuckDBPartitionClause(effectivePartitionColumns(task))
	withProps := buildDuckDBAthenaWithProperties(task, effectiveLoc, tempTableName)

	return []string{
		fmt.Sprintf("CREATE TABLE %s%s WITH (%s) AS %s", tempTableName, partClause, strings.Join(withProps, ", "), query),
		"DROP TABLE IF EXISTS " + task.Name,
		fmt.Sprintf("ALTER TABLE %s RENAME TO %s", tempTableName, task.Name),
	}, nil
}

func buildDuckDBTempCTAS(tempTableName, effectiveLoc, query string) string {
	return fmt.Sprintf(
		"CREATE TABLE %s WITH (type='ICEBERG', location='%s/%s/') AS %s\n",
		tempTableName,
		effectiveLoc,
		tempTableName,
		query,
	)
}

func buildDuckDBDDLQuery(asset *pipeline.Asset, location string, partCols []string) ([]string, error) {
	effectiveLoc, err := requireAthenaTableLocation(asset, location)
	if err != nil {
		return nil, err
	}

	columnDefs := make([]string, 0, len(asset.Columns))
	for _, col := range asset.Columns {
		columnDefs = append(columnDefs, athenaDDLColumnDef(col))
	}

	partitionedBy := ""
	if len(partCols) > 0 {
		partitionedBy = fmt.Sprintf("\nPARTITIONED BY (%s)", strings.Join(partCols, ", "))
	}

	withProps := buildDuckDBAthenaWithProperties(asset, effectiveLoc, asset.Name)

	ddlQuery := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (\n"+
			"%s\n"+
			")%s\n"+
			"WITH (%s)",
		asset.Name,
		strings.Join(columnDefs, ",\n"),
		partitionedBy,
		strings.Join(withProps, ", "),
	)

	return []string{ddlQuery}, nil
}

func buildDuckDBAddColumnsSQL(asset *pipeline.Asset, cols []sqlparser.Column) ([]string, error) {
	stmts := make([]string, len(cols))
	for i, col := range cols {
		name, err := byname.QuoteColumn(col.Name, EngineDuckDB)
		if err != nil {
			return nil, err
		}
		stmts[i] = fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", asset.Name, name, col.Type)
	}
	return stmts, nil
}
