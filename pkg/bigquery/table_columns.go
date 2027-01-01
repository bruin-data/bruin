package bigquery

import (
	"context"
	"fmt"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// TableColumnNames returns a table's column names in table order, or none when it does not exist.
func (d *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
	cols, err := d.TableColumns(ctx, tableName)
	if err != nil || cols == nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names, nil
}

// TableColumns returns a table's columns with their GoogleSQL types, in table order, or none when it does not
// exist. It reads the table like RelationExists: dataset.table in the connection's project, with tables.get,
// which is not billed.
func (d *Client) TableColumns(ctx context.Context, tableName string) ([]sqlparser.Column, error) {
	meta, err := d.tableMetadata(ctx, tableName)
	if meta == nil || err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	if meta.TableConstraints != nil && meta.TableConstraints.PrimaryKey != nil {
		for _, k := range meta.TableConstraints.PrimaryKey.Columns {
			keys[k] = true
		}
	}
	cols := make([]sqlparser.Column, len(meta.Schema))
	for i, f := range meta.Schema {
		cols[i] = sqlparser.Column{
			Name: f.Name, Type: fieldType(f),
			Required: f.Required && f.DefaultValueExpression == "", PrimaryKey: keys[f.Name],
		}
	}
	return cols, nil
}

// tableMetadata reads a table like RelationExists, or gives nil when it does not exist.
func (d *Client) tableMetadata(ctx context.Context, tableName string) (*bigquery.TableMetadata, error) {
	projectID, datasetID, tableID, err := d.relationRef(tableName)
	if err != nil {
		return nil, err
	}
	if err := d.ensureClientInitialized(ctx); err != nil {
		return nil, err
	}
	table := d.client.DatasetInProject(projectID, datasetID).Table(tableID)
	meta, err := table.Metadata(ctx)
	if isNotFound(err) {
		// a case-insensitive dataset resolves the name in any case, as RelationExists
		if table, err = d.tableIgnoringCase(ctx, projectID, datasetID, tableID); table == nil || err != nil {
			return nil, err
		}
		meta, err = table.Metadata(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read the columns of table '%s': %w", tableName, err)
	}
	return meta, nil
}

// QueryColumns returns a query's output columns with their types from a dry run, which is not billed.
func (d *Client) QueryColumns(ctx context.Context, q string) ([]sqlparser.Column, error) {
	stats, err := d.QueryDryRun(ctx, &query.Query{Query: q})
	if err != nil {
		return nil, err
	}
	cols := make([]sqlparser.Column, len(stats.Schema))
	for i, f := range stats.Schema {
		cols[i] = sqlparser.Column{Name: f.Name, Type: fieldType(f)}
	}
	return cols, nil
}

// googleSQLTypes are the GoogleSQL names of the API's legacy field types.
var googleSQLTypes = map[bigquery.FieldType]string{
	bigquery.IntegerFieldType: "INT64",
	bigquery.FloatFieldType:   "FLOAT64",
	bigquery.BooleanFieldType: "BOOL",
}

// fieldType renders a schema field as a GoogleSQL type (STRUCT<…>, ARRAY<…>, NUMERIC(p, s)), or "" for a type
// it doesn't know; the tables.get schema has no such text and nothing on main renders it.
func fieldType(f *bigquery.FieldSchema) string {
	t, ok := googleSQLTypes[f.Type]
	if !ok {
		t = string(f.Type)
	}
	switch f.Type {
	case bigquery.RecordFieldType:
		fields := make([]string, len(f.Schema))
		for i, sub := range f.Schema {
			st := fieldType(sub)
			if st == "" {
				return ""
			}
			fields[i] = "`" + sub.Name + "` " + st
		}
		t = "STRUCT<" + strings.Join(fields, ", ") + ">"
	case bigquery.NumericFieldType, bigquery.BigNumericFieldType:
		if f.Precision > 0 {
			t += fmt.Sprintf("(%d, %d)", f.Precision, f.Scale)
		}
	case bigquery.StringFieldType, bigquery.BytesFieldType:
		if f.MaxLength > 0 {
			t += fmt.Sprintf("(%d)", f.MaxLength)
		}
	case bigquery.RangeFieldType:
		if f.RangeElementType == nil {
			return ""
		}
		t = "RANGE<" + string(f.RangeElementType.Type) + ">"
	case bigquery.IntegerFieldType, bigquery.FloatFieldType, bigquery.BooleanFieldType, bigquery.TimestampFieldType,
		bigquery.DateFieldType, bigquery.TimeFieldType, bigquery.DateTimeFieldType, bigquery.GeographyFieldType,
		bigquery.IntervalFieldType, bigquery.JSONFieldType:
		// the name alone
	default:
		if f.Type == "" {
			return ""
		}
	}
	if f.Repeated {
		t = "ARRAY<" + t + ">"
	}
	return t
}
