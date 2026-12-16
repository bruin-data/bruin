package bigquery

import (
	"context"
	"fmt"
)

// TableColumnNames returns a table's column names in table order, or none when it does not exist. It reads
// the table like RelationExists: dataset.table in the connection's project, with tables.get, which is not billed.
func (d *Client) TableColumnNames(ctx context.Context, tableName string) ([]string, error) {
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
	names := make([]string, len(meta.Schema))
	for i, f := range meta.Schema {
		names[i] = f.Name
	}
	return names, nil
}
