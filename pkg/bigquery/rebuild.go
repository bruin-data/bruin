package bigquery

import (
	"context"
	"fmt"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/query"
)

// A rebuild gives a column a type BigQuery's ALTER doesn't make. It never changes the table in place, as BigQuery has
// no transaction for DDL: it creates a staging table with the table's metadata and the new type, fills it with the
// table's rows converted, runs the asset's insert on it, and only then copies it over the table. A failure before
// that copy leaves the table as it was.

// stagingSuffix names a rebuild's staging table, next to the table.
const stagingSuffix = "__bruin_rebuild"

// RebuildStaging is the staging table a rebuild of table uses.
func RebuildStaging(table string) string {
	return table + stagingSuffix
}

// rebuildProblem is why the table can't be rebuilt, or "" when it can. Row-level access policies show Bruin only the
// rows they grant it, so a rebuild would copy just those and drop the rest at the swap (tested: 1 of 3 rows), and a
// rebuilt table loses its policies.
func (d *Client) rebuildProblem(ctx context.Context, table string, meta *bigquery.TableMetadata) (string, error) {
	if meta == nil {
		return "", nil
	}
	switch {
	case meta.Type != "" && meta.Type != bigquery.RegularTable || meta.BigLakeConfiguration != nil:
		return "it isn't a regular BigQuery table", nil
	case meta.TimePartitioning != nil && meta.TimePartitioning.Field == "":
		return "it is partitioned by ingestion time", nil
	case meta.RequirePartitionFilter:
		return "it requires a partition filter on every query", nil
	case meta.StreamingBuffer != nil:
		return "it has rows still in its streaming buffer", nil
	}
	projectID, datasetID, tableID, err := d.relationRef(table)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(tableID, "'\\`") {
		return "", fmt.Errorf("unexpected table name %q", tableID)
	}
	rows, err := d.Select(ctx, &query.Query{Query: fmt.Sprintf(
		"SELECT COUNT(1) FROM `%s.%s`.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES WHERE table_name = '%s'", projectID, datasetID, tableID,
	)})
	if err != nil {
		return "", fmt.Errorf("failed to read the row-level access policies of table '%s': %w", table, err)
	}
	if len(rows) > 0 && len(rows[0]) > 0 && fmt.Sprint(rows[0][0]) != "0" {
		return "it has row-level access policies, which show Bruin only some of its rows and would be lost", nil
	}
	return "", nil
}

// RebuildStaging creates the rebuild's staging table: the table's metadata (partitioning, clustering, key
// constraints, labels, descriptions, NOT NULL, policy tags) with the rebuilt columns' new types, filled with the
// table's rows, the rebuilt columns converted. A staging table left by an earlier failed run is replaced.
func (d *Client) RebuildStaging(ctx context.Context, table, staging string, changes []byname.TypeChange) error {
	meta, err := d.tableMetadata(ctx, table)
	if err != nil {
		return err
	}
	if meta == nil {
		return fmt.Errorf("table '%s' to rebuild doesn't exist", table)
	}
	schema, selects, err := rebuiltSchema(meta.Schema, changes)
	if err != nil {
		return err
	}
	ref, err := d.tableRef(ctx, staging)
	if err != nil {
		return err
	}
	if err := ref.Delete(ctx); err != nil && !isNotFound(err) {
		return fmt.Errorf("failed to drop the staging table '%s' an earlier run left: %w", staging, err)
	}
	create := &bigquery.TableMetadata{
		Schema: schema, Description: meta.Description, Labels: meta.Labels, ExpirationTime: meta.ExpirationTime,
		TimePartitioning: meta.TimePartitioning, RangePartitioning: meta.RangePartitioning, Clustering: meta.Clustering,
		TableConstraints: meta.TableConstraints, EncryptionConfig: meta.EncryptionConfig,
	}
	if err := ref.Create(ctx, create); err != nil {
		return fmt.Errorf("failed to create the staging table '%s' for the rebuild: %w", staging, err)
	}
	names := make([]string, len(schema))
	for i, f := range schema {
		names[i] = "`" + f.Name + "`"
	}
	from, err := d.fullName(table)
	if err != nil {
		return err
	}
	into, err := d.fullName(staging)
	if err != nil {
		return err
	}
	fill := fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s", into, strings.Join(names, ", "), strings.Join(selects, ", "), from)
	if err := d.RunQueryWithoutResult(ctx, &query.Query{Query: fill}); err != nil {
		_ = d.DropRebuildStaging(ctx, staging)
		return fmt.Errorf("failed to copy the table's rows into the staging table for the rebuild: %w", err)
	}
	return nil
}

// rebuiltSchema is the table's schema with the rebuilt columns' new types, and the select list that converts the
// table's rows into it.
func rebuiltSchema(schema bigquery.Schema, changes []byname.TypeChange) (bigquery.Schema, []string, error) {
	out := make(bigquery.Schema, len(schema))
	selects := make([]string, len(schema))
	for i, f := range schema {
		c := *f
		out[i] = &c
		selects[i] = "`" + f.Name + "`"
		for _, ch := range changes {
			if ch.Action != byname.ChangeRebuild || !strings.EqualFold(ch.Column, f.Name) {
				continue
			}
			from, to := parseBQType(ch.From), parseBQType(ch.To)
			if from == nil || to == nil {
				return nil, nil, fmt.Errorf("Bruin can't read the types of column %s: %s to %s", ch.Column, ch.From, ch.To)
			}
			nf, err := schemaField(f.Name, to)
			if err != nil {
				return nil, nil, err
			}
			nf.Description, nf.PolicyTags = f.Description, f.PolicyTags
			nf.Required = f.Required && !nf.Repeated
			out[i] = nf
			selects[i] = convertValue("`"+f.Name+"`", from, to) + " AS `" + f.Name + "`"
		}
	}
	return out, selects, nil
}

// SwapRebuildStaging copies the filled staging table over the table, then drops it. The copy keeps the table's
// permissions and replaces its schema and rows; an error means the table is unchanged.
func (d *Client) SwapRebuildStaging(ctx context.Context, table, staging string) error {
	src, err := d.tableRef(ctx, staging)
	if err != nil {
		return err
	}
	dst, err := d.tableRef(ctx, table)
	if err != nil {
		return err
	}
	copier := dst.CopierFrom(src)
	copier.WriteDisposition = bigquery.WriteTruncate
	job, err := copier.Run(ctx)
	if err == nil {
		var status *bigquery.JobStatus
		if status, err = job.Wait(ctx); err == nil {
			err = status.Err()
		}
	}
	if err != nil {
		return fmt.Errorf("failed to copy the rebuilt staging table '%s' over table '%s', which is unchanged: %w", staging, table, err)
	}
	// the table holds the run's rows now: a staging table that can't be dropped isn't the run's failure, and the
	// next rebuild replaces it
	_ = src.Delete(ctx)
	return nil
}

// DropRebuildStaging drops a rebuild's staging table, if there is one.
func (d *Client) DropRebuildStaging(ctx context.Context, staging string) error {
	ref, err := d.tableRef(ctx, staging)
	if err != nil {
		return err
	}
	if err := ref.Delete(ctx); err != nil && !isNotFound(err) {
		return fmt.Errorf("failed to drop the staging table '%s': %w", staging, err)
	}
	return nil
}

func (d *Client) tableRef(ctx context.Context, name string) (*bigquery.Table, error) {
	projectID, datasetID, tableID, err := d.relationRef(name)
	if err != nil {
		return nil, err
	}
	if err := d.ensureClientInitialized(ctx); err != nil {
		return nil, err
	}
	return d.client.DatasetInProject(projectID, datasetID).Table(tableID), nil
}

// fullName is the table as `project.dataset.table`.
func (d *Client) fullName(name string) (string, error) {
	projectID, datasetID, tableID, err := d.relationRef(name)
	if err != nil {
		return "", err
	}
	return "`" + projectID + "." + datasetID + "." + tableID + "`", nil
}
