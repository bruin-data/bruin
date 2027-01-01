package bigquery

import (
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRebuiltSchema(t *testing.T) {
	t.Parallel()
	tags := &bigquery.PolicyTagList{Names: []string{"projects/p/locations/l/taxonomies/1/policyTags/2"}}
	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "v", Type: bigquery.IntegerFieldType, Required: true, Description: "kept", PolicyTags: tags},
		{Name: "s", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{{Name: "a", Type: bigquery.IntegerFieldType}}},
	}
	got, selects, err := rebuiltSchema(schema, []byname.TypeChange{
		{Column: "V", From: "INT64", To: "STRING", Action: byname.ChangeRebuild},
		{Column: "s", From: "STRUCT<a INT64>", To: "JSON", Action: byname.ChangeRebuild},
		{Column: "id", From: "INT64", To: "NUMERIC", Action: byname.ChangeAlter}, // made before, with ALTER
	})
	require.NoError(t, err)
	assert.Equal(t, &bigquery.FieldSchema{Name: "v", Type: bigquery.StringFieldType, Required: true, Description: "kept", PolicyTags: tags}, got[1],
		"the new type keeps NOT NULL, the description and the policy tags")
	assert.Equal(t, bigquery.JSONFieldType, got[2].Type)
	assert.Equal(t, schema[0], got[0])
	assert.Equal(t, []string{"`id`", "CAST(`v` AS STRING) AS `v`", "TO_JSON(`s`, stringify_wide_numbers=>TRUE) AS `s`"}, selects)
	assert.Equal(t, bigquery.IntegerFieldType, schema[1].Type, "the table's schema itself is left as it is")
}

func TestRebuildProblemFromMetadata(t *testing.T) {
	t.Parallel()
	d := &Client{}
	for _, tt := range []struct {
		meta *bigquery.TableMetadata
		want string
	}{
		{&bigquery.TableMetadata{Type: bigquery.ViewTable}, "it isn't a regular BigQuery table"},
		{&bigquery.TableMetadata{TimePartitioning: &bigquery.TimePartitioning{}}, "it is partitioned by ingestion time"},
		{&bigquery.TableMetadata{RequirePartitionFilter: true}, "it requires a partition filter on every query"},
		{&bigquery.TableMetadata{StreamingBuffer: &bigquery.StreamingBuffer{}}, "it has rows still in its streaming buffer"},
	} {
		why, err := d.rebuildProblem(t.Context(), "ds.t", tt.meta)
		require.NoError(t, err)
		assert.Equal(t, tt.want, why)
	}
	why, err := d.rebuildProblem(t.Context(), "ds.t", nil)
	require.NoError(t, err)
	assert.Empty(t, why)
}

func TestRebuildStagingName(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "proj.ds.t__bruin_rebuild", RebuildStaging("proj.ds.t"))
}
