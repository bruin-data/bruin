package pipeline_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestBigQueryExtendedConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.mv_orders
type: bq.sql
materialization:
  type: materialized_view
  partition_by: DATE(created_at)
  cluster_by: [country]
bigquery:
  enable_refresh: true
  refresh_interval_minutes: 30
  max_staleness: 1 HOUR
  allow_non_incremental_definition: false
  hours_to_expiration: 48
  kms_key_name: projects/p/locations/us/keyRings/r/cryptoKeys/k
  friendly_name: Orders MV
  maximum_bytes_billed: 1000000
  priority: batch
  labels:
    env: prod
  job_labels:
    team: analytics
  grants:
    roles/bigquery.dataViewer:
      - group:analysts@example.com
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "mv.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "mv.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("mv.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeMaterializedView, asset.Materialization.Type)
	require.NotNil(t, asset.BigQuery.EnableRefresh)
	assert.True(t, *asset.BigQuery.EnableRefresh)
	require.NotNil(t, asset.BigQuery.RefreshIntervalMinutes)
	assert.InDelta(t, 30.0, *asset.BigQuery.RefreshIntervalMinutes, 0.001)
	assert.Equal(t, "1 HOUR", asset.BigQuery.MaxStaleness)
	require.NotNil(t, asset.BigQuery.AllowNonIncrementalDefinition)
	assert.False(t, *asset.BigQuery.AllowNonIncrementalDefinition)
	require.NotNil(t, asset.BigQuery.HoursToExpiration)
	assert.InDelta(t, 48.0, *asset.BigQuery.HoursToExpiration, 0.001)
	assert.Equal(t, "projects/p/locations/us/keyRings/r/cryptoKeys/k", asset.BigQuery.KMSKeyName)
	assert.Equal(t, "Orders MV", asset.BigQuery.FriendlyName)
	require.NotNil(t, asset.BigQuery.MaximumBytesBilled)
	assert.Equal(t, int64(1000000), *asset.BigQuery.MaximumBytesBilled)
	assert.Equal(t, "batch", asset.BigQuery.Priority)
	assert.Equal(t, map[string]string{"env": "prod"}, asset.BigQuery.Labels)
	assert.Equal(t, map[string]string{"team": "analytics"}, asset.BigQuery.JobLabels)
	assert.Equal(t, map[string][]string{"roles/bigquery.dataViewer": {"group:analysts@example.com"}}, asset.BigQuery.Grants)

	marshaled, err := json.Marshal(asset.BigQuery)
	require.NoError(t, err)
	var roundTrip pipeline.BigQueryConfig
	require.NoError(t, json.Unmarshal(marshaled, &roundTrip))
	assert.Equal(t, asset.BigQuery, roundTrip)
}

func TestPipelineBigQueryExtendedDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: bq-pipeline
default:
  type: bq.sql
  bigquery:
    kms_key_name: projects/p/locations/us/keyRings/r/cryptoKeys/k
    hours_to_expiration: 24
    priority: batch
    labels:
      env: prod
      owner: core
    job_labels:
      team: data
    grants:
      roles/bigquery.dataViewer:
        - group:viewers@example.com
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	a1, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{
		BigQuery: pipeline.BigQueryConfig{
			Labels: map[string]string{"env": "staging"},
		},
	}, &p)
	require.NoError(t, err)
	a2, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)

	assert.Equal(t, "projects/p/locations/us/keyRings/r/cryptoKeys/k", a1.BigQuery.KMSKeyName)
	assert.Equal(t, "batch", a1.BigQuery.Priority)
	assert.Equal(t, map[string]string{"env": "staging", "owner": "core"}, a1.BigQuery.Labels)
	assert.Equal(t, map[string]string{"team": "data"}, a1.BigQuery.JobLabels)
	assert.Equal(t, map[string][]string{"roles/bigquery.dataViewer": {"group:viewers@example.com"}}, a1.BigQuery.Grants)

	// Mutating a1 must not affect defaults or a2
	a1.BigQuery.Labels["owner"] = "changed"
	a1.BigQuery.Grants["roles/bigquery.dataViewer"][0] = "changed"
	assert.Equal(t, "core", p.DefaultValues.BigQuery.Labels["owner"])
	assert.Equal(t, "group:viewers@example.com", p.DefaultValues.BigQuery.Grants["roles/bigquery.dataViewer"][0])
	assert.Equal(t, "core", a2.BigQuery.Labels["owner"])
}

func TestPersistStripsInheritedBigQueryMapEntriesPerKey(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{
		DefaultValues: &pipeline.DefaultValues{
			BigQuery: pipeline.BigQueryConfig{
				Labels:    map[string]string{"env": "prod", "owner": "core"},
				JobLabels: map[string]string{"team": "data"},
				Grants: map[string][]string{
					"roles/bigquery.dataViewer": {"group:viewers@example.com"},
					"roles/bigquery.dataEditor": {"group:editors@example.com"},
				},
			},
		},
	}
	asset := &pipeline.Asset{
		Name: "analytics.events",
		Type: pipeline.AssetTypeBigqueryQuery,
		BigQuery: pipeline.BigQueryConfig{
			Labels: map[string]string{"env": "staging"},
			Grants: map[string][]string{"roles/bigquery.dataViewer": {"group:analysts@example.com"}},
		},
		ExecutableFile: pipeline.ExecutableFile{Path: "events.sql", Content: "SELECT 1"},
	}

	asset, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"env": "staging", "owner": "core"}, asset.BigQuery.Labels)

	fs := afero.NewMemMapFs()
	require.NoError(t, asset.Persist(fs, p))

	content, err := afero.ReadFile(fs, asset.ExecutableFile.Path)
	require.NoError(t, err)
	persisted := string(content)

	assert.Contains(t, persisted, "env: staging")
	assert.Contains(t, persisted, "group:analysts@example.com")
	assert.NotContains(t, persisted, "owner: core")
	assert.NotContains(t, persisted, "job_labels")
	assert.NotContains(t, persisted, "team: data")
	assert.NotContains(t, persisted, "roles/bigquery.dataEditor")
	assert.NotContains(t, persisted, "group:viewers@example.com")

	// Persist must not mutate the in-memory asset.
	assert.Equal(t, map[string]string{"env": "staging", "owner": "core"}, asset.BigQuery.Labels)
	assert.Equal(t, map[string]string{"team": "data"}, asset.BigQuery.JobLabels)
	assert.Len(t, asset.BigQuery.Grants, 2)
}
