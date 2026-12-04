package bigquery

import (
	"context"
	"math"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func boolPtr(v bool) *bool        { return &v }
func floatPtr(v float64) *float64 { return &v }

func TestBigQueryMaterializedView(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("basic materialized view", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.daily_totals",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeMaterializedView,
			},
		}
		got, err := m.Render(asset, "SELECT dt, COUNT(*) AS cnt FROM raw.events GROUP BY dt")
		require.NoError(t, err)
		assert.Equal(t, "CREATE OR REPLACE MATERIALIZED VIEW analytics.daily_totals AS\nSELECT dt, COUNT(*) AS cnt FROM raw.events GROUP BY dt", got)
	})

	t.Run("materialized view with full options and grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.daily_totals",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:        pipeline.MaterializationTypeMaterializedView,
				PartitionBy: "DATE(event_ts)",
				ClusterBy:   []string{"country", "platform"},
			},
			BigQuery: pipeline.BigQueryConfig{
				EnableRefresh:                 boolPtr(true),
				RefreshIntervalMinutes:        floatPtr(15),
				MaxStaleness:                  "30 MINUTE",
				AllowNonIncrementalDefinition: boolPtr(true),
				HoursToExpiration:             floatPtr(72),
				KMSKeyName:                    "projects/p/locations/us/keyRings/r/cryptoKeys/k",
				FriendlyName:                  "Daily Totals MV",
				Labels:                        map[string]string{"env": "prod", "team": "analytics"},
				Grants: map[string][]string{
					"roles/bigquery.dataViewer": {"group:analysts@example.com"},
				},
			},
		}
		got, err := m.Render(asset, "SELECT event_ts, country, platform, COUNT(*) AS cnt FROM raw.events GROUP BY 1, 2, 3")
		require.NoError(t, err)
		want := "CREATE OR REPLACE MATERIALIZED VIEW analytics.daily_totals\n" +
			"PARTITION BY DATE(event_ts)\n" +
			"CLUSTER BY country, platform\n" +
			`OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 15, max_staleness = INTERVAL 30 MINUTE, allow_non_incremental_definition = TRUE, expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR), kms_key_name = "projects/p/locations/us/keyRings/r/cryptoKeys/k", friendly_name = "Daily Totals MV", labels = [("env", "prod"), ("team", "analytics")]) AS` + "\n" +
			"SELECT event_ts, country, platform, COUNT(*) AS cnt FROM raw.events GROUP BY 1, 2, 3;\n" +
			"GRANT `roles/bigquery.dataViewer` ON TABLE analytics.daily_totals TO \"group:analysts@example.com\";"
		assert.Equal(t, want, got)
	})

	t.Run("materialized view rejects strategy", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.daily_totals",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeMaterializedView,
				Strategy: pipeline.MaterializationStrategyAppend,
			},
		}
		_, err := m.Render(asset, "SELECT 1")
		require.Error(t, err)
	})
}

func TestBigQueryTableAndViewExtendedOptions(t *testing.T) {
	t.Parallel()

	m := NewMaterializer(false)

	t.Run("table with labels, kms, expiration, friendly_name, max_staleness, grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyCreateReplace,
			},
			BigQuery: pipeline.BigQueryConfig{
				HoursToExpiration: floatPtr(1.5),
				KMSKeyName:        "projects/p/locations/us/keyRings/r/cryptoKeys/k",
				FriendlyName:      "Orders",
				MaxStaleness:      "INTERVAL 1 HOUR",
				Labels:            map[string]string{"cost_center": "eng"},
				Grants: map[string][]string{
					"roles/bigquery.dataViewer": {"group:bi@example.com", "user:alice@example.com"},
				},
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		want := `CREATE OR REPLACE TABLE analytics.orders   OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 5400 SECOND), kms_key_name = "projects/p/locations/us/keyRings/r/cryptoKeys/k", friendly_name = "Orders", max_staleness = INTERVAL 1 HOUR, labels = [("cost_center", "eng")]) AS` + "\n" +
			"SELECT 1 AS id;\n" +
			"GRANT `roles/bigquery.dataViewer` ON TABLE analytics.orders TO \"group:bi@example.com\", \"user:alice@example.com\";"
		assert.Equal(t, want, got)
	})

	t.Run("view with options and grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Name: "analytics.v_orders",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeView,
			},
			BigQuery: pipeline.BigQueryConfig{
				HoursToExpiration: floatPtr(24),
				FriendlyName:      "Orders View",
				Labels:            map[string]string{"tier": "gold"},
				Grants: map[string][]string{
					"roles/bigquery.dataViewer": {"group:analysts@example.com"},
				},
			},
		}
		got, err := m.Render(asset, "SELECT 1 AS id")
		require.NoError(t, err)
		want := `CREATE OR REPLACE VIEW analytics.v_orders OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR), friendly_name = "Orders View", labels = [("tier", "gold")]) AS` + "\n" +
			"SELECT 1 AS id;\n" +
			"GRANT `roles/bigquery.dataViewer` ON VIEW analytics.v_orders TO \"group:analysts@example.com\";"
		assert.Equal(t, want, got)
	})

	t.Run("ddl emits NOT NULL and table options", func(t *testing.T) {
		t.Parallel()
		notNull := false
		asset := &pipeline.Asset{
			Name: "analytics.events",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			BigQuery: pipeline.BigQueryConfig{
				Labels: map[string]string{"domain": "events"},
			},
			Columns: []pipeline.Column{
				{Name: "id", Type: "INT64", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "name", Type: "STRING"},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "CREATE TABLE IF NOT EXISTS analytics.events (\n" +
			"  id INT64 NOT NULL,\n" +
			"  name STRING,\n" +
			"  PRIMARY KEY (id) NOT ENFORCED\n" +
			")\n" +
			`OPTIONS (labels = [("domain", "events")])`
		assert.Equal(t, want, got)
	})

	t.Run("ddl orders COLLATE and DEFAULT before NOT NULL", func(t *testing.T) {
		t.Parallel()
		notNull := false
		asset := &pipeline.Asset{
			Name: "analytics.users",
			Type: pipeline.AssetTypeBigqueryQuery,
			Materialization: pipeline.Materialization{
				Type:     pipeline.MaterializationTypeTable,
				Strategy: pipeline.MaterializationStrategyDDL,
			},
			Columns: []pipeline.Column{
				{Name: "name", Type: "STRING", Collation: "und:ci", Default: "'n/a'", Description: "user name", Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "code", Type: "STRING", Collation: "und:ci", Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
				{Name: "score", Type: "INT64", Default: "0", Nullable: pipeline.DefaultTrueBool{Value: &notNull}},
			},
		}
		got, err := m.Render(asset, "")
		require.NoError(t, err)
		want := "CREATE TABLE IF NOT EXISTS analytics.users (\n" +
			"  name STRING COLLATE \"und:ci\" DEFAULT 'n/a' NOT NULL OPTIONS(description=\"user name\"),\n" +
			"  code STRING COLLATE \"und:ci\" NOT NULL,\n" +
			"  score INT64 DEFAULT 0 NOT NULL\n" +
			")"
		assert.Equal(t, want, got)
	})
}

func TestBigQueryValidateTableOptionsExtended(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		asset   *pipeline.Asset
		wantErr string
	}{
		{
			name: "mv option rejected on table",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				BigQuery:        pipeline.BigQueryConfig{EnableRefresh: boolPtr(true)},
			},
			wantErr: "bigquery.enable_refresh is only supported for materialized_view assets",
		},
		{
			name: "negative hours_to_expiration",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				BigQuery:        pipeline.BigQueryConfig{HoursToExpiration: floatPtr(-5)},
			},
			wantErr: "bigquery.hours_to_expiration must be a positive number",
		},
		{
			name: "nan refresh_interval_minutes",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView},
				BigQuery:        pipeline.BigQueryConfig{RefreshIntervalMinutes: floatPtr(math.NaN())},
			},
			wantErr: "bigquery.refresh_interval_minutes must be a positive number",
		},
		{
			name: "invalid priority",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				BigQuery:        pipeline.BigQueryConfig{Priority: "urgent"},
			},
			wantErr: "bigquery.priority must be 'interactive' or 'batch'",
		},
		{
			name: "negative maximum_bytes_billed",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				BigQuery:        pipeline.BigQueryConfig{MaximumBytesBilled: int64Ptr(-1)},
			},
			wantErr: "bigquery.maximum_bytes_billed must be non-negative",
		},
		{
			name: "empty grant principal list",
			asset: &pipeline.Asset{
				Type:            pipeline.AssetTypeBigqueryQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				BigQuery:        pipeline.BigQueryConfig{Grants: map[string][]string{"roles/bigquery.dataViewer": {}}},
			},
			wantErr: "must specify at least one principal",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateTableOptions(tt.asset)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestQueryForExecution_WithJobOptions(t *testing.T) {
	t.Parallel()

	bqClient := &bigquery.Client{}
	connLimit := int64(500)
	c := &Client{
		client: bqClient,
		config: &Config{MaxBillableBytes: &connLimit},
	}

	t.Run("applies batch priority, stricter bytes limit, and job labels", func(t *testing.T) {
		t.Parallel()
		ctx := WithJobOptions(context.Background(), pipeline.BigQueryConfig{
			MaximumBytesBilled: int64Ptr(100),
			Priority:           "batch",
			JobLabels:          map[string]string{"team": "data", "env": "prod"},
		})
		q := c.queryForExecution(ctx, "SELECT 1")
		assert.Equal(t, int64(100), q.MaxBytesBilled)
		assert.Equal(t, bigquery.BatchPriority, q.Priority)
		assert.Equal(t, map[string]string{"team": "data", "env": "prod"}, q.Labels)
	})

	t.Run("does not bypass stricter connection limit", func(t *testing.T) {
		t.Parallel()
		ctx := WithJobOptions(context.Background(), pipeline.BigQueryConfig{
			MaximumBytesBilled: int64Ptr(1000),
			Priority:           "interactive",
		})
		q := c.queryForExecution(ctx, "SELECT 1")
		assert.Equal(t, int64(500), q.MaxBytesBilled)
		assert.Equal(t, bigquery.InteractivePriority, q.Priority)
	})
}
