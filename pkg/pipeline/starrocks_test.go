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

func TestStarRocksExtendedConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()

	definition := strings.TrimSpace(`
name: analytics.mv_orders
type: starrocks.sql
materialization:
  type: materialized_view
starrocks:
  distributed_by: [order_id]
  buckets: 8
  partition_by: [order_date]
  partition_type: RANGE
  refresh_method: ASYNC
  properties:
    replication_num: "3"
  grants:
    SELECT:
      - analyst_role
`)
	fs := afero.NewMemMapFs()
	require.NoError(t, afero.WriteFile(fs, "mv.sql", []byte("/* @bruin\n"+definition+"\n@bruin */\nSELECT 1"), 0o644))
	require.NoError(t, pipeline.ValidateAssetYAML(fs, "mv.sql", pipeline.CommentTask))

	asset, err := pipeline.CreateTaskFromFileComments(fs)("mv.sql")
	require.NoError(t, err)
	assert.Equal(t, pipeline.MaterializationTypeMaterializedView, asset.Materialization.Type)
	assert.Equal(t, []string{"order_id"}, asset.StarRocks.DistributedBy)
	assert.Equal(t, 8, asset.StarRocks.Buckets)
	assert.Equal(t, []string{"order_date"}, asset.StarRocks.PartitionBy)
	assert.Equal(t, "RANGE", asset.StarRocks.PartitionType)
	assert.Equal(t, "ASYNC", asset.StarRocks.RefreshMethod)
	assert.Equal(t, map[string]string{"replication_num": "3"}, asset.StarRocks.Properties)
	assert.Equal(t, map[string][]string{"SELECT": {"analyst_role"}}, asset.StarRocks.Grants)

	marshaled, err := json.Marshal(asset.StarRocks)
	require.NoError(t, err)
	var roundTrip pipeline.StarRocksConfig
	require.NoError(t, json.Unmarshal(marshaled, &roundTrip))
	assert.Equal(t, asset.StarRocks, roundTrip)
}

func TestPipelineStarRocksExtendedDefaults(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: sr-pipeline
default:
  type: starrocks.sql
  starrocks:
    engine: OLAP
    distributed_by: [id]
    dynamic_overwrite: true
    indexes:
      - name: idx_status
        columns: [status]
        type: BITMAP
    grants:
      SELECT:
        - viewer_role
`), &p)
	require.NoError(t, err)

	builder := &pipeline.Builder{}
	a1, err := builder.SetupDefaultsFromPipeline(t.Context(), &pipeline.Asset{}, &p)
	require.NoError(t, err)
	assert.Equal(t, "OLAP", a1.StarRocks.Engine)
	assert.Equal(t, []string{"id"}, a1.StarRocks.DistributedBy)
	require.NotNil(t, a1.StarRocks.DynamicOverwrite)
	assert.True(t, *a1.StarRocks.DynamicOverwrite)
	require.Len(t, a1.StarRocks.Indexes, 1)
	assert.Equal(t, "idx_status", a1.StarRocks.Indexes[0].Name)

	a1.StarRocks.Indexes[0].Columns[0] = "mutated"
	assert.Equal(t, "status", p.DefaultValues.StarRocks.Indexes[0].Columns[0])
}

func TestPipelineStarRocksDefaultsSkipOptionsThatDoNotApply(t *testing.T) {
	t.Parallel()

	var p pipeline.Pipeline
	err := yaml.Unmarshal([]byte(`
name: sr-pipeline
default:
  type: starrocks.sql
  starrocks:
    engine: OLAP
    table_model: aggregate_key
    keys: [id]
    distributed_by: [id]
    buckets: 8
    order_by: [id]
    aggregations:
      amount: SUM
    indexes:
      - name: idx_status
        columns: [status]
    dynamic_overwrite: true
    refresh_method: ASYNC
    properties:
      replication_num: "3"
    grants:
      SELECT: [viewer_role]
`), &p)
	require.NoError(t, err)
	builder := &pipeline.Builder{}

	t.Run("view inherits only grants", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Equal(t, pipeline.StarRocksConfig{Grants: map[string][]string{"SELECT": {"viewer_role"}}}, got.StarRocks)
	})

	t.Run("view keeps options set on the asset itself", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key"},
		}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Equal(t, "primary_key", got.StarRocks.TableModel)
	})

	t.Run("materialized view skips table-only defaults", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeMaterializedView}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		sr := got.StarRocks
		assert.Empty(t, sr.Engine)
		assert.Empty(t, sr.TableModel)
		assert.Empty(t, sr.Keys)
		assert.Empty(t, sr.OrderBy)
		assert.Empty(t, sr.Aggregations)
		assert.Empty(t, sr.Indexes)
		assert.Nil(t, sr.DynamicOverwrite)
		assert.Equal(t, []string{"id"}, sr.DistributedBy)
		assert.Equal(t, 8, sr.Buckets)
		assert.Equal(t, "ASYNC", sr.RefreshMethod)
		assert.Equal(t, map[string]string{"replication_num": "3"}, sr.Properties)
	})

	t.Run("table skips refresh_method default", func(t *testing.T) {
		t.Parallel()
		asset := &pipeline.Asset{Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable}}
		got, err := builder.SetupDefaultsFromPipeline(t.Context(), asset, &p)
		require.NoError(t, err)
		assert.Empty(t, got.StarRocks.RefreshMethod)
		assert.Equal(t, "aggregate_key", got.StarRocks.TableModel)
		assert.Equal(t, map[string]string{"amount": "SUM"}, got.StarRocks.Aggregations)
	})
}

func TestPipelineStarRocksAggregationDefaultsOnlyForAggregateKeyTables(t *testing.T) {
	t.Parallel()

	newPipeline := func(defaultModel string) *pipeline.Pipeline {
		return &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			StarRocks: pipeline.StarRocksConfig{
				TableModel:   defaultModel,
				Aggregations: map[string]string{"amount": "SUM"},
			},
		}}
	}
	tableAsset := func(model string) *pipeline.Asset {
		return &pipeline.Asset{
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			StarRocks:       pipeline.StarRocksConfig{TableModel: model},
		}
	}

	tests := []struct {
		name         string
		defaultModel string
		assetModel   string
		want         map[string]string
	}{
		{name: "asset picks primary_key", defaultModel: "aggregate_key", assetModel: "primary_key", want: nil},
		{name: "asset picks duplicate_key", defaultModel: "aggregate_key", assetModel: "duplicate_key", want: nil},
		{name: "no table model at all", defaultModel: "", assetModel: "", want: nil},
		{name: "inherits aggregate_key from defaults", defaultModel: "aggregate_key", assetModel: "", want: map[string]string{"amount": "SUM"}},
		{name: "asset picks aggregate spelling", defaultModel: "", assetModel: "Aggregate", want: map[string]string{"amount": "SUM"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), tableAsset(tt.assetModel), newPipeline(tt.defaultModel))
			require.NoError(t, err)
			if tt.want == nil {
				assert.Empty(t, got.StarRocks.Aggregations)
			} else {
				assert.Equal(t, tt.want, got.StarRocks.Aggregations)
			}
		})
	}
}

func TestRenderStarRocksConfigRendersAggregationColumns(t *testing.T) {
	t.Parallel()

	render := func(s string) (string, error) {
		return strings.NewReplacer("{{ var.metric }}", "revenue", "{{ var.method }}", "SUM").Replace(s), nil
	}
	shared := map[string]string{"{{ var.metric }}_total": "{{ var.method }}", "plain": "MAX"}
	cfg := pipeline.StarRocksConfig{Aggregations: shared}
	require.NoError(t, pipeline.RenderStarRocksConfig(render, "analytics.daily", &cfg))
	assert.Equal(t, map[string]string{"revenue_total": "SUM", "plain": "MAX"}, cfg.Aggregations)
	assert.Equal(t, map[string]string{"{{ var.metric }}_total": "{{ var.method }}", "plain": "MAX"}, shared, "shared maps must not be mutated")

	conflicting := pipeline.StarRocksConfig{Aggregations: map[string]string{"{{ var.metric }}": "SUM", "revenue": "MAX"}}
	err := pipeline.RenderStarRocksConfig(render, "analytics.daily", &conflicting)
	require.ErrorContains(t, err, `conflicting methods`)
}

func TestPipelineStarRocksTemplatedTableModelResolvesDefaultAggregations(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
		StarRocks: pipeline.StarRocksConfig{Aggregations: map[string]string{"amount": "SUM", "price": "MAX"}},
	}}
	tests := []struct {
		name     string
		rendered string
		own      map[string]string
		want     map[string]string
	}{
		{name: "renders to aggregate_key", rendered: "aggregate_key", want: map[string]string{"amount": "SUM", "price": "MAX"}},
		{name: "asset methods win over defaults", rendered: "aggregate", own: map[string]string{"amount": "MIN"}, want: map[string]string{"amount": "MIN", "price": "MAX"}},
		{name: "renders to primary_key", rendered: "primary_key", want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asset := &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{TableModel: "{{ var.model }}", Aggregations: tt.own},
			}
			got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
			require.NoError(t, err)

			render := func(s string) (string, error) { return strings.ReplaceAll(s, "{{ var.model }}", tt.rendered), nil }
			require.NoError(t, pipeline.RenderStarRocksConfig(render, "analytics.daily", &got.StarRocks))
			assert.Equal(t, tt.rendered, got.StarRocks.TableModel)
			if tt.want == nil {
				assert.Empty(t, got.StarRocks.Aggregations)
			} else {
				assert.Equal(t, tt.want, got.StarRocks.Aggregations)
			}

			// Rendering again must not re-apply the held-back defaults.
			got.StarRocks.Aggregations = nil
			require.NoError(t, pipeline.RenderStarRocksConfig(render, "analytics.daily", &got.StarRocks))
			assert.Empty(t, got.StarRocks.Aggregations)
		})
	}
	assert.Equal(t, map[string]string{"amount": "SUM", "price": "MAX"}, p.DefaultValues.StarRocks.Aggregations, "pipeline defaults must not be mutated")
}

func TestPipelineStarRocksLayoutDefaultsYieldToAssetMaterializationAliases(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
		StarRocks: pipeline.StarRocksConfig{
			DistributedBy:   []string{"tenant_id"},
			DistributedType: "hash",
			PartitionBy:     []string{"event_date"},
			PartitionType:   "RANGE",
			Buckets:         8,
		},
	}}
	newAsset := func(mat pipeline.Materialization) *pipeline.Asset {
		mat.Type = pipeline.MaterializationTypeTable
		return &pipeline.Asset{Type: pipeline.AssetTypeStarRocksQuery, Materialization: mat}
	}

	t.Run("asset cluster_by blocks inherited distribution", func(t *testing.T) {
		t.Parallel()
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), newAsset(pipeline.Materialization{ClusterBy: []string{"account_id"}}), p)
		require.NoError(t, err)
		assert.Empty(t, got.StarRocks.DistributedBy)
		assert.Empty(t, got.StarRocks.DistributedType)
		assert.Equal(t, []string{"event_date"}, got.StarRocks.PartitionBy)
		assert.Equal(t, 8, got.StarRocks.Buckets)
	})

	t.Run("asset partition_by blocks inherited partitioning", func(t *testing.T) {
		t.Parallel()
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), newAsset(pipeline.Materialization{PartitionBy: "dt"}), p)
		require.NoError(t, err)
		assert.Empty(t, got.StarRocks.PartitionBy)
		assert.Empty(t, got.StarRocks.PartitionType)
		assert.Equal(t, []string{"tenant_id"}, got.StarRocks.DistributedBy)
	})

	t.Run("asset without aliases inherits layout", func(t *testing.T) {
		t.Parallel()
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), newAsset(pipeline.Materialization{}), p)
		require.NoError(t, err)
		assert.Equal(t, []string{"tenant_id"}, got.StarRocks.DistributedBy)
		assert.Equal(t, []string{"event_date"}, got.StarRocks.PartitionBy)
	})

	t.Run("pipeline materialization alias does not block starrocks defaults", func(t *testing.T) {
		t.Parallel()
		withMatDefault := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			Materialization: pipeline.Materialization{ClusterBy: []string{"other"}},
			StarRocks:       pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}},
		}}
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), newAsset(pipeline.Materialization{}), withMatDefault)
		require.NoError(t, err)
		assert.Equal(t, []string{"tenant_id"}, got.StarRocks.DistributedBy)
	})
}

func TestPipelineStarRocksRandomDistributionOverridesDefaults(t *testing.T) {
	t.Parallel()

	t.Run("asset random distribution skips inherited hash columns", func(t *testing.T) {
		t.Parallel()
		p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			StarRocks: pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}, DistributedType: "hash", Buckets: 8},
		}}
		asset := &pipeline.Asset{
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			StarRocks:       pipeline.StarRocksConfig{DistributedType: "RANDOM"},
		}
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
		require.NoError(t, err)
		assert.Empty(t, got.StarRocks.DistributedBy)
		assert.Equal(t, "RANDOM", got.StarRocks.DistributedType)
		assert.Equal(t, 8, got.StarRocks.Buckets)
	})

	t.Run("asset hash columns skip inherited random distribution", func(t *testing.T) {
		t.Parallel()
		p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			StarRocks: pipeline.StarRocksConfig{DistributedType: "random"},
		}}
		asset := &pipeline.Asset{
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			StarRocks:       pipeline.StarRocksConfig{DistributedBy: []string{"account_id"}},
		}
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
		require.NoError(t, err)
		assert.Equal(t, []string{"account_id"}, got.StarRocks.DistributedBy)
		assert.Empty(t, got.StarRocks.DistributedType)
	})

	t.Run("asset without distribution inherits both", func(t *testing.T) {
		t.Parallel()
		p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
			StarRocks: pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}, DistributedType: "hash"},
		}}
		asset := &pipeline.Asset{
			Type:            pipeline.AssetTypeStarRocksQuery,
			Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
		}
		got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
		require.NoError(t, err)
		assert.Equal(t, []string{"tenant_id"}, got.StarRocks.DistributedBy)
		assert.Equal(t, "hash", got.StarRocks.DistributedType)
	})
}

func TestPipelineStarRocksTemplatedDistributionResolvesDefaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		defaults    pipeline.StarRocksConfig
		asset       pipeline.StarRocksConfig
		layout      string
		wantColumns []string
		wantType    string
	}{
		{
			name:     "templated asset type renders to random",
			defaults: pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}},
			asset:    pipeline.StarRocksConfig{DistributedType: "{{ var.layout }}"},
			layout:   "random", wantColumns: nil, wantType: "random",
		},
		{
			name:     "templated asset type renders to hash",
			defaults: pipeline.StarRocksConfig{DistributedBy: []string{"tenant_id"}},
			asset:    pipeline.StarRocksConfig{DistributedType: "{{ var.layout }}"},
			layout:   "hash", wantColumns: []string{"tenant_id"}, wantType: "hash",
		},
		{
			name:     "templated default type renders to random under asset hash columns",
			defaults: pipeline.StarRocksConfig{DistributedType: "{{ var.layout }}"},
			asset:    pipeline.StarRocksConfig{DistributedBy: []string{"account_id"}},
			layout:   "random", wantColumns: []string{"account_id"}, wantType: "",
		},
		{
			name:     "templated default type renders to hash under asset hash columns",
			defaults: pipeline.StarRocksConfig{DistributedType: "{{ var.layout }}"},
			asset:    pipeline.StarRocksConfig{DistributedBy: []string{"account_id"}},
			layout:   "hash", wantColumns: []string{"account_id"}, wantType: "hash",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{StarRocks: tt.defaults}}
			asset := &pipeline.Asset{
				Type:            pipeline.AssetTypeStarRocksQuery,
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       tt.asset,
			}
			got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
			require.NoError(t, err)

			render := func(s string) (string, error) { return strings.ReplaceAll(s, "{{ var.layout }}", tt.layout), nil }
			require.NoError(t, pipeline.RenderStarRocksConfig(render, "analytics.orders", &got.StarRocks))
			if tt.wantColumns == nil {
				assert.Empty(t, got.StarRocks.DistributedBy)
			} else {
				assert.Equal(t, tt.wantColumns, got.StarRocks.DistributedBy)
			}
			assert.Equal(t, tt.wantType, got.StarRocks.DistributedType)
		})
	}
}

func TestPipelineStarRocksAssetAggregationsWinOverTemplatedDefaults(t *testing.T) {
	t.Parallel()

	p := &pipeline.Pipeline{DefaultValues: &pipeline.DefaultValues{
		StarRocks: pipeline.StarRocksConfig{Aggregations: map[string]string{"{{ var.metric }}": "SUM", "price": "MAX"}},
	}}
	asset := &pipeline.Asset{
		Type:            pipeline.AssetTypeStarRocksQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
		StarRocks: pipeline.StarRocksConfig{
			TableModel:   "aggregate_key",
			Aggregations: map[string]string{"revenue": "MAX"},
		},
	}
	got, err := (&pipeline.Builder{}).SetupDefaultsFromPipeline(t.Context(), asset, p)
	require.NoError(t, err)

	render := func(s string) (string, error) { return strings.ReplaceAll(s, "{{ var.metric }}", "revenue"), nil }
	require.NoError(t, pipeline.RenderStarRocksConfig(render, "analytics.daily", &got.StarRocks))
	assert.Equal(t, map[string]string{"revenue": "MAX", "price": "MAX"}, got.StarRocks.Aggregations)
	assert.Equal(t, map[string]string{"{{ var.metric }}": "SUM", "price": "MAX"}, p.DefaultValues.StarRocks.Aggregations, "pipeline defaults must not be mutated")
}
