package duck

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestByNameSCD2UpstreamColumns(t *testing.T) {
	t.Parallel()
	hist := &pipeline.Asset{
		Name: "ds.customers", Type: pipeline.AssetTypeDuckDBQuery,
		ExecutableFile:  pipeline.ExecutableFile{Content: "SELECT city, id, extra FROM raw.customers"},
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategySCD2ByColumn},
		Columns:         []pipeline.Column{{Name: "id", Type: "INTEGER", PrimaryKey: true}, {Name: "city", Type: "VARCHAR"}},
		Hooks:           pipeline.Hooks{Pre: []pipeline.Hook{{Query: "CREATE TEMP TABLE staging AS SELECT 1 AS x"}}},
	}
	up := byname.Upstreams{
		Pipeline: &pipeline.Pipeline{Assets: []*pipeline.Asset{hist}},
		Render:   func(_ context.Context, a *pipeline.Asset) (string, error) { return a.ExecutableFile.Content, nil },
	}

	got, err := up.Columns(context.Background(), nil, "SELECT * FROM ds.customers", "duckdb")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "city", "_valid_from", "_valid_until", "_is_current"}, got, "the declared columns, then the history, as the table is created")
}
