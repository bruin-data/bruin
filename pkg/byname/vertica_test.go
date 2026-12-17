package byname

import (
	"bytes"
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Vertica names are case-insensitive, quoted ones too, and keep their case: a table created with MyId takes myid.
func TestCheckVerticaIgnoresCase(t *testing.T) {
	t.Parallel()
	on := true
	a := &pipeline.Asset{
		Name: "ds.t", Type: pipeline.AssetTypeVerticaQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &on},
	}
	ctx := WithCache(context.Background(), NewCache(func(context.Context, string, string) ([]string, error) {
		return []string{"id", "MyId"}, nil
	}))
	for query, want := range map[string][]string{
		"SELECT 1 AS id, 2 AS MyId":   {"id", "MyId"},
		"SELECT 1 AS id, 2 AS myid":   {"id", "myid"},
		`SELECT 1 AS id, 2 AS "MyId"`: {"id", "MyId"},
		"SELECT 2 AS MYID, 1 AS ID":   {"MYID", "ID"},
	} {
		var out bytes.Buffer
		names, err := Check(ctx, &out, Upstreams{}, "v", a, func(context.Context) (string, error) { return query, nil })
		require.NoError(t, err, query)
		assert.Equal(t, want, names, query)
	}
	_, err := Check(ctx, &bytes.Buffer{}, Upstreams{}, "v", a, func(context.Context) (string, error) {
		return "SELECT 1 AS id, 2 AS town", nil
	})
	require.ErrorContains(t, err, `the table has no column named "town"`)
}
