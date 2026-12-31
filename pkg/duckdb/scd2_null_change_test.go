//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSCD2ByColumnTracksChangesToAndFromNull runs scd2_by_column on a real
// DuckDB where tracked values become NULL or stop being NULL: each one is a
// change and must expire the old version and add a new current one.
func TestSCD2ByColumnTracksChangesToAndFromNull(t *testing.T) {
	t.Parallel()

	client := newTestClient(t, "scd2_null.duckdb")

	asset := &pipeline.Asset{
		Name: "customers",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategySCD2ByColumn,
		},
		Columns: []pipeline.Column{
			{Name: "id", Type: "INTEGER", PrimaryKey: true},
			{Name: "email", Type: "VARCHAR"},
		},
	}

	first := "SELECT * FROM (VALUES (1, 'a@x.com'), (2, NULL), (3, 'c@x.com')) AS t(id, email)"
	second := "SELECT * FROM (VALUES (1, NULL), (2, 'b@x.com'), (3, 'c@x.com')) AS t(id, email)"

	create, err := buildSCD2ByColumnfullRefresh(asset, first)
	require.NoError(t, err)
	execAll(t, client, create)

	for range 2 {
		update, err := buildSCD2ByColumnQuery(asset, second)
		require.NoError(t, err)
		execAll(t, client, update)
	}

	rows, err := client.Select(context.Background(), &query.Query{
		Query: "SELECT id, email, _is_current FROM customers ORDER BY id, _is_current, email NULLS LAST",
	})
	require.NoError(t, err)
	assert.Equal(t, [][]any{
		{int64(1), "a@x.com", false},
		{int64(1), nil, true},
		{int64(2), nil, false},
		{int64(2), "b@x.com", true},
		{int64(3), "c@x.com", true},
	}, rows)
}
