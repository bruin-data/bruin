//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/stretchr/testify/require"
)

func TestClientSelectAppliesSessionSetup(t *testing.T) {
	t.Parallel()

	t.Run("fresh sessions", func(t *testing.T) {
		t.Parallel()
		testClientSelectAppliesSessionSetup(t, func(t *testing.T) context.Context { return t.Context() })
	})
	t.Run("connection reuse as in bruin run", func(t *testing.T) {
		t.Parallel()
		testClientSelectAppliesSessionSetup(t, func(t *testing.T) context.Context {
			ctx, cleanup := WithConnectionReuse(t.Context())
			t.Cleanup(cleanup)
			return ctx
		})
	})
}

func testClientSelectAppliesSessionSetup(t *testing.T, newContext func(t *testing.T) context.Context) {
	t.Helper()

	dir := t.TempDir()
	auxPath := filepath.Join(dir, "aux.duckdb")
	setup := SessionPreamble(pipeline.DuckDBConfig{
		Attach: []pipeline.DuckDBAttach{{Path: auxPath, Alias: "aux"}},
	})

	client := newTestClient(t, "main.duckdb")
	ctx := newContext(t)

	// The asset run attaches aux, creates its table there, and closes the session.
	require.NoError(t, client.RunQueryWithoutResult(ctx, &query.Query{
		Query: setup + "\nCREATE SCHEMA IF NOT EXISTS aux.analytics;\nCREATE TABLE aux.analytics.orders AS SELECT 1 AS id UNION ALL SELECT NULL;",
	}))

	check := &query.Query{Query: "SELECT count(*) FROM aux.analytics.orders WHERE id IS NULL"}

	// Without the asset's setup, a check's fresh session cannot see aux.
	_, err := client.Select(ctx, check)
	require.Error(t, err)

	rows, err := client.Select(WithSessionSetup(ctx, setup), check)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "1", fmt.Sprint(rows[0][0]))
}
