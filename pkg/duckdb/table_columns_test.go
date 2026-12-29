//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The name resolves as the INSERT resolves it (DESCRIBE), and missing means RelationExists says so.
func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, "warehouse.duckdb")
	execAll(
		t, client,
		"CREATE SCHEMA demo",
		"CREATE TABLE demo.items (m INTEGER, k INTEGER)",
		"CREATE TABLE main_items (x INTEGER, y INTEGER)",
		"CREATE TABLE main.items (z INTEGER)",
	)
	tests := []struct {
		name  string
		table string
		want  []string
	}{
		{"schema.table, in table order", "demo.items", []string{"m", "k"}},
		{"identifiers are case-insensitive", "DEMO.Items", []string{"m", "k"}},
		{"database.schema.table", "warehouse.demo.items", []string{"m", "k"}},
		{"database.table: the database's main schema, not demo.items", "warehouse.items", []string{"z"}},
		{"one-part name in the default schema", "main_items", []string{"x", "y"}},
		{"missing table (first run)", "demo.missing", []string{}},
		{"missing database (first run)", "nowhere.demo.items", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := client.TableColumnNames(context.Background(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClient_TableColumnsHaveTypes(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, "typed.duckdb")
	execAll(t, client, "CREATE TABLE events (id BIGINT, created_at TIMESTAMP, amount DECIMAL(18, 2), tags VARCHAR[], geo STRUCT(lat DOUBLE, lon DOUBLE))")
	got, err := client.TableColumns(context.Background(), "events")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "BIGINT"},
		{Name: "created_at", Type: "TIMESTAMP"},
		{Name: "amount", Type: "DECIMAL(18,2)"},
		{Name: "tags", Type: "VARCHAR[]"},
		{Name: "geo", Type: "STRUCT(lat DOUBLE, lon DOUBLE)"},
	}, got)

	missing, err := client.TableColumns(context.Background(), "nope")
	require.NoError(t, err)
	assert.Empty(t, missing, "first run")
}

func TestClient_TableColumnsReadRequired(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, "notnull.duckdb")
	execAll(t, client, "CREATE TABLE people (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, note VARCHAR, created DATE NOT NULL DEFAULT current_date)")
	got, err := client.TableColumns(context.Background(), "people")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "BIGINT", Required: true, PrimaryKey: true},
		{Name: "name", Type: "VARCHAR", Required: true},
		{Name: "note", Type: "VARCHAR"},
		{Name: "created", Type: "DATE"},
	}, got, "NOT NULL with a default isn't required: a left-out value gets the default")

	stmts, err := client.DropNotNullSQL(&pipeline.Asset{Name: "people"}, got[1:2])
	require.NoError(t, err)
	execAll(t, client, stmts...)
	got, err = client.TableColumns(context.Background(), "people")
	require.NoError(t, err)
	assert.False(t, got[1].Required, "the ALTER runs on DuckDB and drops it")
}

func TestClient_QueryColumnsDescribesAQuery(t *testing.T) {
	t.Parallel()
	client := newTestClient(t, "describe.duckdb")
	execAll(t, client, "CREATE TABLE amounts (id BIGINT, amount DECIMAL(18, 2))")
	got, err := client.QueryColumns(context.Background(), "SELECT id, SUM(amount) AS total, CAST(id AS VARCHAR) AS label FROM amounts GROUP BY id")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "BIGINT"}, {Name: "total", Type: "DECIMAL(38,2)"}, {Name: "label", Type: "VARCHAR"}}, got)

	_, err = client.QueryColumns(context.Background(), "SELECT nope FROM amounts")
	require.ErrorContains(t, err, "failed to read the columns of the query")
}
