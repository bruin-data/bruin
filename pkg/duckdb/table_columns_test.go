//go:build !bruin_no_duckdb

package duck

import (
	"context"
	"testing"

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
