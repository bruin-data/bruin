package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSchemaConn answers the system.columns read with rows of name, type, default_kind, default_expression, key.
type fakeSchemaConn struct {
	rows  [][]any
	query string
	args  []any
}

func (c *fakeSchemaConn) Query(_ context.Context, sql string, args ...any) (driver.Rows, error) {
	if !strings.Contains(sql, "FROM system.columns") {
		return nil, errors.New("unexpected query: " + sql)
	}
	c.query, c.args = sql, args
	return &schemaRows{rows: c.rows}, nil
}

func (c *fakeSchemaConn) Exec(context.Context, string, ...any) error {
	return errors.New("unexpected exec")
}

type schemaRows struct {
	singleValueRows
	rows [][]any
	i    int
}

func (r *schemaRows) Next() bool { r.i++; return r.i <= len(r.rows) }
func (r *schemaRows) Scan(dest ...any) error {
	row := r.rows[r.i-1]
	for i := range 4 {
		*dest[i].(*string) = row[i].(string)
	}
	*dest[4].(*bool) = row[4].(bool)
	return nil
}

func TestReadTableSchema(t *testing.T) {
	t.Parallel()
	conn := &fakeSchemaConn{rows: [][]any{
		{"id", "Int32", "", "", true},
		{"name", "String", "", "", false},
		{"lc", "LowCardinality(String)", "", "", false},
		{"dt", "DateTime64(9)", "", "", false},
		{"created", "String", "DEFAULT", "'auto'", false},
		{"src", "String", "", "", false},
		{"slug", "String", "DEFAULT", "lower(src)", false},
		{"m", "String", "MATERIALIZED", "upper(name)", false},
		{"mp", "Map(String, Int32)", "", "", false},
		{"note", "Nullable(String)", "", "", false},
	}}
	got, err := (&Client{connection: conn}).readTableSchema(t.Context(), "se.t")
	require.NoError(t, err)
	assert.Equal(t, []any{"se", "t"}, conn.args)
	assert.Equal(t, []sqlparser.Column{
		{Name: "id", Type: "Int32", PrimaryKey: true},
		// a MATERIALIZED expression uses name: a NULL would break it
		{Name: "name", Type: "String"},
		{Name: "lc", Type: "LowCardinality(String)", Required: true, Definition: `"lc" LowCardinality(Nullable(String))`},
		{Name: "dt", Type: "DateTime64(9)", Required: true, Definition: `"dt" Nullable(DateTime64(9))`},
		{Name: "created", Type: "String"},
		{Name: "src", Type: "String"},
		{Name: "slug", Type: "String"},
		{Name: "mp", Type: "Map(String, Int32)"},
		{Name: "note", Type: "Nullable(String)"},
	}, got)
}

func TestReadTableSchemaCurrentDatabase(t *testing.T) {
	t.Parallel()
	conn := &fakeSchemaConn{}
	got, err := (&Client{connection: conn}).readTableSchema(t.Context(), "t")
	require.NoError(t, err)
	assert.Nil(t, got)
	assert.Contains(t, conn.query, "database = currentDatabase()")
	assert.Equal(t, []any{"t"}, conn.args)

	_, err = (&Client{connection: conn}).readTableSchema(t.Context(), "a.b.c")
	require.ErrorContains(t, err, "only database.table or table")
}

func TestDropNotNullSQL(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Name: "se.t"}
	got, err := (&Client{config: &Config{Cluster: "c1"}}).DropNotNullSQL(asset, []sqlparser.Column{
		{Name: "lc", Definition: `"lc" LowCardinality(Nullable(String))`},
		{Name: "dt", Definition: `"dt" Nullable(DateTime64(9))`},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE se.t ON CLUSTER `c1` MODIFY COLUMN \"lc\" LowCardinality(Nullable(String)), MODIFY COLUMN \"dt\" Nullable(DateTime64(9))"}, got)

	_, err = (&Client{config: &Config{}}).DropNotNullSQL(asset, []sqlparser.Column{{Name: "mp"}})
	require.ErrorContains(t, err, "can't make the column mp nullable")
}
