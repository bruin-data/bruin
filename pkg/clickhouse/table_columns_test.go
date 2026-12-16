package clickhouse

import (
	"context"
	"errors"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeColumnsConn struct {
	names   []string
	err     error
	queries []recordedQuery
}

func (c *fakeColumnsConn) Query(_ context.Context, sql string, args ...any) (driver.Rows, error) {
	c.queries = append(c.queries, recordedQuery{sql: sql, args: args})
	if c.err != nil {
		return nil, c.err
	}
	if sql == "SELECT currentDatabase()" {
		return &singleValueRows{value: "current"}, nil
	}
	return &stringRows{values: c.names}, nil
}

func (c *fakeColumnsConn) Exec(context.Context, string, ...any) error {
	return errors.New("unexpected exec")
}

type stringRows struct {
	singleValueRows
	values []string
	i      int
}

func (r *stringRows) Next() bool { r.i++; return r.i <= len(r.values) }

func (r *stringRows) Scan(dest ...any) error {
	*dest[0].(*string) = r.values[r.i-1]
	return nil
}

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const lookup = "SELECT name FROM system.columns WHERE database = ? AND table = ? ORDER BY position"

	tests := []struct {
		name        string
		table       string
		names       []string
		want        []string
		wantQueries []recordedQuery
	}{
		{
			"database.table, in table order, case kept", "analytics.Events",
			[]string{"id", "City"},
			[]string{"id", "City"},
			[]recordedQuery{{sql: lookup, args: []any{"analytics", "Events"}}},
		},
		{
			"a one-part name is in the current database", "events",
			[]string{"id"},
			[]string{"id"},
			[]recordedQuery{{sql: "SELECT currentDatabase()"}, {sql: lookup, args: []any{"current", "events"}}},
		},
		{
			"missing table: no names", "analytics.missing", nil,
			[]string{},
			[]recordedQuery{{sql: lookup, args: []any{"analytics", "missing"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn := &fakeColumnsConn{names: tt.names}
			got, err := (&Client{connection: conn, config: &Config{}}).TableColumnNames(context.Background(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantQueries, conn.queries)
		})
	}

	_, err := (&Client{connection: &fakeColumnsConn{}, config: &Config{}}).TableColumnNames(context.Background(), "a.b.c")
	require.ErrorContains(t, err, "database.table or table")
	_, err = (&Client{connection: &fakeColumnsConn{err: errors.New("down")}, config: &Config{}}).TableColumnNames(context.Background(), "a.b")
	require.ErrorContains(t, err, "down")
}
