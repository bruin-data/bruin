package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeDescribeConn answers RelationExists (current database, count) and DESCRIBE TABLE.
type fakeDescribeConn struct {
	exists  uint64
	columns []string
	queries []string
}

func (c *fakeDescribeConn) Query(_ context.Context, sql string, _ ...any) (driver.Rows, error) {
	c.queries = append(c.queries, sql)
	switch {
	case sql == "SELECT currentDatabase()":
		return &singleValueRows{value: "current"}, nil
	case strings.HasPrefix(sql, "DESCRIBE TABLE "):
		return &describeRows{names: c.columns}, nil
	}
	return &singleValueRows{value: c.exists}, nil
}

func (c *fakeDescribeConn) Exec(context.Context, string, ...any) error {
	return errors.New("unexpected exec")
}

type describeRows struct {
	singleValueRows
	names []string
	i     int
}

func (r *describeRows) Columns() []string { return []string{"name", "type", "default_type"} }
func (r *describeRows) Next() bool        { r.i++; return r.i <= len(r.names) }
func (r *describeRows) Scan(dest ...any) error {
	// "name:KIND" sets default_type, e.g. "total:MATERIALIZED"
	name, kind, _ := strings.Cut(r.names[r.i-1], ":")
	*dest[0].(*string) = name
	*dest[1].(*string) = "String"
	*dest[2].(*string) = kind
	return nil
}

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const lookup = "SELECT count() FROM system.tables WHERE database = ? AND name = ?"
	tests := []struct {
		name        string
		table       string
		exists      uint64
		columns     []string
		want        []string
		wantErr     string
		wantQueries []string
	}{
		{
			"database.table, in table order, case kept", "analytics.Events", 1,
			[]string{"id", "City"},
			[]string{"id", "City"},
			"",
			[]string{"DESCRIBE TABLE analytics.Events"},
		},
		{
			"a one-part name is in the current database", "events", 1,
			[]string{"id"},
			[]string{"id"},
			"",
			[]string{"DESCRIBE TABLE events"},
		},
		{
			"only the columns SELECT * returns", "analytics.events", 1,
			[]string{"id", "d:DEFAULT", "m:MATERIALIZED", "a:ALIAS", "e:EPHEMERAL"},
			[]string{"id", "d"},
			"",
			[]string{"DESCRIBE TABLE analytics.events"},
		},
		{
			"missing table: the read finds nothing, RelationExists says missing (first run)", "analytics.missing", 0, nil,
			[]string{},
			"",
			[]string{"DESCRIBE TABLE analytics.missing", lookup},
		},
		{
			"existing table whose columns can't be read: an error, not a first run", "analytics.events", 1, nil, nil, "exists but its columns could not be read",
			[]string{"DESCRIBE TABLE analytics.events", lookup},
		},
		{"a backtick-quoted name the read can't use: RelationExists' error", "`analytics`.`events`", 1, nil, nil, "only unquoted names", []string{"DESCRIBE TABLE `analytics`.`events`"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn := &fakeDescribeConn{exists: tt.exists, columns: tt.columns}
			got, err := (&Client{connection: conn, config: &Config{}}).TableColumnNames(context.Background(), tt.table)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			assert.Equal(t, tt.wantQueries, conn.queries)
		})
	}
}

func TestClient_QueryColumns(t *testing.T) {
	t.Parallel()
	conn := &fakeDescribeConn{columns: []string{"id", "note"}}
	got, err := (&Client{connection: conn}).QueryColumns(t.Context(), "SELECT 1 AS id, 'a' AS note;")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "String"}, {Name: "note", Type: "String"}}, got)
	assert.Equal(t, []string{"DESCRIBE TABLE (\nSELECT 1 AS id, 'a' AS note\n)"}, conn.queries, "described, never run")
}
