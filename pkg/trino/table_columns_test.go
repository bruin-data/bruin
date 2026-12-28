package trino

import (
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	const lookup = `SELECT count(*) FROM "lake".information_schema.tables WHERE table_schema IN (?, ?) AND table_name IN (?, ?)`
	tests := []struct {
		name    string
		table   string
		exists  int64
		columns []string
		want    []string
		wantErr string
	}{
		{name: "existing table, in table order", table: "analytics.events", exists: 1, columns: []string{"id", "city"}, want: []string{"id", "city"}},
		{name: "missing table: the read fails, RelationExists says missing (first run)", table: "analytics.events", exists: 0, want: []string{}},
		{name: "existing table without columns: an error, not a first run", table: "analytics.events", exists: 1, columns: []string{}, wantErr: "exists but its columns could not be read"},
		{name: "a quoted name: main's RelationExists error", table: `analytics."events"`, wantErr: "quoted names are not supported"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			if tt.wantErr != "quoted names are not supported" {
				read := mock.ExpectQuery(`SELECT * FROM "analytics"."events" LIMIT 0`)
				if tt.exists > 0 {
					read.WillReturnRows(sqlmock.NewRows(tt.columns))
				} else {
					read.WillReturnError(errors.New("TABLE_NOT_FOUND"))
				}
				if len(tt.columns) == 0 { // only a failed or empty read asks RelationExists
					mock.ExpectQuery(lookup).WithArgs("analytics", "analytics", "events", "events").
						WillReturnRows(sqlmock.NewRows([]string{"_col0"}).AddRow(tt.exists))
				}
			}
			got, err := (&Client{connection: db, config: Config{Catalog: "lake"}}).TableColumnNames(t.Context(), tt.table)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOutputColumns(t *testing.T) {
	t.Parallel()
	// the root of EXPLAIN (TYPE LOGICAL, FORMAT JSON), as Trino 476 writes it: under fragment "0"
	plan := `{"0":{"id":"9","name":"Output","descriptor":{"columnNames":"[id, amount, rw]"},"outputs":[{"type":"integer","name":"expr"},{"type":"decimal(10,2)","name":"expr_0"},{"type":"row(\"a\" integer,\"b\" varchar)","name":"expr_1"}],"children":[]}}`
	cols, err := outputColumns(plan)
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "integer"}, {Name: "amount", Type: "decimal(10,2)"}, {Name: "rw", Type: `row("a" integer,"b" varchar)`}}, cols)

	root, err := outputColumns(`{"name":"Output","descriptor":{"columnNames":"[id]"},"outputs":[{"type":"bigint"}]}`)
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "bigint"}}, root, "a plan at its root")

	_, err = outputColumns(`{"0":{"name":"Output","descriptor":{"columnNames":"[a, b, c]"},"outputs":[{"type":"integer"},{"type":"integer"}]}}`)
	require.ErrorContains(t, err, "3 column names for 2 columns", "a name with ', ' in it can't be matched: an error, never a guess")
	_, err = outputColumns(`{"0":{"name":"Limit"}}`)
	require.ErrorContains(t, err, `its root is "Limit", not Output`)
}
