package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()
	columnRows := func(names ...string) *pgxmock.Rows { return pgxmock.NewRows(names) }

	tests := []struct {
		name    string
		config  PgConfig
		table   string
		expect  func(mock pgxmock.PgxPoolIface)
		want    []string
		wantErr string
	}{
		{
			name: "columns in table order, read by the quoted name the materializer writes", config: Config{Database: "bruin"}, table: "demo.MyTable",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "demo"."MyTable" WHERE 1 = 0`).WillReturnRows(columnRows("id", "MyId"))
			},
			want: []string{"id", "MyId"},
		},
		{
			name: "missing table: the read fails, RelationExists says missing (first run)", config: Config{Database: "bruin"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "demo"."items" WHERE 1 = 0`).WillReturnError(errors.New(`ERROR: relation "demo.items" does not exist (SQLSTATE 42P01)`))
				mock.ExpectQuery(regclassQuery).WithArgs(`"demo"."items"`).WillReturnRows(boolRow(false))
			},
			want: []string{},
		},
		{
			name: "a failed read is an error, not a first run", config: Config{Database: "bruin"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "demo"."items" WHERE 1 = 0`).WillReturnError(errors.New("permission denied"))
				mock.ExpectQuery(regclassQuery).WithArgs(`"demo"."items"`).WillReturnRows(boolRow(true))
			},
			wantErr: "permission denied",
		},
		{
			name: "Redshift", config: RedShiftConfig{Database: "dev"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "demo"."items" WHERE 1 = 0`).WillReturnRows(columnRows("id"))
			},
			want: []string{"id"},
		},
		{
			name: "Redshift source in another database: read directly, RelationExists can't see it", config: RedShiftConfig{Database: "dev"}, table: "other.demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "other"."demo"."items" WHERE 1 = 0`).WillReturnRows(columnRows("id", "city"))
			},
			want: []string{"id", "city"},
		},
		{
			name: "Redshift table missing in another database: an error, not a first run", config: RedShiftConfig{Database: "dev"}, table: "other.demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(`SELECT * FROM "other"."demo"."items" WHERE 1 = 0`).WillReturnError(errors.New(`relation "other.demo.items" does not exist`))
			},
			wantErr: "failed to read the columns",
		},
		{
			name: "Redshift, own database named: main's RelationExists as before", config: RedShiftConfig{Database: "dev"}, table: "DEV.demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(redshiftSchemaQuery).WithArgs("items", "demo").WillReturnRows(countRow(0))
				mock.ExpectQuery(redshiftExternalIn).WithArgs("items", "demo").WillReturnRows(countRow(0))
			},
			want: []string{},
		},
		{name: "a quoted name: an error from RelationExists, not a first run", config: Config{Database: "bruin"}, table: `demo."items"`, expect: func(pgxmock.PgxPoolIface) {}, wantErr: "is not a valid identifier"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			client, mock := newMockClient(t, tt.config, pgxmock.QueryMatcherEqual)
			tt.expect(mock)
			got, err := client.TableColumnNames(context.Background(), tt.table)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClient_QueryColumns(t *testing.T) {
	t.Parallel()
	const describe = "SELECT * FROM (\nSELECT id, amount FROM raw.src\n) AS q WHERE 1 = 0"
	fields := pgxmock.NewRowsWithColumnDefinition(
		pgconn.FieldDescription{Name: "id", DataTypeOID: 23, TypeModifier: -1},
		pgconn.FieldDescription{Name: "amount", DataTypeOID: 1700, TypeModifier: 655366},
	)
	const formatTypes = "SELECT format_type(23, -1), format_type(1700, 655366)"

	t.Run("each column's type as DDL writes it", func(t *testing.T) {
		t.Parallel()
		client, mock := newMockClient(t, Config{Database: "bruin"}, pgxmock.QueryMatcherEqual)
		mock.ExpectQuery(describe).WillReturnRows(fields)
		mock.ExpectQuery(formatTypes).WillReturnRows(pgxmock.NewRows([]string{"a", "b"}).AddRow("integer", "numeric(10,2)"))
		got, err := client.QueryColumns(context.Background(), "SELECT id, amount FROM raw.src")
		require.NoError(t, err)
		assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "integer"}, {Name: "amount", Type: "numeric(10,2)"}}, got)
	})

	t.Run("a failed type read is an error, not an untyped column", func(t *testing.T) {
		t.Parallel()
		client, mock := newMockClient(t, Config{Database: "bruin"}, pgxmock.QueryMatcherEqual)
		mock.ExpectQuery(describe).WillReturnRows(pgxmock.NewRowsWithColumnDefinition(
			pgconn.FieldDescription{Name: "id", DataTypeOID: 23, TypeModifier: -1},
			pgconn.FieldDescription{Name: "amount", DataTypeOID: 1700, TypeModifier: 655366},
		))
		mock.ExpectQuery(formatTypes).WillReturnError(errors.New("permission denied"))
		_, err := client.QueryColumns(context.Background(), "SELECT id, amount FROM raw.src")
		require.ErrorContains(t, err, "failed to read the query's column types: permission denied")
	})

	t.Run("a query that doesn't compile", func(t *testing.T) {
		t.Parallel()
		client, mock := newMockClient(t, Config{Database: "bruin"}, pgxmock.QueryMatcherEqual)
		mock.ExpectQuery(describe).WillReturnError(errors.New(`column "amount" does not exist`))
		_, err := client.QueryColumns(context.Background(), "SELECT id, amount FROM raw.src")
		require.ErrorContains(t, err, `failed to describe the query: column "amount" does not exist`)
	})
}
