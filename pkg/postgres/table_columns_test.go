package postgres

import (
	"context"
	"errors"
	"testing"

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
				mock.ExpectQuery(regclassQuery).WithArgs(`"demo"."MyTable"`).WillReturnRows(boolRow(true))
				mock.ExpectQuery(`SELECT * FROM "demo"."MyTable" WHERE 1 = 0`).WillReturnRows(columnRows("id", "MyId"))
			},
			want: []string{"id", "MyId"},
		},
		{
			name: "missing table: no names (first run), no read", config: Config{Database: "bruin"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(regclassQuery).WithArgs(`"demo"."items"`).WillReturnRows(boolRow(false))
			},
			want: []string{},
		},
		{
			name: "a failed read is an error, not a first run", config: Config{Database: "bruin"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(regclassQuery).WithArgs(`"demo"."items"`).WillReturnRows(boolRow(true))
				mock.ExpectQuery(`SELECT * FROM "demo"."items" WHERE 1 = 0`).WillReturnError(errors.New("permission denied"))
			},
			wantErr: "permission denied",
		},
		{
			name: "Redshift", config: RedShiftConfig{Database: "dev"}, table: "demo.items",
			expect: func(mock pgxmock.PgxPoolIface) {
				mock.ExpectQuery(redshiftSchemaQuery).WithArgs("items", "demo").WillReturnRows(countRow(1))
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
