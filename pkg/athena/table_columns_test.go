package athena

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/athena"
	"github.com/aws/aws-sdk-go/service/athena/athenaiface"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeMetadata struct {
	athenaiface.AthenaAPI
	table *athena.TableMetadata
	err   error
	asked []string
}

func (f *fakeMetadata) GetTableMetadataWithContext(_ aws.Context, in *athena.GetTableMetadataInput, _ ...request.Option) (*athena.GetTableMetadataOutput, error) {
	f.asked = append(f.asked, aws.StringValue(in.CatalogName)+"."+aws.StringValue(in.DatabaseName)+"."+aws.StringValue(in.TableName))
	if f.err != nil {
		return nil, f.err
	}
	return &athena.GetTableMetadataOutput{TableMetadata: f.table}, nil
}

func columnsOf(names ...string) []*athena.Column {
	cols := make([]*athena.Column, len(names))
	for i, n := range names {
		cols[i] = &athena.Column{Name: aws.String(n)}
	}
	return cols
}

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	exists := func(schema, table string) string {
		return "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema IN (" + schema + ") AND table_name IN (" + table + ")"
	}
	count := func(n int64) *sqlmock.Rows { return sqlmock.NewRows([]string{"_col0"}).AddRow(n) }
	columns := "FROM information_schema.columns WHERE table_schema = 'staging' AND table_name = 'events'"
	columnRows := func(names ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable"})
		for _, n := range names {
			rows.AddRow(n, "varchar", "YES")
		}
		return rows
	}
	notFound := errors.New("MetadataException: EntityNotFoundException: Table events not found")
	tests := []struct {
		name    string
		table   string
		api     *fakeMetadata
		expect  func(sqlmock.Sqlmock)
		want    []string
		asked   []string
		wantErr string
	}{
		{
			name:  "existing table: one catalog call, columns then partition columns, no query",
			table: "staging.events",
			api:   &fakeMetadata{table: &athena.TableMetadata{Columns: columnsOf("id", "city"), PartitionKeys: columnsOf("dt")}},
			want:  []string{"id", "city", "dt"},
			asked: []string{"AwsDataCatalog.staging.events"},
		},
		{
			name:  "a one-part name is in the connection's database; Glue stores names in lower case",
			table: "Events",
			api:   &fakeMetadata{table: &athena.TableMetadata{Columns: columnsOf("id")}},
			want:  []string{"id"},
			asked: []string{"AwsDataCatalog.analytics.events"},
		},
		{
			name:  "the catalog call fails and RelationExists says missing: no names (first run)",
			table: "staging.events",
			api:   &fakeMetadata{err: notFound},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(columns)).WillReturnRows(columnRows())
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(0))
			},
			want:  []string{},
			asked: []string{"AwsDataCatalog.staging.events"},
		},
		{
			name:  "a role without GetTableMetadata: the SQL read, as before",
			table: "staging.events",
			api:   &fakeMetadata{err: errors.New("AccessDeniedException: not authorized")},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(columns)).WillReturnRows(columnRows("id", "city"))
			},
			want:  []string{"id", "city"},
			asked: []string{"AwsDataCatalog.staging.events"},
		},
		{
			name:  "both reads fail for an existing table: their errors, not a first run",
			table: "staging.events",
			api:   &fakeMetadata{err: errors.New("AccessDeniedException: not authorized")},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(columns)).WillReturnError(errors.New("AccessDenied on information_schema"))
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(1))
			},
			asked:   []string{"AwsDataCatalog.staging.events"},
			wantErr: "AccessDeniedException",
		},
		{
			name:  "an existing table without columns: an error, not a first run",
			table: "staging.events",
			api:   &fakeMetadata{table: &athena.TableMetadata{}},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(exists("'staging', 'staging'", "'events', 'events'"))).WillReturnRows(count(1))
			},
			asked:   []string{"AwsDataCatalog.staging.events"},
			wantErr: "exists but its columns could not be read",
		},
		{
			name:  "a table in another catalog: an error, no catalog call",
			table: "other.staging.events",
			api:   &fakeMetadata{},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(`SELECT COUNT(*) FROM "other".information_schema.tables`)).WillReturnRows(count(1))
			},
			wantErr: "tables in another catalog are not supported",
		},
		{name: "a quoted name: RelationExists' error", table: `"my-db".events`, api: &fakeMetadata{}, expect: func(sqlmock.Sqlmock) {}, wantErr: "quoted names are not supported"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDB, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer mockDB.Close()
			if tt.expect != nil {
				tt.expect(mock)
			}
			db := &DB{conn: sqlx.NewDb(mockDB, "sqlmock"), config: &Config{Database: "analytics"}, metadata: tt.api}
			got, err := db.TableColumnNames(context.Background(), tt.table)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			assert.Equal(t, tt.asked, tt.api.asked)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
