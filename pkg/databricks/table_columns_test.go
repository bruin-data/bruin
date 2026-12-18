package databricks

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func describeRows(names ...string) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"col_name", "data_type", "comment"})
	for _, n := range names {
		rows.AddRow(n, "string", nil)
	}
	return rows
}

func TestDB_TableColumnNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		table   string
		schema  string
		setup   func(mock sqlmock.Sqlmock)
		want    []string
		wantErr string
	}{
		{
			name:  "schema.table, in table order",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").WillReturnRows(describeRows("id", "City"))
			},
			want: []string{"id", "City"},
		},
		{
			name:  "catalog.schema.table",
			table: "main.sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `main`.`sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE main.sales.orders").WillReturnRows(describeRows("id"))
			},
			want: []string{"id"},
		},
		{
			name:  "partition columns listed again after the columns are read once",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").
					WillReturnRows(describeRows("id", "dt", "", "# Partition Information", "# col_name", "dt"))
			},
			want: []string{"id", "dt"},
		},
		{
			name:  "missing table: no names (first run), no DESCRIBE",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").WillReturnRows(sqlmock.NewRows(showTablesColumns))
			},
			want: []string{},
		},
		{
			name:  "existing table whose columns can't be read: an error, not a first run",
			table: "sales.orders",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE sales.orders").WillReturnRows(describeRows())
			},
			wantErr: "exists but its columns could not be read",
		},
		{name: "a one-part name without a connection schema: main's RelationExists error, nothing read", table: "orders", wantErr: "orders"},
		{
			name:   "a one-part name is read in the connection's schema",
			table:  "orders",
			schema: "sales",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SHOW TABLES IN `sales` LIKE 'orders'").
					WillReturnRows(sqlmock.NewRows(showTablesColumns).AddRow("sales", "orders", false))
				mock.ExpectQuery("DESCRIBE TABLE `sales`.orders").WillReturnRows(describeRows("id"))
			},
			want: []string{"id"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
			db.config.Schema = tt.schema
			db.catalogBase = notFoundServer(t).URL // Unity Catalog doesn't answer: the SQL path decides
			if tt.setup != nil {
				tt.setup(mock)
			}
			got, err := db.TableColumnNames(t.Context(), tt.table)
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

func notFoundServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	return srv
}

// Unity Catalog answers: its columns, by position, signed like the SQL connection, and no SQL warehouse at all.
func TestDB_TableColumnNamesFromUnityCatalog(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, table, catalog string
		want                 []string
		asked                []string
	}{
		{"catalog.schema.table", "main.sales.orders", "", []string{"id", "City", "dt"}, []string{"/api/2.1/unity-catalog/tables/main.sales.orders Bearer tok"}},
		{"a two-part name in the connection's catalog", "sales.orders", "main", []string{"id", "City", "dt"}, []string{"/api/2.1/unity-catalog/tables/main.sales.orders Bearer tok"}},
		{"backticks are part of the name, not the path", "`main`.`sales`.`orders`", "", []string{"id", "City", "dt"}, []string{"/api/2.1/unity-catalog/tables/main.sales.orders Bearer tok"}},
		{"hive_metastore: not in Unity Catalog, no call", "hive_metastore.sales.orders", "", nil, nil},
		{"a two-part name without a catalog: no call", "sales.orders", "", nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var asked []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked = append(asked, r.URL.Path+" "+r.Header.Get("Authorization"))
				if r.URL.Path != "/api/2.1/unity-catalog/tables/main.sales.orders" {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write([]byte(`{"columns":[{"name":"dt","position":2},{"name":"id","position":0},{"name":"City","position":1}]}`))
			}))
			t.Cleanup(srv.Close)
			db, mock := newMockDB(t, sqlmock.QueryMatcherEqual)
			db.config.Token = "tok"
			db.config.Catalog = tt.catalog
			db.catalogBase = srv.URL
			got, ok := db.catalogColumnNames(t.Context(), tt.table)
			assert.Equal(t, tt.want != nil, ok)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.asked, asked)
			require.NoError(t, mock.ExpectationsWereMet(), "no SQL")
		})
	}
}

// A token without the unity-catalog scope gets 403 once; the client then reads with SQL only.
func TestDB_CatalogColumnNamesStopsAfterForbidden(t *testing.T) {
	t.Parallel()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		http.Error(w, `{"error_code":403}`, http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	db, _ := newMockDB(t, sqlmock.QueryMatcherEqual)
	db.config.Token = "tok"
	db.catalogBase = srv.URL
	for range 3 {
		_, ok := db.catalogColumnNames(t.Context(), "main.sales.orders")
		assert.False(t, ok)
	}
	assert.Equal(t, 1, calls)
}
