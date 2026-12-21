package bigquery

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"
)

func TestClient_TableColumnNames(t *testing.T) {
	t.Parallel()

	fixture := func() map[string]map[string]*fakeDataset {
		projects := relationFixture()
		projects[testProjectID]["analytics"].tables["orders"].columns = []string{"order_id", "amount", "customer_id"}
		projects[testProjectID]["Marts"].tables["Revenue"].columns = []string{"day", "total"}
		projects["other-project"]["sales"].tables["deals"].columns = []string{"id"}
		return projects
	}
	tests := []struct {
		name  string
		table string
		want  []string
	}{
		{name: "table order, not sorted", table: "analytics.orders", want: []string{"order_id", "amount", "customer_id"}},
		{name: "project.dataset.table", table: "other-project.sales.deals", want: []string{"id"}},
		{name: "case-insensitive dataset matches another case", table: "Marts.revenue", want: []string{"day", "total"}},
		{name: "case-insensitive dataset name in another case", table: "marts.REVENUE", want: []string{"day", "total"}},
		{name: "case-sensitive dataset keeps names apart", table: "analytics.customers"},
		{name: "missing table", table: "analytics.missing"},
		{name: "missing dataset", table: "nowhere.orders"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := &fakeBigQuery{projects: fixture()}
			client := newFakeBigQueryClient(t, fake, testProjectID)

			got, err := client.TableColumnNames(t.Context(), tt.table)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			requests, _, queries := fake.snapshot()
			assert.Empty(t, queries, "reading columns must not run billed queries")
			for _, request := range requests {
				assert.True(t, strings.HasPrefix(request, http.MethodGet+" "), "only metadata reads, got %s", request)
			}
		})
	}
}

func TestClient_TableColumnNamesErrors(t *testing.T) {
	t.Parallel()
	fake := &fakeBigQuery{projects: relationFixture(), failures: map[string]int{
		"GET /projects/test-project/datasets/analytics/tables/orders": http.StatusForbidden,
	}}
	client := newFakeBigQueryClient(t, fake, testProjectID)

	_, err := client.TableColumnNames(t.Context(), "analytics.orders")
	require.ErrorContains(t, err, "failed to read the columns of table 'analytics.orders'")

	_, err = client.TableColumnNames(t.Context(), "orders")
	require.ErrorContains(t, err, "table name must be in dataset.table or project.dataset.table format")
}

func TestClient_TableColumnsHaveTypes(t *testing.T) {
	t.Parallel()
	projects := relationFixture()
	projects[testProjectID]["analytics"].tables["orders"].columns = []string{"order_id", "amount"}
	fake := &fakeBigQuery{projects: projects}
	client := newFakeBigQueryClient(t, fake, testProjectID)

	got, err := client.TableColumns(t.Context(), "analytics.orders")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "order_id", Type: "STRING"}, {Name: "amount", Type: "STRING"}}, got)
	_, _, queries := fake.snapshot()
	assert.Empty(t, queries, "the same tables.get as for the names, no billed query")
}

func TestFieldType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		field *bigquery.FieldSchema
		want  string
	}{
		{"legacy integer", &bigquery.FieldSchema{Type: bigquery.IntegerFieldType}, "INT64"},
		{"legacy float", &bigquery.FieldSchema{Type: bigquery.FloatFieldType}, "FLOAT64"},
		{"legacy boolean", &bigquery.FieldSchema{Type: bigquery.BooleanFieldType}, "BOOL"},
		{"timestamp", &bigquery.FieldSchema{Type: bigquery.TimestampFieldType}, "TIMESTAMP"},
		{"repeated string", &bigquery.FieldSchema{Type: bigquery.StringFieldType, Repeated: true}, "ARRAY<STRING>"},
		{"string with a max length", &bigquery.FieldSchema{Type: bigquery.StringFieldType, MaxLength: 10}, "STRING(10)"},
		{"numeric with precision", &bigquery.FieldSchema{Type: bigquery.NumericFieldType, Precision: 10, Scale: 2}, "NUMERIC(10, 2)"},
		{"bignumeric without precision", &bigquery.FieldSchema{Type: bigquery.BigNumericFieldType}, "BIGNUMERIC"},
		{"range", &bigquery.FieldSchema{Type: bigquery.RangeFieldType, RangeElementType: &bigquery.RangeElementType{Type: bigquery.DateFieldType}}, "RANGE<DATE>"},
		{"nested record, repeated", &bigquery.FieldSchema{Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType},
			{Name: "tags", Type: bigquery.StringFieldType, Repeated: true},
			{Name: "geo", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{{Name: "lat", Type: bigquery.FloatFieldType}}},
		}}, "ARRAY<STRUCT<`id` INT64, `tags` ARRAY<STRING>, `geo` STRUCT<`lat` FLOAT64>>>"},
		{"a field with no type makes the record unknown", &bigquery.FieldSchema{Type: bigquery.RecordFieldType, Schema: bigquery.Schema{{Name: "x"}}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, fieldType(tt.field))
		})
	}
}

func TestClient_QueryColumnsFromDryRun(t *testing.T) {
	t.Parallel()
	var dryRuns atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Configuration struct {
				DryRun bool `json:"dryRun"`
			} `json:"configuration"`
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		if body.Configuration.DryRun {
			dryRuns.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jobReference":{"projectId":"test-project","jobId":"j"},"configuration":{"dryRun":true,"query":{"query":"q"}},
			"status":{"state":"DONE"},"statistics":{"query":{"schema":{"fields":[
				{"name":"id","type":"INTEGER"},
				{"name":"tags","type":"STRING","mode":"REPEATED"},
				{"name":"geo","type":"RECORD","fields":[{"name":"lat","type":"FLOAT"}]}]}}}}`))
	}))
	defer server.Close()
	bq, err := bigquery.NewClient(t.Context(), "test-project", option.WithEndpoint(server.URL),
		option.WithCredentials(&google.Credentials{ProjectID: "test-project", TokenSource: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "t"})}))
	require.NoError(t, err)
	defer bq.Close()
	client := &Client{client: bq, config: &Config{ProjectID: "test-project"}}

	got, err := client.QueryColumns(t.Context(), "SELECT id, tags, geo FROM ds.t")
	require.NoError(t, err)
	assert.Equal(t, []sqlparser.Column{{Name: "id", Type: "INT64"}, {Name: "tags", Type: "ARRAY<STRING>"}, {Name: "geo", Type: "STRUCT<`lat` FLOAT64>"}}, got)
	assert.Equal(t, int32(1), dryRuns.Load(), "one dry run, nothing executed")
}
