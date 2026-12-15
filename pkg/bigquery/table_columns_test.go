package bigquery

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
