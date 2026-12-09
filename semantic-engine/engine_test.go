package semantic

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// --- shared helpers ---

func expectContains(t *testing.T, got, want string) {
	t.Helper()
	if !strings.Contains(got, want) {
		t.Fatalf("expected SQL to contain %q\nSQL: %s", want, got)
	}
}

func expectNotContains(t *testing.T, got, unwanted string) {
	t.Helper()
	if strings.Contains(got, unwanted) {
		t.Fatalf("expected SQL NOT to contain %q\nSQL: %s", unwanted, got)
	}
}

const paidFilter = "status = 'paid'"

func minimalEngine(t *testing.T, m *Model) *Engine {
	t.Helper()
	e, err := NewEngine(m)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return e
}

// richTestModel exercises every dimension kind, metric kind, segment, and
// window flavor the engine supports. Tests share this model to avoid drift.
func richTestModel() *Model {
	return &Model{
		Name:   "orders",
		Source: Source{Table: "analytics.fct_orders"},
		Dimensions: []Dimension{
			{Name: "order_id", Type: "string", Hidden: true},
			{Name: "status", Type: "string"},
			{Name: "country", Type: "string"},
			{Name: "category", Type: "string"},
			{
				Name: "order_date",
				Type: "time",
				Granularities: map[string]string{
					"day":   "date_trunc('day', order_date)",
					"month": "date_trunc('month', order_date)",
					"year":  "date_trunc('year', order_date)",
				},
			},
			{Name: "is_first_order", Type: "boolean", Expression: "customer_order_number = 1"},
			{Name: "order_size", Type: "string", Expression: "case when amount >= 100 then 'large' else 'small' end"},
		},
		Metrics: []Metric{
			{Name: "revenue", Expression: "sum(amount)"},
			{Name: "cost", Expression: "sum(cogs)"},
			{Name: "order_count", Expression: "count(distinct order_id)"},
			{Name: "row_count", Expression: "count(*)"},
			{Name: "completed_revenue", Expression: "sum(amount)", Filter: "status = 'completed'"},
			{Name: "completed_count", Expression: "count(*)", Filter: "status = 'completed'"},
			{Name: "completed_distinct_orders", Expression: "count(distinct order_id)", Filter: "status = 'completed'"},
			{Name: "all_completed", Expression: "bool_and(is_paid)", Filter: "status = 'completed'"},
			{Name: "oreilly_revenue", Expression: "sum(CASE WHEN category = $$O'Reilly$$ THEN amount ELSE 0 END)", Filter: "status = 'completed'"},
			// Viewer values end up in literals like these; their text is never SQL.
			{Name: "quoted_revenue", Expression: "sum(CASE WHEN category = 'Pro Max (2024), sum(x' THEN amount END) -- note", Filter: "status = 'completed'"},
			{Name: "distinct_paren", Expression: "count(distinct(order_id));", Filter: "status = 'completed'"},
			{Name: "profit", Expression: "{revenue} - {cost}"},
			{Name: "avg_order_value", Expression: "{revenue} / {order_count}"},
			{Name: "profit_margin", Expression: "{profit} / {revenue}"},
			{Name: "completion_rate", Expression: "{completed_revenue} / {revenue}"},
			// mixed-expression metric (allowed outside window chains)
			{Name: "raw_aov", Expression: "sum(amount) / {order_count}"},
			{
				Name:       "running_revenue",
				Expression: "{revenue}",
				Window:     &Window{Type: "running_total", OrderBy: "order_date", PartitionBy: []string{"category"}},
			},
			{
				Name:       "prev_revenue",
				Expression: "{revenue}",
				Window:     &Window{Type: "lag", OrderBy: "order_date", PartitionBy: []string{"category"}, Offset: 1},
			},
			{
				Name:       "next_revenue",
				Expression: "{revenue}",
				Window:     &Window{Type: "lead", OrderBy: "order_date", Offset: 2},
			},
			{
				Name:       "revenue_rank",
				Expression: "{revenue}",
				Window:     &Window{Type: "rank", OrderBy: "order_date"},
			},
			{
				Name:       "revenue_share",
				Expression: "{revenue}",
				Window:     &Window{Type: "percent_of_total"},
			},
			{
				Name:       "revenue_growth",
				Expression: "({revenue} - {prev_revenue}) / {prev_revenue}",
			},
		},
		Segments: []Segment{
			{Name: "completed", Filter: "status = 'completed'"},
			{Name: "high_value", Filter: "amount > 100"},
			{Name: "us", Filter: "country = 'US'"},
		},
	}
}

// --- fixture / loader tests ---

func TestLoadDir_FixtureModels(t *testing.T) {
	t.Parallel()

	models, err := LoadDir("testdata/project/semantic")
	if err != nil {
		t.Fatal(err)
	}
	model, ok := models["sales"]
	if !ok {
		t.Fatalf("expected sales model, got %v", Names(models))
	}
	if model.Source.Table != "analytics.orders" {
		t.Fatalf("unexpected source table: %s", model.Source.Table)
	}
}

func TestLoadDir_LoadsNestedModelFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	nested := filepath.Join(dir, "commerce")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatalf("create fixture dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nested, "orders.yml"), []byte("name: orders\nsource:\n  table: analytics.orders\nmetrics:\n  - name: revenue\n    expression: sum(amount)\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	models, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := models["orders"]; !ok {
		t.Fatalf("expected nested orders model, got %v", Names(models))
	}
}

func TestLoadFile_AcceptsJoinedNoteDimensions(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "orders.yml")
	body := `name: orders
source:
  table: analytics.orders
joins:
  - { name: customers, relationship: many_to_one, foreign_key: customer_id }
notes:
  - id: customer_context
    dimensions:
      - { name: customers.country, type: select }
      - { name: region, type: select }
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	if _, err := LoadFile(path); err != nil {
		t.Fatalf("load standalone model with joined note dimensions: %v", err)
	}
}

func TestQueryJSON_AcceptsShorthandRefs(t *testing.T) {
	t.Parallel()

	body := `{
  "dimensions": ["order_date:month", {"name": "region"}],
  "metrics": ["revenue"],
  "sort": ["revenue:desc", {"name": "region", "direction": "asc"}]
}`
	var q Query
	if err := json.Unmarshal([]byte(body), &q); err != nil {
		t.Fatalf("unmarshal query: %v", err)
	}

	wantDims := []DimensionRef{{Name: "order_date", Granularity: "month"}, {Name: "region"}}
	wantSort := []SortSpec{{Name: "revenue", Direction: "desc"}, {Name: "region", Direction: "asc"}}
	if !reflect.DeepEqual(q.Dimensions, wantDims) {
		t.Fatalf("dimensions = %+v, want %+v", q.Dimensions, wantDims)
	}
	if !reflect.DeepEqual(q.Sort, wantSort) {
		t.Fatalf("sort = %+v, want %+v", q.Sort, wantSort)
	}

	if err := json.Unmarshal([]byte(`{"sort": ["revenue:sideways"]}`), &q); err == nil {
		t.Fatal("expected an invalid sort direction to be rejected")
	}
}

func TestLoadDirPartial_ReportsParseErrorsByFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "broken.yml"), []byte("name: broken\nsource:\n  table: ["), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	models, invalid, err := LoadDirPartial(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 0 {
		t.Fatalf("expected no valid models, got %v", Names(models))
	}
	got := invalid["broken.yml"]
	if got == nil {
		t.Fatalf("expected broken.yml in invalid map, got %v", invalid)
	}
	if !strings.Contains(got.Error(), "loading broken.yml") {
		t.Fatalf("expected file path in error, got %q", got.Error())
	}
}

func TestLoadFile_RejectsInvalidModel(t *testing.T) {
	t.Parallel()

	if _, err := LoadFile("testdata/project/semantic/does_not_exist.yml"); err == nil {
		t.Fatal("expected error loading nonexistent file")
	}
}

func TestLoadFile_DefaultsModelSchemaToV1(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sales.yml")
	if err := os.WriteFile(path, []byte("name: sales\nsource:\n  table: sales\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model without schema: %v", err)
	}
	if model.Schema != "v1" {
		t.Fatalf("expected default schema v1, got %q", model.Schema)
	}
}

func TestLoadFile_ParsesAndMarshalsDomain(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "signups.yml")
	if err := os.WriteFile(path, []byte("name: signups\ndomain: growth\nsource:\n  table: signups\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model with domain: %v", err)
	}
	if model.Domain != "growth" {
		t.Fatalf("expected domain growth, got %q", model.Domain)
	}
	encoded, err := json.Marshal(model)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"domain":"growth"`) {
		t.Fatalf("expected domain in JSON, got %s", encoded)
	}

	model.Domain = ""
	encoded, err = json.Marshal(model)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), `"domain"`) {
		t.Fatalf("expected empty domain to be omitted, got %s", encoded)
	}
}

func TestLoadFile_RejectsNonStringDomain(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "signups.yml")
	if err := os.WriteFile(path, []byte("name: signups\ndomain: [growth]\nsource:\n  table: signups\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	if _, err := LoadFile(path); err == nil || !strings.Contains(err.Error(), "schema validation failed") {
		t.Fatalf("expected schema validation error for non-string domain, got %v", err)
	}
}

func TestLoadFile_AcceptsLegacyDacSchemaID(t *testing.T) {
	t.Parallel()

	// dac models written before the engine was shared declared this URL as
	// their schema id; the engine must keep accepting it so those files do
	// not need to be migrated.
	path := filepath.Join(t.TempDir(), "sales.yml")
	body := "schema: https://getbruin.com/schemas/dac/semantic-model/v1\nname: sales\nsource:\n  table: sales\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model with legacy schema id: %v", err)
	}
	if model.Schema != "https://getbruin.com/schemas/dac/semantic-model/v1" {
		t.Fatalf("expected legacy schema id preserved, got %q", model.Schema)
	}
}

func TestLoadFile_AcceptsQuerySource(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "orders.yml")
	body := "name: orders\nsource:\n  query: |\n    select * from analytics.orders\n    where deleted_at is null\nmetrics:\n  - name: revenue\n    expression: sum(amount)\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model with source.query: %v", err)
	}
	if !model.Source.HasQuery() {
		t.Fatal("expected source.query to be set")
	}
	if model.Source.Table != "" {
		t.Fatalf("expected empty source.table, got %q", model.Source.Table)
	}
	want := "(select * from analytics.orders\nwhere deleted_at is null\n) AS orders"
	if got := model.SourceRelation(); got != want {
		t.Fatalf("SourceRelation() = %q, want %q", got, want)
	}
}

func TestLoadFile_AcceptsParenthesizedTableSource(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "orders.yml")
	body := "name: orders\nsource:\n  table: |\n    (\n      select * from analytics.orders\n      where deleted_at is null\n    ) as orders\nmetrics:\n  - name: revenue\n    expression: sum(amount)\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model with parenthesized source.table: %v", err)
	}
	if !model.Source.IsQueryable() {
		t.Fatal("expected parenthesized source.table to be queryable")
	}
	if model.Source.HasQuery() {
		t.Fatal("parenthesized source.table should not set source.query")
	}
}

func TestLoadFile_RejectsTableAndQueryTogether(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "orders.yml")
	body := "name: orders\nsource:\n  table: analytics.orders\n  query: select 1\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	_, err := LoadFile(path)
	if err == nil {
		t.Fatal("expected error when both source.table and source.query are set")
	}
	if !strings.Contains(err.Error(), "source.table and source.query cannot both be set") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFile_RejectsEmptySource(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "orders.yml")
	if err := os.WriteFile(path, []byte("name: orders\nsource: {}\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	_, err := LoadFile(path)
	if err == nil {
		t.Fatal("expected error when source has neither table nor query")
	}
	if !strings.Contains(err.Error(), "source.table or source.query is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestGenerateSQL_QuerySource(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, &Model{
		Name:    "orders",
		Source:  Source{Query: "select * from analytics.orders where deleted_at is null"},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(amount)"}},
	})

	sql, err := engine.GenerateSQL(&Query{Metrics: []string{"revenue"}})
	if err != nil {
		t.Fatalf("GenerateSQL: %v", err)
	}
	expectContains(t, sql, "FROM (select * from analytics.orders where deleted_at is null\n) AS orders")
}

func TestGenerateSQL_ParenthesizedTableSource(t *testing.T) {
	t.Parallel()

	table := "(\n      select * from analytics.orders\n      where deleted_at is null\n    ) as orders"
	engine := minimalEngine(t, &Model{
		Name:    "orders",
		Source:  Source{Table: table},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(amount)"}},
	})

	sql, err := engine.GenerateSQL(&Query{Metrics: []string{"revenue"}})
	if err != nil {
		t.Fatalf("GenerateSQL: %v", err)
	}
	expectContains(t, sql, "FROM "+table)
}

func TestSourceDryRunSQL(t *testing.T) {
	t.Parallel()

	querySource := Source{Query: "select 1 as id;"}
	if got := querySource.DryRunSQL("orders"); got != "SELECT * FROM (select 1 as id\n) AS orders" {
		t.Fatalf("query DryRunSQL = %q", got)
	}

	tableSource := Source{Table: "(select 1 as id) as orders"}
	if got := tableSource.DryRunSQL("orders"); got != "SELECT * FROM (select 1 as id) as orders" {
		t.Fatalf("table DryRunSQL = %q", got)
	}
}

func TestSourceRelation_QuotesUnsafeAliases(t *testing.T) {
	t.Parallel()

	querySource := Source{Query: "select 1 as id"}
	cases := []struct {
		alias string
		want  string
	}{
		{alias: "orders", want: "(select 1 as id\n) AS orders"},
		{alias: "day", want: "(select 1 as id\n) AS day"},
		{alias: "order-items", want: "(select 1 as id\n) AS \"order-items\""},
		{alias: "sales model", want: "(select 1 as id\n) AS \"sales model\""},
		{alias: "order", want: "(select 1 as id\n) AS \"order\""},
		{alias: `we"ird`, want: "(select 1 as id\n) AS \"we\"\"ird\""},
	}

	for _, tc := range cases {
		if got := querySource.Relation(tc.alias); got != tc.want {
			t.Fatalf("Relation(%q) = %q, want %q", tc.alias, got, tc.want)
		}
	}
}

func TestSourceRelation_TrailingLineComment(t *testing.T) {
	t.Parallel()

	source := Source{Query: "select 1 -- keep this note"}
	if got := source.Relation("orders"); got != "(select 1 -- keep this note\n) AS orders" {
		t.Fatalf("Relation() = %q", got)
	}
	if got := source.Relation(""); got != "(select 1 -- keep this note\n)" {
		t.Fatalf("Relation() = %q", got)
	}
}

func TestLoadFile_PreservesNoteDimensionReferences(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sales.yml")
	body := `name: sales
source:
  table: sales
dimensions:
  - { name: region, type: string }
  - { name: channel, type: string }
notes:
  - id: regional_rollout
    dimensions:
      - name: region
        type: select
        required: true
      - name: channel
        type: select
        multiselect: true
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model: %v", err)
	}
	if len(model.Notes) != 1 || len(model.Notes[0].Dimensions) != 2 {
		t.Fatalf("unexpected notes: %#v", model.Notes)
	}
	required := model.Notes[0].Dimensions[0]
	if !required.Required || required.Type != "select" {
		t.Fatalf("expected required select dimension, got %#v", required)
	}
	multi := model.Notes[0].Dimensions[1]
	if multi.Required {
		t.Fatal("expected omitted required to default to false")
	}
	if !multi.Multiselect {
		t.Fatal("expected multiselect: true")
	}

	encoded, err := json.Marshal(model.Notes[0])
	if err != nil {
		t.Fatalf("marshal note: %v", err)
	}
	want := `{"id":"regional_rollout","dimensions":[{"name":"region","type":"select","required":true},{"name":"channel","type":"select","multiselect":true}]}`
	if string(encoded) != want {
		t.Fatalf("unexpected note JSON:\n got: %s\nwant: %s", encoded, want)
	}
}

func TestLoadFile_PreservesEmptyNoteDimensions(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sales.yml")
	body := `name: sales
source:
  table: sales
notes:
  - id: dashboard_context
    dimensions: []
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model: %v", err)
	}
	if len(model.Notes) != 1 || model.Notes[0].Dimensions == nil || len(model.Notes[0].Dimensions) != 0 {
		t.Fatalf("expected an explicit empty dimensions list, got %#v", model.Notes)
	}
	encoded, err := json.Marshal(model.Notes[0])
	if err != nil {
		t.Fatalf("marshal note: %v", err)
	}
	if string(encoded) != `{"id":"dashboard_context","dimensions":[]}` {
		t.Fatalf("unexpected note JSON: %s", encoded)
	}
}

func TestLoadFile_AcceptsUntypedNoteDimension(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sales.yml")
	body := "name: sales\nsource:\n  table: sales\ndimensions:\n  - {name: region, type: string}\nnotes:\n  - id: regional_rollout\n    dimensions:\n      - {name: region, multiselect: true}\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	model, err := LoadFile(path)
	if err != nil {
		t.Fatalf("load model: %v", err)
	}
	encoded, err := json.Marshal(model.Notes[0])
	if err != nil {
		t.Fatalf("marshal note: %v", err)
	}
	if want := `{"id":"regional_rollout","dimensions":[{"name":"region","multiselect":true}]}`; string(encoded) != want {
		t.Fatalf("unexpected note JSON:\n got: %s\nwant: %s", encoded, want)
	}
}

func TestLoadFile_RejectsInvalidNoteDimensionConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		dimension string
		message   string
	}{
		{
			name:      "invalid type",
			dimension: "{name: region, type: dropdown}",
			message:   "type",
		},
		{
			name:      "required is not a boolean",
			dimension: "{name: region, type: select, required: mandatory}",
			message:   "required",
		},
		{
			name:      "multiselect boolean",
			dimension: "{name: region, type: boolean, multiselect: true}",
			message:   "multiselect",
		},
		{
			name:      "multiselect date-range",
			dimension: "{name: region, type: date-range, multiselect: true}",
			message:   "multiselect",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "sales.yml")
			body := "name: sales\nsource:\n  table: sales\ndimensions:\n  - {name: region, type: string}\nnotes:\n  - id: regional_rollout\n    dimensions:\n      - " + test.dimension + "\n"
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatalf("write fixture: %v", err)
			}

			if _, err := LoadFile(path); err == nil || !strings.Contains(err.Error(), test.message) {
				t.Fatalf("expected error containing %q, got %v", test.message, err)
			}
		})
	}
}

func TestLoadFile_PreservesDateRangeNoteDimension(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "orders.yml")
	body := "name: orders\nsource:\n  table: orders\ndimensions:\n  - {name: created_at, type: time}\nnotes:\n  - id: period\n    dimensions:\n      - {name: created_at, type: date-range, required: true}\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	model, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if model.Dimensions[0].Type != "time" {
		t.Fatal("a date-range note must not change the semantic dimension type")
	}
	encoded, err := json.Marshal(model.Notes[0])
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"id":"period","dimensions":[{"name":"created_at","type":"date-range","required":true}]}`; string(encoded) != want {
		t.Fatalf("unexpected note JSON: %s", encoded)
	}
}

func TestLoadFile_RejectsDuplicateNoteIdentifiers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		notes   string
		message string
	}{
		{
			name: "note ids",
			notes: `
  - id: rollout
    dimensions: [{name: region, type: select}]
  - id: rollout
    dimensions: [{name: channel, type: select}]
`,
			message: "duplicate note id: rollout",
		},
		{
			name: "dimension names",
			notes: `
  - id: rollout
    dimensions:
      - {name: region, type: select}
      - {name: region, type: select}
`,
			message: `note "rollout": duplicate dimension "region"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "sales.yml")
			body := "name: sales\nsource:\n  table: sales\ndimensions:\n  - {name: region, type: string}\n  - {name: channel, type: string}\nnotes:" + test.notes
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatalf("write fixture: %v", err)
			}

			if _, err := LoadFile(path); err == nil || !strings.Contains(err.Error(), test.message) {
				t.Fatalf("expected %q validation error, got %v", test.message, err)
			}
		})
	}
}

func TestLoadDir_EmptyDirIsOk(t *testing.T) {
	t.Parallel()

	models, err := LoadDir("")
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 0 {
		t.Fatalf("expected empty map, got %v", models)
	}
}

// --- table-driven SQL generation ---

type sqlCase struct {
	name    string
	query   Query
	must    []string
	mustNot []string
}

func TestGenerateSQL_Cases(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, richTestModel())

	cases := []sqlCase{
		// --- dimensions ---
		{
			name:  "single base metric",
			query: Query{Metrics: []string{"revenue"}},
			must:  []string{"SELECT sum(amount) AS revenue", "FROM analytics.fct_orders"},
			mustNot: []string{
				"GROUP BY",
				"WHERE",
				"ORDER BY",
				"LIMIT",
			},
		},
		{
			name: "metric with column dimension",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
			},
			must: []string{
				"SELECT country AS country, sum(amount) AS revenue",
				"GROUP BY 1",
			},
		},
		{
			name: "multiple base metrics",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue", "cost", "row_count"},
			},
			must: []string{
				"sum(amount) AS revenue",
				"sum(cogs) AS cost",
				"count(*) AS row_count",
				"GROUP BY 1",
			},
		},
		{
			name: "time dimension with month granularity",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"revenue"},
			},
			must: []string{"date_trunc('month', order_date) AS order_date", "GROUP BY 1"},
		},
		{
			name: "time dimension defaults to bare column without granularity",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_date"}},
				Metrics:    []string{"revenue"},
			},
			must:    []string{"order_date AS order_date"},
			mustNot: []string{"date_trunc"},
		},
		{
			name: "calculated dimension uses expression",
			query: Query{
				Dimensions: []DimensionRef{{Name: "is_first_order"}},
				Metrics:    []string{"revenue"},
			},
			must: []string{"customer_order_number = 1 AS is_first_order"},
		},
		{
			name: "calculated dimension with case expression",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_size"}},
				Metrics:    []string{"revenue"},
			},
			must: []string{"case when amount >= 100 then 'large' else 'small' end AS order_size"},
		},
		{
			name: "multiple dimensions",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}, {Name: "category"}},
				Metrics:    []string{"revenue"},
			},
			must: []string{
				"country AS country",
				"category AS category",
				"GROUP BY 1, 2",
			},
		},
		{
			name:  "hidden dimension still queryable",
			query: Query{Dimensions: []DimensionRef{{Name: "order_id"}}, Metrics: []string{"row_count"}},
			must:  []string{"order_id AS order_id"},
		},

		// --- filtered base metrics ---
		{
			name:  "sum with filter wraps in CASE WHEN",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"completed_revenue"}},
			must:  []string{"sum(CASE WHEN status = 'completed' THEN amount ELSE NULL END) AS completed_revenue"},
		},
		{
			name:  "count star with filter rewrites to CASE WHEN 1",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"completed_count"}},
			must:  []string{"count(CASE WHEN status = 'completed' THEN 1 ELSE NULL END) AS completed_count"},
		},
		{
			name:  "count distinct with filter preserves DISTINCT",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"completed_distinct_orders"}},
			must:  []string{"count(DISTINCT CASE WHEN status = 'completed' THEN order_id ELSE NULL END) AS completed_distinct_orders"},
		},
		{
			name:  "filter works with any aggregate function",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"all_completed"}},
			must:  []string{"bool_and(CASE WHEN status = 'completed' THEN is_paid ELSE NULL END) AS all_completed"},
		},
		{
			name:  "filter keeps dollar-quoted strings intact",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"oreilly_revenue"}},
			must:  []string{"sum(CASE WHEN status = 'completed' THEN CASE WHEN category = $$O'Reilly$$ THEN amount ELSE 0 END ELSE NULL END) AS oreilly_revenue"},
		},
		{
			name:  "filter ignores parentheses, commas, aggregates, and comments in quoted text",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"quoted_revenue"}},
			must:  []string{"sum(CASE WHEN status = 'completed' THEN CASE WHEN category = 'Pro Max (2024), sum(x' THEN amount END ELSE NULL END) AS quoted_revenue"},
		},
		{
			name:  "filter keeps DISTINCT written as a call",
			query: Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"distinct_paren"}},
			must:  []string{"count(DISTINCT CASE WHEN status = 'completed' THEN (order_id) ELSE NULL END) AS distinct_paren"},
		},

		// --- derived metrics ---
		{
			name: "simple derived metric one level",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"avg_order_value"},
			},
			must: []string{"sum(amount) / NULLIF(count(distinct order_id), 0) AS avg_order_value"},
		},
		{
			name: "nested derived metric two levels",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"profit_margin"},
			},
			// profit = revenue - cost; profit_margin = profit / revenue.
			// Inner expansion gets parens because it has top-level `-`.
			must: []string{"(sum(amount) - sum(cogs)) / NULLIF(sum(amount), 0) AS profit_margin"},
		},
		{
			name: "derived subtraction no NULLIF",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"profit"},
			},
			must:    []string{"sum(amount) - sum(cogs) AS profit"},
			mustNot: []string{"NULLIF"},
		},
		{
			name: "derived referencing filtered metric",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"completion_rate"},
			},
			must: []string{
				"sum(CASE WHEN status = 'completed' THEN amount ELSE NULL END) / NULLIF(sum(amount), 0) AS completion_rate",
			},
		},
		{
			name: "mixed expression derived metric",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"raw_aov"},
			},
			must: []string{"sum(amount) / NULLIF(count(distinct order_id), 0) AS raw_aov"},
		},

		// --- segments ---
		{
			name: "single segment lands in WHERE",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Segments:   []string{"completed"},
			},
			must: []string{"WHERE status = 'completed'"},
		},
		{
			name: "multiple segments AND together",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Segments:   []string{"completed", "high_value"},
			},
			must: []string{"WHERE status = 'completed' AND amount > 100"},
		},

		// --- structured filters ---
		{
			name: "filter equals string",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "equals", Value: "US"}},
			},
			must: []string{"WHERE country = 'US'"},
		},
		{
			name: "filter not_equals",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "not_equals", Value: "cancelled"}},
			},
			must: []string{"WHERE (status != 'cancelled' OR status IS NULL)"},
		},
		{
			name: "filter gte",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "order_date", Operator: "gte", Value: "2024-01-01"}},
			},
			must: []string{"WHERE order_date >= '2024-01-01'"},
		},
		{
			name: "filter in list",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "in", Value: []string{"shipped", "delivered"}}},
			},
			must: []string{"WHERE status IN ('shipped', 'delivered')"},
		},
		{
			name: "filter not_in list",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "not_in", Value: []string{"cancelled"}}},
			},
			must: []string{"WHERE (status NOT IN ('cancelled') OR status IS NULL)"},
		},
		{
			name: "filter in list with null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "in", Value: []interface{}{"shipped", nil}}},
			},
			must: []string{"WHERE (status IN ('shipped') OR status IS NULL)"},
		},
		{
			name: "filter not_in list with null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "not_in", Value: []interface{}{"cancelled", nil}}},
			},
			must: []string{"WHERE (status NOT IN ('cancelled') AND status IS NOT NULL)"},
		},
		{
			name: "filter in only null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "in", Value: []interface{}{nil}}},
			},
			must: []string{"WHERE status IS NULL"},
		},
		{
			name: "filter not_in only null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "not_in", Value: []interface{}{nil}}},
			},
			must: []string{"WHERE status IS NOT NULL"},
		},
		{
			name: "filter in empty list does not select nulls",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "in", Value: []interface{}{}}},
			},
			must:    []string{"WHERE status IN ()"},
			mustNot: []string{"IS NULL"},
		},
		{
			name: "filter in string null is a literal",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "status", Operator: "in", Value: []interface{}{"shipped", "null"}}},
			},
			must:    []string{"WHERE status IN ('shipped', 'null')"},
			mustNot: []string{"IS NULL"},
		},
		{
			name: "filter between number range",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "between", Value: []interface{}{100, 500}}},
			},
			must: []string{"WHERE country BETWEEN 100 AND 500"},
		},
		{
			name: "filter is_null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "is_null"}},
			},
			must: []string{"WHERE country IS NULL"},
		},
		{
			name: "filter is_not_null",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "is_not_null"}},
			},
			must: []string{"WHERE country IS NOT NULL"},
		},
		{
			name: "raw expression filter passes through",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Expression: "country IN ('US', 'CA') OR region = 'EU'"}},
			},
			must: []string{"WHERE country IN ('US', 'CA') OR region = 'EU'"},
		},
		{
			name: "filter expression with dimension ref",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Expression: "{is_first_order} = TRUE"}},
			},
			must: []string{"WHERE customer_order_number = 1 = TRUE"},
		},
		{
			name: "filter expression with metric ref routes to HAVING",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Filters:    []Filter{{Expression: "{revenue} > 1000"}},
			},
			must:    []string{"HAVING sum(amount) > 1000"},
			mustNot: []string{"WHERE sum(amount)"},
		},
		{
			name: "filter expression with derived metric ref routes to HAVING",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"profit"},
				Filters:    []Filter{{Expression: "{profit_margin} > 0.2"}},
			},
			must: []string{"HAVING"},
		},
		{
			name: "mixed WHERE and HAVING from filters",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Filters: []Filter{
					{Dimension: "country", Operator: "equals", Value: "US"},
					{Expression: "{revenue} > 1000"},
				},
			},
			must: []string{"WHERE country = 'US'", "HAVING sum(amount) > 1000"},
		},
		{
			name: "filter combined with segment",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Filters:    []Filter{{Dimension: "country", Operator: "equals", Value: "US"}},
				Segments:   []string{"completed"},
			},
			must: []string{"WHERE country = 'US' AND status = 'completed'"},
		},
		{
			name: "raw aggregate expression filter routes to HAVING",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Filters:    []Filter{{Expression: "sum(amount) > 1000"}},
			},
			must:    []string{"HAVING sum(amount) > 1000"},
			mustNot: []string{"WHERE sum(amount)"},
		},

		// --- sort and limit ---
		{
			name: "sort desc",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Sort:       []SortSpec{{Name: "revenue", Direction: "desc"}},
			},
			must: []string{"ORDER BY revenue DESC"},
		},
		{
			name: "sort default direction is asc",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Sort:       []SortSpec{{Name: "country"}},
			},
			must: []string{"ORDER BY country ASC"},
		},
		{
			name: "multiple sorts",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}, {Name: "category"}},
				Metrics:    []string{"revenue"},
				Sort: []SortSpec{
					{Name: "country", Direction: "asc"},
					{Name: "revenue", Direction: "desc"},
				},
			},
			must: []string{"ORDER BY country ASC, revenue DESC"},
		},
		{
			name: "sort with limit",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country"}},
				Metrics:    []string{"revenue"},
				Sort:       []SortSpec{{Name: "revenue", Direction: "desc"}},
				Limit:      10,
			},
			must: []string{"ORDER BY revenue DESC", "LIMIT 10"},
		},

		// --- window metrics (wrapped queries) ---
		{
			name: "window running_total wraps query",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}, {Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"running_revenue"},
			},
			must: []string{
				"FROM (SELECT",
				"sum(amount) AS revenue",
				") base",
				"SUM(base.revenue) OVER (PARTITION BY base.category ORDER BY base.order_date ROWS UNBOUNDED PRECEDING) AS running_revenue",
			},
		},
		{
			name: "window lag uses configured offset",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}, {Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"prev_revenue"},
			},
			must: []string{"LAG(base.revenue, 1) OVER (PARTITION BY base.category ORDER BY base.order_date) AS prev_revenue"},
		},
		{
			name: "window lead uses configured offset and skips empty partition_by",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"next_revenue"},
			},
			must:    []string{"LEAD(base.revenue, 2) OVER (ORDER BY base.order_date) AS next_revenue"},
			mustNot: []string{"PARTITION BY"},
		},
		{
			name: "window rank",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"revenue_rank"},
			},
			must: []string{"RANK() OVER (ORDER BY base.order_date) AS revenue_rank"},
		},
		{
			name: "window percent_of_total has no order_by or partition",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}},
				Metrics:    []string{"revenue_share"},
			},
			must:    []string{"base.revenue / NULLIF(SUM(base.revenue) OVER (), 0) AS revenue_share"},
			mustNot: []string{"PARTITION BY", "ORDER BY base"},
		},
		{
			name: "derived metric over window metric",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}, {Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"revenue_growth"},
			},
			must: []string{
				"sum(amount) AS revenue",
				"LAG(base.revenue, 1) OVER",
				"AS revenue_growth",
			},
		},
		{
			name: "window query carries WHERE and segment into inner subquery",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}, {Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"running_revenue"},
				Filters:    []Filter{{Dimension: "country", Operator: "equals", Value: "US"}},
				Segments:   []string{"completed"},
			},
			must: []string{
				"WHERE country = 'US' AND status = 'completed'",
				"FROM (SELECT",
				"SUM(base.revenue) OVER",
			},
		},
		{
			name: "window query supports outer ORDER BY and LIMIT",
			query: Query{
				Dimensions: []DimensionRef{{Name: "category"}, {Name: "order_date", Granularity: "month"}},
				Metrics:    []string{"running_revenue"},
				Sort:       []SortSpec{{Name: "order_date", Direction: "asc"}},
				Limit:      5,
			},
			must: []string{") base ORDER BY base.order_date ASC, base.category ASC LIMIT 5"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sql, err := engine.GenerateSQL(&tc.query)
			if err != nil {
				t.Fatalf("GenerateSQL: %v\nquery: %+v", err, tc.query)
			}
			for _, want := range tc.must {
				expectContains(t, sql, want)
			}
			for _, unwanted := range tc.mustNot {
				expectNotContains(t, sql, unwanted)
			}
		})
	}
}

// --- query validation errors ---

func TestGenerateSQL_QueryErrors(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, richTestModel())

	cases := []struct {
		name  string
		query Query
		want  string
	}{
		{
			name:  "empty query",
			query: Query{},
			want:  "at least one dimension or metric",
		},
		{
			name:  "unknown metric",
			query: Query{Metrics: []string{"nonexistent"}},
			want:  "metric not found: nonexistent",
		},
		{
			name:  "unknown dimension",
			query: Query{Dimensions: []DimensionRef{{Name: "ghost"}}, Metrics: []string{"revenue"}},
			want:  "dimension not found: ghost",
		},
		{
			name: "unknown segment",
			query: Query{
				Metrics:  []string{"revenue"},
				Segments: []string{"never_defined"},
			},
			want: "segment not found: never_defined",
		},
		{
			name: "invalid granularity",
			query: Query{
				Dimensions: []DimensionRef{{Name: "order_date", Granularity: "fortnight"}},
				Metrics:    []string{"revenue"},
			},
			want: `invalid granularity "fortnight"`,
		},
		{
			name: "granularity on non-time dimension",
			query: Query{
				Dimensions: []DimensionRef{{Name: "country", Granularity: "month"}},
				Metrics:    []string{"revenue"},
			},
			want: "granularity on non-time dimension",
		},
		{
			name: "filter with unknown dimension",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "ghost", Operator: "equals", Value: "x"}},
			},
			want: "filter dimension not found",
		},
		{
			name: "filter with no dimension and no expression",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Operator: "equals", Value: "x"}},
			},
			want: "filter dimension is required",
		},
		{
			name: "sort references unknown field",
			query: Query{
				Metrics: []string{"revenue"},
				Sort:    []SortSpec{{Name: "ghost"}},
			},
			want: "sort field not found: ghost",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := engine.GenerateSQL(&tc.query)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %q", tc.want, err.Error())
			}
		})
	}
}

// --- model-level validation errors ---

// A filter can only go inside one aggregate call; anything else must be a
// derived metric over a filtered base metric.
func TestNewEngine_FilteredMetricMustBeOneAggregate(t *testing.T) {
	t.Parallel()

	for _, expr := range []string{
		"round(sum(x), 2)",
		"sum(x) - sum(y)",
		"x * 2",
		"sum(x) OVER ()",
		"count(*) FILTER (WHERE x > 0)",
		"string_agg(x, ', ')",
		"corr(x, y)",
		"array_agg(x ORDER BY y)",
		"array_agg(x IGNORE NULLS)",
		"count()",
		"sum(CASE WHEN r = '(' THEN x END",
	} {
		_, err := NewEngine(&Model{
			Name:    "m",
			Source:  Source{Table: "t"},
			Metrics: []Metric{{Name: "bad", Expression: expr, Filter: paidFilter}},
		})
		if err == nil || !strings.Contains(err.Error(), `metric "bad": a metric with filter must be one aggregate call with one argument`) {
			t.Errorf("%s: want single aggregate error, got %v", expr, err)
		}
	}
}

func TestNewEngine_ValidationErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		model Model
		want  string
	}{
		{
			name:  "empty model name",
			model: Model{Source: Source{Table: "t"}},
			want:  "model name is required",
		},
		{
			name:  "missing source table and query",
			model: Model{Name: "m"},
			want:  "source.table or source.query is required",
		},
		{
			name: "table and query cannot both be set",
			model: Model{
				Name:   "m",
				Source: Source{Table: "analytics.orders", Query: "select 1"},
			},
			want: "source.table and source.query cannot both be set",
		},
		{
			name: "note without id",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Notes:  []Note{{Dimensions: []NoteDimension{{Name: "region"}}}},
			},
			want: "note id is required",
		},
		{
			name: "note dimension without name",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Notes:  []Note{{ID: "rollout", Dimensions: []NoteDimension{{}}}},
			},
			want: "dimension name is required",
		},
		{
			name: "note without dimensions",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Notes:  []Note{{ID: "rollout"}},
			},
			want: "dimensions is required",
		},
		{
			name: "note boolean dimension with multiselect",
			model: Model{
				Name:       "m",
				Source:     Source{Table: "t"},
				Dimensions: []Dimension{{Name: "active", Type: "boolean"}},
				Notes:      []Note{{ID: "rollout", Dimensions: []NoteDimension{{Name: "active", Type: "boolean", Multiselect: true}}}},
			},
			want: `note "rollout": dimension "active": multiselect is not supported for type boolean`,
		},
		{
			name: "note date-range dimension with multiselect",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Notes:  []Note{{ID: "rollout", Dimensions: []NoteDimension{{Name: "region", Type: "date-range", Multiselect: true}}}},
			},
			want: `note "rollout": dimension "region": multiselect is not supported for type date-range`,
		},
		{
			name: "duplicate name across dim and metric",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "shared", Type: "string"},
				},
				Metrics: []Metric{
					{Name: "shared", Expression: "sum(x)"},
				},
			},
			want: "duplicate name: shared",
		},
		{
			name: "filter on derived metric",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Metrics: []Metric{
					{Name: "revenue", Expression: "sum(x)"},
					{Name: "bad", Expression: "round({revenue}, 2)", Filter: paidFilter},
				},
			},
			want: `metric "bad": filter is not supported on derived metrics`,
		},
		{
			name: "metric without expression",
			model: Model{
				Name:    "m",
				Source:  Source{Table: "t"},
				Metrics: []Metric{{Name: "bad"}},
			},
			want: "expression is required",
		},
		{
			name: "derived metric references unknown",
			model: Model{
				Name:    "m",
				Source:  Source{Table: "t"},
				Metrics: []Metric{{Name: "bad", Expression: "{ghost} + 1"}},
			},
			want: "references unknown metric {ghost}",
		},
		{
			name: "circular dependency",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Metrics: []Metric{
					{Name: "a", Expression: "{b}"},
					{Name: "b", Expression: "{a}"},
				},
			},
			want: "circular dependency",
		},
		{
			name: "segment without filter",
			model: Model{
				Name:     "m",
				Source:   Source{Table: "t"},
				Metrics:  []Metric{{Name: "n", Expression: "count(*)"}},
				Segments: []Segment{{Name: "s"}},
			},
			want: "filter is required",
		},
		{
			name: "window expression with extra arithmetic",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "order_date", Type: "time"},
				},
				Metrics: []Metric{
					{Name: "rev", Expression: "sum(amount)"},
					{
						Name:       "running",
						Expression: "{rev} * 2",
						Window:     &Window{Type: "running_total", OrderBy: "order_date"},
					},
				},
			},
			want: "expression must be exactly a single {ref}",
		},
		{
			name: "window unknown order_by",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "order_date", Type: "time"},
				},
				Metrics: []Metric{
					{Name: "rev", Expression: "sum(amount)"},
					{
						Name:       "running",
						Expression: "{rev}",
						Window:     &Window{Type: "running_total", OrderBy: "ghost"},
					},
				},
			},
			want: "order_by references unknown dimension",
		},
		{
			name: "window unknown partition_by",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "order_date", Type: "time"},
				},
				Metrics: []Metric{
					{Name: "rev", Expression: "sum(amount)"},
					{
						Name:       "running",
						Expression: "{rev}",
						Window:     &Window{Type: "running_total", OrderBy: "order_date", PartitionBy: []string{"ghost"}},
					},
				},
			},
			want: "partition_by references unknown dimension",
		},
		{
			name: "window unknown type",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "order_date", Type: "time"},
				},
				Metrics: []Metric{
					{Name: "rev", Expression: "sum(amount)"},
					{
						Name:       "running",
						Expression: "{rev}",
						Window:     &Window{Type: "fancy", OrderBy: "order_date"},
					},
				},
			},
			want: "unknown window.type",
		},
		{
			name: "window over mixed-aggregation chain",
			model: Model{
				Name:   "m",
				Source: Source{Table: "t"},
				Dimensions: []Dimension{
					{Name: "order_date", Type: "time"},
				},
				Metrics: []Metric{
					{Name: "order_count", Expression: "count(distinct order_id)"},
					{Name: "raw_aov", Expression: "sum(amount) / {order_count}"},
					{
						Name:       "running_aov",
						Expression: "{raw_aov}",
						Window:     &Window{Type: "running_total", OrderBy: "order_date"},
					},
				},
			},
			want: "mixes {refs} with raw aggregation",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewEngine(&tc.model)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %q", tc.want, err.Error())
			}
		})
	}
}

// --- focused regression tests ---

func TestFormatValue_EscapesSingleQuotes(t *testing.T) {
	t.Parallel()

	m := &Model{
		Name:       "t",
		Source:     Source{Table: "t"},
		Dimensions: []Dimension{{Name: "name", Type: "string"}},
		Metrics:    []Metric{{Name: "n", Expression: "count(*)"}},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"n"},
		Filters: []Filter{
			{Dimension: "name", Operator: "equals", Value: "O'Brien"},
			{Dimension: "name", Operator: "in", Value: []string{"a'b", "c"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "name = 'O''Brien'")
	expectContains(t, sql, "name IN ('a''b', 'c')")
}

func TestFormatValue_BoolRendersAsKeyword(t *testing.T) {
	t.Parallel()

	m := &Model{
		Name:       "t",
		Source:     Source{Table: "t"},
		Dimensions: []Dimension{{Name: "active", Type: "boolean"}},
		Metrics:    []Metric{{Name: "n", Expression: "count(*)"}},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"n"},
		Filters: []Filter{{Dimension: "active", Operator: "equals", Value: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "active = TRUE")
}

func TestFilterOnCalculatedDimension(t *testing.T) {
	t.Parallel()

	m := &Model{
		Name:       "t",
		Source:     Source{Table: "orders"},
		Dimensions: []Dimension{{Name: "is_first_order", Type: "boolean", Expression: "customer_order_number = 1"}},
		Metrics:    []Metric{{Name: "n", Expression: "count(*)"}},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"n"},
		Filters: []Filter{{Dimension: "is_first_order", Operator: "equals", Value: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "WHERE (customer_order_number = 1) = TRUE")

	// Null checks must apply to the whole expression, not bind inside it.
	m.Dimensions = append(m.Dimensions, Dimension{Name: "inactive", Type: "boolean", Expression: "NOT active"})
	engine = minimalEngine(t, m)
	for _, tc := range []struct {
		filter Filter
		want   string
	}{
		{Filter{Dimension: "inactive", Operator: "in", Value: []interface{}{nil}}, "WHERE (NOT active) IS NULL"},
		{Filter{Dimension: "inactive", Operator: "not_equals", Value: true}, "WHERE ((NOT active) != TRUE OR (NOT active) IS NULL)"},
		{Filter{Dimension: "inactive", Operator: "is_null"}, "WHERE (NOT active) IS NULL"},
	} {
		sql, err := engine.GenerateSQL(&Query{Metrics: []string{"n"}, Filters: []Filter{tc.filter}})
		if err != nil {
			t.Fatal(err)
		}
		expectContains(t, sql, tc.want)
	}
}

func TestJinjaTemplateDelimitersPassThrough(t *testing.T) {
	t.Parallel()

	// The mask/unmask trick must not eat Jinja {{ ... }} placeholders that
	// dashboards splice into raw filter expressions before SQL generation.
	m := &Model{
		Name:       "t",
		Source:     Source{Table: "orders"},
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
		Metrics:    []Metric{{Name: "n", Expression: "count(*)"}},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"n"},
		Filters: []Filter{{Expression: "country = '{{ filters.country }}'"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "WHERE country = '{{ filters.country }}'")
}

func TestFilterMetricFilterCannotReferenceAggregatesInWrappedQuery(t *testing.T) {
	t.Parallel()

	// A base metric whose own filter contains an aggregate must be rejected
	// in the wrapped (window) path, since the inner subquery cannot evaluate
	// aggregates inside a per-row CASE WHEN.
	m := &Model{
		Name:   "m",
		Source: Source{Table: "t"},
		Dimensions: []Dimension{
			{Name: "order_date", Type: "time"},
		},
		Metrics: []Metric{
			{Name: "rev", Expression: "sum(amount)"},
			// pathological: filter references another metric (aggregate)
			{Name: "weird", Expression: "sum(amount)", Filter: "{rev} > 100"},
			{
				Name:       "running_weird",
				Expression: "{weird}",
				Window:     &Window{Type: "running_total", OrderBy: "order_date"},
			},
		},
	}
	engine, err := NewEngine(m)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	_, err = engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "order_date"}},
		Metrics:    []string{"running_weird"},
	})
	if err == nil {
		t.Fatal("expected error: metric filter referencing aggregate in wrapped query")
	}
	if !strings.Contains(err.Error(), "cannot reference aggregates") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWindowMetricAddsRequiredDimensionsToInnerQuery(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, richTestModel())
	sql, err := engine.GenerateSQL(&Query{Metrics: []string{"running_revenue"}})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "category AS category")
	expectContains(t, sql, "order_date AS order_date")
	expectContains(t, sql, "GROUP BY 1, 2")
	expectContains(t, sql, "SUM(base.revenue) OVER (PARTITION BY base.category ORDER BY base.order_date ROWS UNBOUNDED PRECEDING)")
}

func TestWindowMetricCanReferenceDerivedMetric(t *testing.T) {
	t.Parallel()

	m := &Model{
		Name:   "m",
		Source: Source{Table: "orders"},
		Dimensions: []Dimension{
			{Name: "order_date", Type: "time"},
		},
		Metrics: []Metric{
			{Name: "revenue", Expression: "sum(amount)"},
			{Name: "cost", Expression: "sum(cogs)"},
			{Name: "profit", Expression: "{revenue} - {cost}"},
			{
				Name:       "running_profit",
				Expression: "{profit}",
				Window:     &Window{Type: "running_total", OrderBy: "order_date"},
			},
		},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{Metrics: []string{"running_profit"}})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "sum(amount) - sum(cogs) AS profit")
	expectContains(t, sql, "SUM(base.profit) OVER (ORDER BY base.order_date ROWS UNBOUNDED PRECEDING) AS running_profit")
}

func TestDerivedMetricOverWindowMetricCollectsWindowInputs(t *testing.T) {
	t.Parallel()

	m := &Model{
		Name:   "m",
		Source: Source{Table: "orders"},
		Dimensions: []Dimension{
			{Name: "order_date", Type: "time"},
		},
		Metrics: []Metric{
			{Name: "revenue", Expression: "sum(amount)"},
			{
				Name:       "running_revenue",
				Expression: "{revenue}",
				Window:     &Window{Type: "running_total", OrderBy: "order_date"},
			},
			{Name: "running_revenue_ratio", Expression: "{running_revenue} / 10"},
		},
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{Metrics: []string{"running_revenue_ratio"}})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "sum(amount) AS revenue")
	expectContains(t, sql, "SUM(base.revenue) OVER (ORDER BY base.order_date ROWS UNBOUNDED PRECEDING) / 10 AS running_revenue_ratio")
}

func TestPercentOfTotalUsesPartitionBy(t *testing.T) {
	t.Parallel()

	m := richTestModel()
	for i := range m.Metrics {
		if m.Metrics[i].Name == "revenue_share" {
			m.Metrics[i].Window.PartitionBy = []string{"category"}
			break
		}
	}
	engine := minimalEngine(t, m)
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "category"}},
		Metrics:    []string{"revenue_share"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "base.revenue / NULLIF(SUM(base.revenue) OVER (PARTITION BY base.category), 0) AS revenue_share")
}

func TestStructuredFilterValidationRejectsInvalidOperatorAndValue(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, richTestModel())
	cases := []struct {
		name  string
		query Query
		want  string
	}{
		{
			name: "unknown operator",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "equal", Value: "US"}},
			},
			want: `invalid filter operator "equal"`,
		},
		{
			name: "malformed between",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "order_date", Operator: "between", Value: []interface{}{"2025-01-01"}}},
			},
			want: "invalid between filter value",
		},
		{
			name: "null scalar value",
			query: Query{
				Metrics: []string{"revenue"},
				Filters: []Filter{{Dimension: "country", Operator: "not_equals", Value: nil}},
			},
			want: "use is_null or is_not_null",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := engine.GenerateSQL(&tc.query)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %q", tc.want, err.Error())
			}
		})
	}
}

func TestEngine_ValidateNote(t *testing.T) {
	t.Parallel()

	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}, {Name: "region", Type: "string"}, {Name: "created_at", Type: "time"}},
	}
	stores := &Model{
		Name:       "stores",
		Source:     Source{Table: "stores"},
		PrimaryKey: "store_id",
		Dimensions: []Dimension{{Name: "region", Type: "string"}},
	}

	tests := []struct {
		name     string
		joins    []Join
		note     string
		extra    string
		want     string
		noteType string
	}{
		{name: "local dimension", note: "status"},
		{name: "date range on local time", note: "created_at", noteType: "date-range"},
		{
			name: "date range on joined time", note: "customers.created_at", noteType: "date-range",
			joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
		},
		{name: "date range rejects string", note: "status", noteType: "date-range", want: `note "context": dimension "status": date-range requires a time dimension`},
		{name: "date range rejects number", note: "amount", noteType: "date-range", want: `note "context": dimension "amount": date-range requires a time dimension`},
		{name: "date range rejects boolean", note: "active", noteType: "date-range", want: `note "context": dimension "active": date-range requires a time dimension`},
		{
			name:  "qualified joined dimension",
			joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
			note:  "customers.country",
		},
		{
			name:  "unqualified joined dimension",
			joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
			note:  "region",
		},
		{name: "unknown dimension", note: "country", want: `note "context": dimension not found: country`},
		{
			name:  "unknown joined dimension",
			joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
			note:  "customers.segment",
			want:  `note "context": dimension not found: customers.segment`,
		},
		{
			name: "ambiguous joined dimension",
			joins: []Join{
				{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
				{Name: "stores", Relationship: "many_to_one", ForeignKey: "store_id"},
			},
			note: "region",
			want: `note "context": ambiguous dimension "region"; use join_name.dimension`,
		},
		{
			name:  "same joined dimension under two names",
			joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
			note:  "region",
			extra: "customers.region",
			want:  `note "context": duplicate dimension "customers.region"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			noteType := test.noteType
			if noteType == "" {
				noteType = "select"
			}
			orders := &Model{
				Name:       "orders",
				Source:     Source{Table: "orders"},
				Joins:      test.joins,
				Dimensions: []Dimension{{Name: "status", Type: "string"}, {Name: "created_at", Type: "time"}, {Name: "amount", Type: "number"}, {Name: "active", Type: "boolean"}},
				Notes:      []Note{{ID: "context", Dimensions: []NoteDimension{{Name: test.note, Type: noteType}}}},
			}
			if test.extra != "" {
				orders.Notes[0].Dimensions = append(orders.Notes[0].Dimensions, NoteDimension{Name: test.extra, Type: "select"})
			}
			engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers, "stores": stores})
			if err != nil {
				t.Fatal(err)
			}

			err = engine.ValidateNote("context")
			if test.want == "" {
				if err != nil {
					t.Fatalf("expected note to resolve, got %v", err)
				}
				return
			}
			if err == nil || err.Error() != test.want {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestEngine_ValidateNoteOnlyChecksRequestedNote(t *testing.T) {
	t.Parallel()

	engine, err := NewEngine(&Model{
		Name:       "orders",
		Source:     Source{Table: "orders"},
		Dimensions: []Dimension{{Name: "status", Type: "string"}},
		Notes: []Note{
			{ID: "valid", Dimensions: []NoteDimension{{Name: "status", Type: "select"}}},
			{ID: "broken", Dimensions: []NoteDimension{{Name: "missing", Type: "select"}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := engine.ValidateNote("valid"); err != nil {
		t.Fatalf("expected valid note to resolve, got %v", err)
	}
	if err := engine.ValidateNote("broken"); err == nil || err.Error() != `note "broken": dimension not found: missing` {
		t.Fatalf("expected broken note error, got %v", err)
	}
	if err := engine.ValidateNote("ghost"); err == nil || err.Error() != "note not found: ghost" {
		t.Fatalf("expected unknown note error, got %v", err)
	}
}

func TestEngine_ValidateNoteAllowsSameJoinNameToDifferentModels(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "owner", Model: "users", Relationship: "many_to_one", ForeignKey: "owner_id"},
			{Name: "stores", Relationship: "many_to_one", ForeignKey: "store_id"},
		},
		Notes: []Note{{ID: "context", Dimensions: []NoteDimension{
			{Name: "users.name", Type: "select"},
			{Name: "employees.name", Type: "select"},
		}}},
	}
	stores := &Model{
		Name:       "stores",
		Source:     Source{Table: "stores"},
		PrimaryKey: "store_id",
		Joins:      []Join{{Name: "owner", Model: "employees", Relationship: "many_to_one", ForeignKey: "owner_id"}},
	}
	users := &Model{Name: "users", Source: Source{Table: "users"}, PrimaryKey: "owner_id", Dimensions: []Dimension{{Name: "name", Type: "string"}}}
	employees := &Model{Name: "employees", Source: Source{Table: "employees"}, PrimaryKey: "owner_id", Dimensions: []Dimension{{Name: "name", Type: "string"}}}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "stores": stores, "users": users, "employees": employees})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.ValidateNote("context"); err != nil {
		t.Fatalf("expected distinct joined dimensions to resolve, got %v", err)
	}
}

func TestJoinGraphJoinsReachableDimension(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{
		"orders":    orders,
		"customers": customers,
	})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "customers.country"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "SELECT customers.country AS customers_country, sum(base.order_total) AS revenue")
	expectContains(t, sql, "FROM (SELECT * FROM orders) base")
	expectContains(t, sql, "LEFT JOIN (SELECT * FROM customers) customers ON base.customer_id = customers.customer_id")
	expectContains(t, sql, "GROUP BY 1")
}

func TestJoinGraphKeepsDatePartsBare(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins:  []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
		Dimensions: []Dimension{{Name: "created_at", Type: "time", Granularities: map[string]string{
			"day":  "timestamp_trunc(created_at, DAY)",
			"week": "date_trunc(created_at, WEEK(MONDAY))",
		}}, {Name: "dow", Type: "number", Expression: "extract(DOW FROM created_at)"}, {Name: "day", Type: "number"}},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "region", Type: "string"}},
	}
	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{
			{Name: "created_at", Granularity: "day"}, {Name: "created_at", Granularity: "week"}, {Name: "dow"}, {Name: "day"},
		},
		Metrics: []string{"revenue"},
		Filters: []Filter{{Expression: "{customers.region} = 'EU'"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "timestamp_trunc(base.created_at, DAY)")
	expectContains(t, sql, "date_trunc(base.created_at, WEEK(MONDAY))")
	expectContains(t, sql, "extract(DOW FROM base.created_at)")
	expectContains(t, sql, "base.day AS day")
}

func TestJoinGraphRejectsMissingTargetKeyAndPrimaryKey(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	_, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err == nil {
		t.Fatal("expected missing join target key to fail")
	}
	want := `model "orders": join "customers" requires target_key or primary_key on target model "customers"`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("expected error containing %q, got %q", want, err.Error())
	}
}

func TestJoinGraphAllowsUnqualifiedDimensionWhenUnambiguous(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "country"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "customers.country AS country")
	expectContains(t, sql, "SELECT customers.country AS country, sum(base.order_total) AS revenue")
}

func TestJoinGraphRejectsFanoutPath(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "order_items", Relationship: "one_to_many", ForeignKey: "order_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	orderItems := &Model{
		Name:       "order_items",
		Source:     Source{Table: "order_items"},
		Dimensions: []Dimension{{Name: "product_id", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "order_items": orderItems})
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "order_items.product_id"}},
		Metrics:    []string{"revenue"},
	})
	if err == nil {
		t.Fatal("expected unsafe fanout path to fail")
	}
	if !strings.Contains(err.Error(), "join not found or unsafe: order_items") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestJoinGraphSupportsRemoteStructuredFilter(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"revenue"},
		Filters: []Filter{{
			Dimension: "customers.country",
			Operator:  "equals",
			Value:     "US",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "LEFT JOIN (SELECT * FROM customers) customers ON base.customer_id = customers.customer_id")
	expectContains(t, sql, "WHERE customers.country = 'US'")
}

func TestJoinGraphSupportsMultiHopSafePath(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Joins: []Join{
			{Name: "countries", Relationship: "many_to_one", ForeignKey: "country_id"},
		},
	}
	countries := &Model{
		Name:       "countries",
		Source:     Source{Table: "countries"},
		PrimaryKey: "country_id",
		Dimensions: []Dimension{{Name: "region", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{
		"orders":    orders,
		"customers": customers,
		"countries": countries,
	})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "countries.region"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "LEFT JOIN (SELECT * FROM customers) customers ON base.customer_id = customers.customer_id")
	expectContains(t, sql, "LEFT JOIN (SELECT * FROM countries) countries ON customers.country_id = countries.country_id")
	expectContains(t, sql, "countries.region AS countries_region")
}

func TestJoinGraphUsesTargetModelPrimaryKey(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "buyer_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "customers.country"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "ON base.buyer_id = customers.id")
}

func TestJoinGraphSupportsTargetKeyOverride(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "buyer_email", TargetKey: "email"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "customers.country"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "ON base.buyer_email = customers.email")
}

func TestJoinGraphSupportsSQLOverride(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{
				Name:         "customer_tiers",
				Relationship: "many_to_one",
				SQL:          "{orders}.customer_id = {customer_tiers}.customer_id AND {orders}.order_date BETWEEN {customer_tiers}.valid_from AND {customer_tiers}.valid_to",
			},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	customerTiers := &Model{
		Name:       "customer_tiers",
		Source:     Source{Table: "customer_tiers"},
		Dimensions: []Dimension{{Name: "tier", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customer_tiers": customerTiers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "customer_tiers.tier"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "ON base.customer_id = customer_tiers.customer_id AND base.order_date BETWEEN customer_tiers.valid_from AND customer_tiers.valid_to")
}

func TestJoinGraphUsesRequestedAliasWhenMultipleJoinsTargetSameModel(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "billing_country", Model: "countries", Relationship: "many_to_one", ForeignKey: "billing_country_id"},
			{Name: "shipping_country", Model: "countries", Relationship: "many_to_one", ForeignKey: "shipping_country_id"},
		},
		Metrics: []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
	}
	countries := &Model{
		Name:       "countries",
		Source:     Source{Table: "countries"},
		PrimaryKey: "id",
		Dimensions: []Dimension{{Name: "region", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "countries": countries})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "shipping_country.region"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "shipping_country.region AS shipping_country_region")
	expectContains(t, sql, "LEFT JOIN (SELECT * FROM countries) shipping_country ON base.shipping_country_id = shipping_country.id")
	expectNotContains(t, sql, "billing_country")
}

func TestJoinGraphQualifiesRootFieldsWhenJoined(t *testing.T) {
	t.Parallel()

	orders := &Model{
		Name:   "orders",
		Source: Source{Table: "orders"},
		Joins: []Join{
			{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"},
		},
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
		Metrics:    []Metric{{Name: "revenue", Expression: "sum(order_total)"}},
		Segments:   []Segment{{Name: "completed", Filter: "status = 'completed'"}},
	}
	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "segment", Type: "string"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "country"}, {Name: "customers.segment"}},
		Metrics:    []string{"revenue"},
		Filters:    []Filter{{Dimension: "country", Operator: "equals", Value: "US"}},
		Segments:   []string{"completed"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "SELECT base.country AS country, customers.segment AS customers_segment, sum(base.order_total) AS revenue")
	expectContains(t, sql, "WHERE base.country = 'US' AND base.status = 'completed'")
	expectContains(t, sql, "GROUP BY 1, 2")
	for _, dialect := range []string{"bigquery", "google_cloud_platform"} {
		engine.Dialect = dialect
		for _, tc := range [][2]string{{`a"b`, `"a\"b"`}, {`a"b {country}`, `"a\"b {country}"`}} {
			sql, err := engine.GenerateSQL(&Query{
				Dimensions: []DimensionRef{{Name: "country"}, {Name: "customers.segment"}},
				Filters:    []Filter{{Dimension: "country", Operator: "equals", Value: tc[0]}},
			})
			if err != nil {
				t.Fatal(err)
			}
			expectContains(t, sql, "WHERE base.country = "+tc[1])
		}
	}
}

func TestWindowSortOnlyDimensionIsAvailableInOuterOrder(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, richTestModel())
	sql, err := engine.GenerateSQL(&Query{
		Metrics: []string{"running_revenue"},
		Sort:    []SortSpec{{Name: "country", Direction: "asc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "country AS country")
	expectContains(t, sql, "SUM(base.revenue) OVER")
	expectContains(t, sql, "ORDER BY base.country ASC")
}

func TestRichFixtureSmoke(t *testing.T) {
	t.Parallel()

	// End-to-end smoke against the YAML fixture, mirroring the earlier
	// hand-rolled assertions.
	model, err := LoadFile("testdata/project/semantic/sales.yml")
	if err != nil {
		t.Fatal(err)
	}
	engine := minimalEngine(t, model)
	sql, err := engine.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "order_date", Granularity: "month"}},
		Metrics:    []string{"avg_order_value"},
		Filters:    []Filter{{Dimension: "country", Operator: "equals", Value: "US"}},
		Segments:   []string{"completed"},
		Sort:       []SortSpec{{Name: "order_date", Direction: "asc"}},
		Limit:      12,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"date_trunc('month', order_date) AS order_date",
		"sum(amount) / NULLIF(count(distinct order_id), 0) AS avg_order_value",
		"FROM analytics.orders",
		"WHERE country = 'US' AND status = 'completed'",
		"GROUP BY 1",
		"ORDER BY order_date ASC",
		"LIMIT 12",
	} {
		expectContains(t, sql, want)
	}
}

func TestGenerateSQLWithColumns_JoinedDimensionAlias(t *testing.T) {
	t.Parallel()

	customers := &Model{
		Name:       "customers",
		Source:     Source{Table: "public.customers"},
		PrimaryKey: "customer_id",
		Dimensions: []Dimension{{Name: "country", Type: "string"}},
	}
	orders := &Model{
		Name:       "orders",
		Source:     Source{Table: "public.orders"},
		PrimaryKey: "order_id",
		Joins:      []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
		Metrics:    []Metric{{Name: "revenue", Expression: "sum(amount)"}},
	}

	engine, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}

	sql, cols, err := engine.GenerateSQLWithColumns(&Query{
		Dimensions: []DimensionRef{{Name: "customers.country"}},
		Metrics:    []string{"revenue"},
	})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if !strings.Contains(sql, "AS customers_country") {
		t.Fatalf("expected sanitized alias in SQL, got: %s", sql)
	}

	want := []QueryColumn{
		{Name: "customers_country", Field: "customers.country"},
		{Name: "revenue", Field: "revenue"},
	}
	if len(cols) != len(want) {
		t.Fatalf("expected %d columns, got %d: %+v", len(want), len(cols), cols)
	}
	for i, c := range want {
		if cols[i] != c {
			t.Fatalf("column %d = %+v, want %+v", i, cols[i], c)
		}
	}
}

func TestBigQueryFilterLiterals(t *testing.T) {
	t.Parallel()
	e := minimalEngine(t, richTestModel())
	values := []string{"Summer's End", "Kids' Toys", "x\\'); SELECT 1 --", "line\nend", `x") OR 1=1 --`}
	for _, dialect := range []string{"bigquery", "google_cloud_platform"} {
		e.Dialect = dialect
		for _, operator := range []string{"in", "not_in"} {
			for _, value := range []any{values, []any{values[0], values[1], values[2], values[3], values[4]}} {
				sql, err := e.GenerateSQL(&Query{Dimensions: []DimensionRef{{Name: "country"}}, Filters: []Filter{{Dimension: "country", Operator: operator, Value: value}}})
				if err != nil {
					t.Fatal(err)
				}
				want := `IN ("Summer's End", "Kids' Toys", "x\\'); SELECT 1 --", "line\nend", "x\") OR 1=1 --")`
				if operator == "not_in" {
					want = "NOT " + want
				}
				expectContains(t, sql, want)
			}
		}
	}
}

func TestGenerateGrandTotalSQL(t *testing.T) {
	t.Parallel()

	model := richTestModel()
	model.Segments = append(model.Segments, Segment{Name: "small", Filter: "{revenue} < 1000"})
	e := minimalEngine(t, model)
	q := &Query{
		Dimensions: []DimensionRef{{Name: "country"}, {Name: "order_date", Granularity: "month"}},
		Metrics:    []string{"revenue", "order_count", "row_count", "avg_order_value", "completed_revenue", "completion_rate"},
		Filters:    []Filter{{Dimension: "status", Operator: "equals", Value: "completed"}, {Expression: "{revenue} < 1000"}, {Expression: "COUNT(*) > 1"}},
		Segments:   []string{"us", "small"}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}, Limit: 1,
	}
	before, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	after, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("mutated the detail query")
	}
	detail, err := e.GenerateSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, detail, "HAVING")
	expectContains(t, detail, "ORDER BY revenue DESC, 1 ASC, 2 ASC LIMIT 1")
	total, shown := splitShownGrandTotal(t, sql)
	expectContains(t, shown, "FROM ("+detail+") __grand_total_detail")
	expectContains(t, total, "__grand_total_shown_1 = (date_trunc('month', order_date))")
	for _, want := range []string{"sum(amount) AS revenue", "count(distinct order_id)", "count(*)", "AS avg_order_value", "CASE WHEN status = 'completed'", "WHERE status = 'completed' AND country = 'US'"} {
		expectContains(t, total, want)
	}
	for _, unwanted := range []string{"GROUP BY", "HAVING", "ORDER BY", "LIMIT", "< 1000", "> 1"} {
		expectNotContains(t, total, unwanted)
	}
}

// splitShownGrandTotal splits a grand-total query into its outer query and its
// shown-rows subquery.
func splitShownGrandTotal(t *testing.T, sql string) (total, shown string) {
	t.Helper()
	start := strings.Index(sql, " INNER JOIN (")
	end := strings.Index(sql, " __grand_total_shown ON ")
	if start < 0 || end < start {
		t.Fatalf("expected totals restricted to shown rows\nSQL: %s", sql)
	}
	return sql[:start] + sql[end:], sql[start:end]
}

func TestGenerateGrandTotalSQLJoinsShownRowsOnlyWhenRowsCanBeHidden(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	for _, q := range []*Query{
		{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"revenue"}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}},
		{Metrics: []string{"revenue"}, Limit: 5},
	} {
		sql, err := e.GenerateGrandTotalSQL(q)
		if err != nil {
			t.Fatal(err)
		}
		expectNotContains(t, sql, "JOIN")
	}
	sql, err := e.GenerateGrandTotalSQL(&Query{Metrics: []string{"revenue"}, Filters: []Filter{{Expression: "{revenue} > 10"}}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}})
	if err != nil {
		t.Fatal(err)
	}
	total, shown := splitShownGrandTotal(t, sql)
	expectContains(t, shown, "HAVING sum(amount) > 10")
	expectNotContains(t, shown, "ORDER BY")
	expectContains(t, total, "__grand_total_shown ON 1 = 1")
}

func TestGenerateGrandTotalSQLParenthesizesDimensionExpressions(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, &Model{Name: "orders", Source: Source{Table: "orders"}, Dimensions: []Dimension{{Name: "is_first", Type: "boolean", Expression: "order_number = 1"}}, Metrics: []Metric{{Name: "revenue", Expression: "sum(amount)"}}})
	sql, err := e.GenerateGrandTotalSQL(&Query{Dimensions: []DimensionRef{{Name: "is_first"}}, Metrics: []string{"revenue"}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "(__grand_total_shown.__grand_total_shown_0 = (order_number = 1) OR (__grand_total_shown.__grand_total_shown_0 IS NULL AND (order_number = 1) IS NULL))")
}

func TestGenerateGrandTotalSQLRepeatedRefs(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	sort := []SortSpec{{Name: "revenue", Direction: "desc"}}
	// Identical refs collapse to one key column, adjacent or not, and to one shown column.
	sql, err := e.GenerateGrandTotalSQL(&Query{Dimensions: []DimensionRef{{Name: "country"}, {Name: "category"}, {Name: "country"}}, Metrics: []string{"revenue", "revenue"}, Sort: sort, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	_, shown := splitShownGrandTotal(t, sql)
	expectContains(t, shown, "SELECT DISTINCT country AS __grand_total_shown_0, category AS __grand_total_shown_1 FROM (")
	if n := strings.Count(shown, "AS revenue"); n != 1 {
		t.Errorf("shown rows repeat revenue %d times: %s", n, shown)
	}
	// A repeated metric is computed once and projected twice.
	sql, err = e.GenerateGrandTotalSQL(&Query{Metrics: []string{"revenue", "revenue"}})
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "SELECT revenue, revenue FROM (SELECT sum(amount) AS revenue, COUNT(*) AS __grand_total_row_count FROM")
	// Two grains share the column order_date, so ties break by position and
	// the totals are blank.
	q := &Query{Dimensions: []DimensionRef{{Name: "order_date", Granularity: "year"}, {Name: "order_date", Granularity: "month"}}, Metrics: []string{"revenue", "order_count"}, Sort: sort, Limit: 2}
	detail, err := e.GenerateSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, detail, "ORDER BY revenue DESC, 1 ASC, 2 ASC LIMIT 2")
	sql, err = e.GenerateGrandTotalSQL(q)
	if err != nil || sql != "SELECT NULL AS revenue, NULL AS order_count" {
		t.Fatalf("expected blank totals, got %q, %v", sql, err)
	}
}

func TestGenerateGrandTotalSQLKeysWindowQueriesByInnerDimensions(t *testing.T) {
	t.Parallel()

	// running_revenue partitions by category and orders by order_date.
	e := minimalEngine(t, richTestModel())
	q := &Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"revenue", "running_revenue"}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}, Limit: 2}
	sql, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	total, shown := splitShownGrandTotal(t, sql)
	expectContains(t, shown, "SELECT DISTINCT country AS __grand_total_shown_0, category AS __grand_total_shown_1, order_date AS __grand_total_shown_2 FROM (")
	expectContains(t, shown, "LIMIT 2")
	for _, want := range []string{"__grand_total_shown_0 = (country)", "__grand_total_shown_1 = (category)", "__grand_total_shown_2 = (order_date)", "SUM(NULLIF(0, 0)) AS running_revenue"} {
		expectContains(t, total, want)
	}
	expectNotContains(t, total, "OVER")
}

func TestGenerateGrandTotalSQLRejectsUnsupportedQueries(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	for _, q := range []*Query{
		{Dimensions: []DimensionRef{{Name: "country"}}},
		{Metrics: []string{"missing"}},
		{Metrics: []string{"revenue"}, Segments: []string{"missing"}},
		{Metrics: []string{"revenue"}, Filters: []Filter{{Expression: "{missing} = 1"}}},
	} {
		if _, err := e.GenerateGrandTotalSQL(q); err == nil {
			t.Fatalf("accepted unsupported query: %+v", q)
		}
	}
}

func TestGenerateGrandTotalSQLMovesHavingToShownRows(t *testing.T) {
	t.Parallel()

	customers := &Model{Name: "customers", Source: Source{Table: "customers"}, PrimaryKey: "id", Dimensions: []Dimension{{Name: "country", Type: "string"}}}
	orders := &Model{Name: "orders", Source: Source{Table: "orders"}, PrimaryKey: "id", Joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}}, Metrics: []Metric{{Name: "revenue", Expression: "sum(amount)"}}}
	e, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	q := &Query{Dimensions: []DimensionRef{{Name: "customers.country"}}, Metrics: []string{"revenue"}, Filters: []Filter{{Expression: "{customers.country} = 'CA' AND {revenue} < 1000"}}}
	sql, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	total, _ := splitShownGrandTotal(t, sql)
	expectNotContains(t, total, "HAVING")
	expectNotContains(t, total, "WHERE")
	expectContains(t, total, "__grand_total_shown_0 = (customers.country)")
	q.Filters = []Filter{{Dimension: "customers.country", Operator: "equals", Value: "CA"}}
	sql, err = e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "JOIN")
	expectContains(t, sql, "country = 'CA'")
}

func TestGenerateGrandTotalSQLWindowColumnsAreNull(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	for _, metrics := range [][]string{
		{"revenue", "running_revenue", "revenue_growth"},
		{"running_revenue", "revenue_rank", "revenue_share", "revenue_growth"},
	} {
		q := &Query{Dimensions: []DimensionRef{{Name: "order_date"}, {Name: "category"}}, Metrics: metrics}
		sql, err := e.GenerateGrandTotalSQL(q)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range metrics {
			if name == "revenue" {
				expectContains(t, sql, "sum(amount) AS revenue")
			} else {
				expectContains(t, sql, "SUM(NULLIF(0, 0)) AS "+name)
			}
		}
		expectNotContains(t, sql, "OVER")
		expectNotContains(t, sql, "GROUP BY")
		detail, err := e.GenerateSQL(q)
		if err != nil {
			t.Fatal(err)
		}
		expectContains(t, detail, "OVER")
	}
}

func TestGenerateGrandTotalSQLMetricFilterJoins(t *testing.T) {
	t.Parallel()

	customers := &Model{Name: "customers", Source: Source{Table: "customers"}, PrimaryKey: "id", Dimensions: []Dimension{{Name: "country", Type: "string"}}}
	orders := &Model{Name: "orders", Source: Source{Table: "orders"}, PrimaryKey: "id", Joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}}, Metrics: []Metric{
		{Name: "revenue", Expression: "sum(amount)"},
		{Name: "us_revenue", Expression: "sum(amount)", Filter: "{customers.country} = 'US'"},
		{Name: "half_us_revenue", Expression: "{us_revenue} / 2"},
	}}
	e, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	for _, metrics := range [][]string{{"revenue", "us_revenue"}, {"half_us_revenue"}} {
		sql, err := e.GenerateGrandTotalSQL(&Query{Dimensions: []DimensionRef{{Name: "customers.country"}}, Metrics: metrics})
		if err != nil {
			t.Fatal(err)
		}
		expectContains(t, sql, "LEFT JOIN")
		expectContains(t, sql, "sum(CASE WHEN customers.country = 'US' THEN base.amount ELSE NULL END)")
		expectNotContains(t, sql, "sum(amount)")
		expectNotContains(t, sql, "GROUP BY")
	}
}

func TestGenerateGrandTotalSQLConstantMetrics(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, &Model{Name: "orders", Source: Source{Table: "orders"}, Metrics: []Metric{
		{Name: "target", Expression: "100"},
		{Name: "label", Expression: "'Target'"},
		{Name: "__grand_total_row_count", Expression: "200"},
	}})
	q := &Query{Metrics: []string{"target", "label"}}
	sql, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sql, "SELECT target, label FROM (") {
		t.Fatal("helper metric must not appear in the result: " + sql)
	}
	expectContains(t, sql, "100 AS target, 'Target' AS label, COUNT(*) AS __grand_total_row_count_")
	if len(q.Metrics) != 2 || len(e.metrics) != 3 {
		t.Fatal("mutated the query or engine")
	}
}

func TestGenerateGrandTotalSQLHelperDoesNotHideJoinedDimension(t *testing.T) {
	t.Parallel()
	customers := &Model{Name: "customers", Source: Source{Table: "customers"}, PrimaryKey: "id", Dimensions: []Dimension{
		{Name: "country", Type: "string"},
		{Name: "__grand_total_row_count", Type: "string", Expression: "country"},
	}}
	orders := &Model{Name: "orders", Source: Source{Table: "orders"}, Joins: []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}}, Metrics: []Metric{{Name: "revenue", Expression: "sum(amount)"}}}
	e, err := NewEngineWithModels(orders, map[string]*Model{"customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	q := &Query{Dimensions: []DimensionRef{{Name: "customers.country"}}, Metrics: []string{"revenue"}, Filters: []Filter{{Expression: "{__grand_total_row_count} = 'US'"}}}
	sql, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "LEFT JOIN")
	expectContains(t, sql, "WHERE customers.country = 'US'")
	expectContains(t, sql, "COUNT(*) AS __grand_total_row_count_")
}

// Quoted text and comments are never SQL: viewer values rendered into
// literals stay inside them, and SQL after them still expands.
func TestQuotedTextIsNeverSQL(t *testing.T) {
	t.Parallel()

	cases := []struct {
		dialect, expr, filter, where string
		want                         []string
	}{
		{
			"", "count(CASE WHEN note = '{rev}' THEN 1 END)", "", "note <> '{rev}'",
			[]string{"count(CASE WHEN note = '{rev}' THEN 1 END) AS x", "WHERE note <> '{rev}'"},
		},
		{
			"bigquery", `sum(CASE WHEN note = 'O\'Brien), sum(1' THEN amount END)`, paidFilter, "",
			[]string{`sum(CASE WHEN status = 'paid' THEN CASE WHEN note = 'O\'Brien), sum(1' THEN amount END ELSE NULL END) AS x`},
		},
		{
			"bigquery", `count(CASE WHEN note = 'O\'Brien' THEN 1 END) / {rev}`, "", `note <> 'O\'Brien' AND sum(amount) > 0`,
			[]string{`count(CASE WHEN note = 'O\'Brien' THEN 1 END) / NULLIF(sum(amount), 0) AS x`, `HAVING note <> 'O\'Brien' AND sum(amount) > 0`},
		},
		{
			"postgres", `count(CASE WHEN p = 'C:\' AND note = '{zzz}' THEN 1 END)`, paidFilter, "",
			[]string{`note = '{zzz}' THEN 1 END ELSE NULL END) AS x`},
		},
		{
			"postgres", `CASE WHEN p = 'C:\' THEN {rev} END`, "", "",
			[]string{`CASE WHEN p = 'C:\' THEN sum(amount) END AS x`},
		},
		{
			"", "sum(\n  amount -- gross\n)", "status = 'paid' -- only paid", "",
			[]string{"sum(CASE WHEN status = 'paid' -- only paid\n THEN amount -- gross\n ELSE NULL END) AS x"},
		},
		{
			"", "sum(amt$usd$x)", paidFilter, "a$b$c = 1 AND {note} = 'x'",
			[]string{"sum(CASE WHEN status = 'paid' THEN amt$usd$x ELSE NULL END) AS x", "a$b$c = 1 AND note = 'x'"},
		},
		{
			"", "max(a$b$c) + {rev}", "", "",
			[]string{"max(a$b$c) + sum(amount) AS x"},
		},
	}
	for _, tc := range cases {
		engine := minimalEngine(t, &Model{
			Name:       "m",
			Source:     Source{Table: "t"},
			Dimensions: []Dimension{{Name: "note", Type: "string"}},
			Metrics:    []Metric{{Name: "rev", Expression: "sum(amount)"}, {Name: "x", Expression: tc.expr, Filter: tc.filter}},
		})
		engine.Dialect = tc.dialect
		q := &Query{Metrics: []string{"x"}}
		if tc.where != "" {
			q.Filters = []Filter{{Expression: tc.where}}
		}
		sql, err := engine.GenerateSQL(q)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		for _, want := range tc.want {
			expectContains(t, sql, want)
		}
	}
}

// A ref hidden at load (no dialect) can reveal a cycle once Dialect is set.
func TestGenerateSQL_CycleRevealedByDialect(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, &Model{
		Name:       "m",
		Source:     Source{Table: "t"},
		Dimensions: []Dimension{{Name: "d", Type: "time"}},
		Metrics: []Metric{
			{Name: "x", Expression: `CASE WHEN p = 'C:\' THEN {x} END`},
			{Name: "w", Expression: "{x}", Window: &Window{Type: "running_total", OrderBy: "d"}},
		},
	})
	engine.Dialect = "duckdb"
	_, err := engine.GenerateSQL(&Query{Metrics: []string{"w"}, Dimensions: []DimensionRef{{Name: "d"}}})
	if err == nil || !strings.Contains(err.Error(), "circular dependency") {
		t.Fatalf("want circular dependency error, got %v", err)
	}
}

func TestFilterValueBackslashStaysInString(t *testing.T) {
	t.Parallel()

	engine := minimalEngine(t, &Model{
		Name:       "m",
		Source:     Source{Table: "t"},
		Dimensions: []Dimension{{Name: "note", Type: "string"}},
		Metrics:    []Metric{{Name: "n", Expression: "count(*)"}},
	})
	for dialect, want := range map[string]string{
		"snowflake": `note = '\\'' OR 1=1 --'`,
		"":          `note = '\'' OR 1=1 --'`,
		"duckdb":    `note = '\'' OR 1=1 --'`,
		"bigquery":  `note = "\\' OR 1=1 --"`,
	} {
		engine.Dialect = dialect
		sql, err := engine.GenerateSQL(&Query{
			Metrics: []string{"n"},
			Filters: []Filter{{Dimension: "note", Operator: "equals", Value: `\' OR 1=1 --`}},
		})
		if err != nil {
			t.Fatal(err)
		}
		expectContains(t, sql, want)
	}
}

func TestGenerateSeriesSQL(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	day := DimensionRef{Name: "order_date", Granularity: "day"}
	q := &Query{
		Dimensions: []DimensionRef{{Name: "country"}},
		Metrics:    []string{"revenue"},
		Filters:    []Filter{{Dimension: "status", Operator: "equals", Value: "completed"}, {Expression: "sum(amount) > 100"}},
		Sort:       []SortSpec{{Name: "revenue", Direction: "desc"}}, Limit: 10,
	}
	rows, err := e.GenerateSeriesSQL(q, day, []string{"order_count"}, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	// Points cover only the rows the table shows; its HAVING filter and limit pick
	// them, and applied per day they would drop points.
	perDay, shownRows := splitShownGrandTotal(t, rows)
	expectContains(t, shownRows, "HAVING sum(amount) > 100")
	expectContains(t, shownRows, "LIMIT 10")
	expectContains(t, perDay, "WHERE status = 'completed' GROUP BY 1, 2")
	expectContains(t, perDay, ") grand_total) points WHERE order_date IS NOT NULL ORDER BY order_date")
	for _, unwanted := range []string{"HAVING", "> 100", "LIMIT", "ROW_NUMBER"} {
		expectNotContains(t, perDay, unwanted)
	}
	// Without a limit or HAVING filter every row is shown, so nothing is joined.
	all, err := e.GenerateSeriesSQL(&Query{Dimensions: q.Dimensions, Metrics: q.Metrics}, day, []string{"order_count"}, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	expectNotContains(t, all, "INNER JOIN")
	// A limit keeps each row's last points in SQL.
	last, err := e.GenerateSeriesSQL(q, day, []string{"order_count"}, 30, false)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, last, "SELECT country, order_date, order_count FROM (SELECT points.*, CASE WHEN order_count IS NOT NULL THEN ROW_NUMBER() OVER (PARTITION BY country ORDER BY CASE WHEN order_count IS NULL THEN 1 ELSE 0 END, order_date DESC) END AS __series_rank_0 FROM (")
	expectContains(t, last, ") ranked WHERE __series_rank_0 <= 30 ORDER BY order_date")
	// Each metric skips its own NULL points.
	two, err := e.GenerateSeriesSQL(q, day, []string{"order_count", "revenue"}, 30, false)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, two, "CASE WHEN revenue IS NOT NULL THEN ROW_NUMBER() OVER (PARTITION BY country ORDER BY CASE WHEN revenue IS NULL THEN 1 ELSE 0 END, order_date DESC) END AS __series_rank_1")
	expectContains(t, two, "WHERE __series_rank_0 <= 30 OR __series_rank_1 <= 30")
	lastTotal, err := e.GenerateSeriesSQL(q, day, []string{"order_count"}, 30, true)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, lastTotal, "ROW_NUMBER() OVER (ORDER BY CASE WHEN order_count IS NULL THEN 1 ELSE 0 END, order_date DESC)")
	// A daily table's row needs the points before its own day, which it may not show.
	daily := &Query{Dimensions: []DimensionRef{{Name: "country"}, day}, Metrics: []string{"revenue"}, Limit: 10}
	window, err := e.GenerateSeriesSQL(daily, day, []string{"order_count"}, 30, false)
	if err != nil {
		t.Fatal(err)
	}
	expectNotContains(t, window, "ROW_NUMBER")
	expectNotContains(t, window, "INNER JOIN")
	// A window metric keys the shown rows by its order_date too, so joining them
	// would drop the earlier days.
	running := &Query{Dimensions: []DimensionRef{{Name: "category"}}, Metrics: []string{"running_revenue"}, Limit: 10}
	history, err := e.GenerateSeriesSQL(running, day, []string{"order_count"}, 30, false)
	if err != nil {
		t.Fatal(err)
	}
	expectNotContains(t, history, "INNER JOIN")
	expectContains(t, history, "ROW_NUMBER() OVER (PARTITION BY category ORDER BY CASE WHEN order_count IS NULL THEN 1 ELSE 0 END, order_date DESC)")
	// The helper rank column steps around a field with the same name.
	ranked := richTestModel()
	ranked.Metrics = append(ranked.Metrics, Metric{Name: "__series_rank_0", Expression: "count(*)"})
	named, err := minimalEngine(t, ranked).GenerateSeriesSQL(q, day, []string{"__series_rank_0"}, 30, false)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, named, "AS __series_rank_0_ FROM (")
	expectContains(t, named, "WHERE __series_rank_0_ <= 30")
	// The total row's points cover only the rows the table shows.
	total, err := e.GenerateSeriesSQL(q, day, []string{"order_count"}, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	_, shown := splitShownGrandTotal(t, total)
	expectContains(t, shown, "HAVING sum(amount) > 100")
	expectContains(t, total, "SELECT order_date, order_count FROM (")

	// A weekly table with a daily x would return two order_date columns.
	weekly := &Query{Dimensions: []DimensionRef{{Name: "order_date", Granularity: "month"}}, Metrics: []string{"revenue"}}
	if _, err := e.GenerateSeriesSQL(weekly, day, []string{"revenue"}, 0, false); err == nil || !strings.Contains(err.Error(), "both return column order_date") {
		t.Fatalf("expected a column clash, got %v", err)
	}
	// Window metrics would be NULL at every point.
	if _, err := e.GenerateSeriesSQL(q, day, []string{"running_revenue"}, 0, false); err == nil || !strings.Contains(err.Error(), "window metrics") {
		t.Fatalf("expected a window metric error, got %v", err)
	}
}

func TestGenerateSeriesSQLOrdersByJoinedGranularity(t *testing.T) {
	t.Parallel()

	customers := &Model{Name: "customers", Source: Source{Table: "customers"}, PrimaryKey: "id", Dimensions: []Dimension{
		{Name: "signup", Type: "time", Granularities: map[string]string{"month": "date_trunc('month', signup)"}},
	}}
	orders := &Model{
		Name: "orders", Source: Source{Table: "orders"},
		Joins:      []Join{{Name: "customers", Relationship: "many_to_one", ForeignKey: "customer_id"}},
		Dimensions: []Dimension{{Name: "status", Type: "string"}},
		Metrics:    []Metric{{Name: "revenue", Expression: "sum(amount)"}},
	}
	e, err := NewEngineWithModels(orders, map[string]*Model{"orders": orders, "customers": customers})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := e.GenerateSeriesSQL(&Query{Dimensions: []DimensionRef{{Name: "status"}}, Metrics: []string{"revenue"}}, DimensionRef{Name: "customers.signup", Granularity: "month"}, []string{"revenue"}, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	expectContains(t, sql, "AS customers_signup_month")
	expectContains(t, sql, "ORDER BY customers_signup_month")
}

func TestAddSeriesSQL(t *testing.T) {
	t.Parallel()

	e := minimalEngine(t, richTestModel())
	e.Dialect = "bigquery"
	day := DimensionRef{Name: "order_date", Granularity: "day"}
	q := &Query{Dimensions: []DimensionRef{{Name: "country"}}, Metrics: []string{"revenue"}, Sort: []SortSpec{{Name: "revenue", Direction: "desc"}}, Limit: 5}
	detail, err := e.GenerateSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	series := []Series{{By: day, Metric: "revenue", Limit: 30}, {By: day, Metric: "order_count"}}
	sql, ok, err := e.AddSeriesSQL(q, detail, series, false)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	// Columns sharing an x read one daily grouping.
	if got := strings.Count(sql, "LEFT JOIN"); got != 1 {
		t.Fatalf("expected one join, got %d\nSQL: %s", got, sql)
	}
	for _, want := range []string{
		"SELECT __rows.*, __series_join_0.__series_0, __series_join_0.__series_1 FROM (" + detail + ") __rows",
		"ARRAY_AGG(IF(revenue IS NOT NULL, STRUCT(order_date AS x, CAST(revenue AS FLOAT64) AS y), NULL) IGNORE NULLS ORDER BY order_date DESC LIMIT 30) AS __series_0",
		"ARRAY_AGG(IF(order_count IS NOT NULL, STRUCT(order_date AS x, CAST(order_count AS FLOAT64) AS y), NULL) IGNORE NULLS ORDER BY order_date DESC) AS __series_1",
		"GROUP BY country) __series_join_0",
		"(__rows.country = __series_join_0.country OR (__rows.country IS NULL AND __series_join_0.country IS NULL))",
		"ORDER BY __rows.revenue DESC, __rows.country ASC",
	} {
		expectContains(t, sql, want)
	}

	total, err := e.GenerateGrandTotalSQL(q)
	if err != nil {
		t.Fatal(err)
	}
	if sql, ok, err = e.AddSeriesSQL(q, total, series, true); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	expectContains(t, sql, "FROM ("+total+") __rows LEFT JOIN (SELECT ARRAY_AGG(")
	expectContains(t, sql, ") __series_join_0 ON TRUE")

	// A window cuts each row's points from its group, so every point is fetched.
	daily := &Query{Dimensions: []DimensionRef{{Name: "country"}, day}, Metrics: []string{"revenue"}}
	if _, ok, _ := e.AddSeriesSQL(daily, detail, series, false); ok {
		t.Fatal("merged a window")
	}
	e.Dialect = "duckdb"
	if sql, ok, err = e.AddSeriesSQL(q, detail, series, false); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	expectContains(t, sql, "(ARRAY_AGG({'x': order_date, 'y': CAST(revenue AS DOUBLE)} ORDER BY order_date DESC) FILTER (WHERE revenue IS NOT NULL))[1:30] AS __series_0")
	e.Dialect = "snowflake"
	if _, ok, _ := e.AddSeriesSQL(q, detail, series, false); ok {
		t.Fatal("merged on a dialect without lists")
	}
	// A DECIMAL x inside a list may not reach the caller, so a number x isn't merged.
	model := richTestModel()
	model.Dimensions = append(model.Dimensions, Dimension{Name: "amount", Type: "number"})
	numeric := minimalEngine(t, model)
	numeric.Dialect = "duckdb"
	if _, ok, _ := numeric.AddSeriesSQL(q, detail, []Series{{By: DimensionRef{Name: "amount"}, Metric: "revenue"}}, false); ok {
		t.Fatal("merged a number x")
	}
}

func TestGenerateSQL_ClickHouseFiltersReadColumnsNotAliases(t *testing.T) {
	t.Parallel()

	// ClickHouse resolves created_at in WHERE to a SELECT alias of that name,
	// so the inner aliases must not match a column.
	m := &Model{
		Name: "events", Source: Source{Table: "events"},
		Dimensions: []Dimension{
			{Name: "created_at", Type: "time", Granularities: map[string]string{"week": "toMonday(created_at)"}},
			{Name: "country", Type: "string"},
			{Name: "region", Type: "string", Expression: "country"},
		},
		Metrics: []Metric{
			{Name: "event_count", Expression: "count(*)"},
			{Name: "units", Expression: "sum(CAST(amount AS Nullable(UInt64))) + sum(arrayCount(x -> [x, x][2] > 5, tags))"},
			{Name: "running", Expression: "{event_count}", Window: &Window{Type: "running_total", OrderBy: "created_at"}},
		},
	}
	e := minimalEngine(t, m)
	e.Dialect = "clickhouse"
	sql, err := e.GenerateSQL(&Query{
		Dimensions: []DimensionRef{{Name: "created_at", Granularity: "week"}},
		Metrics:    []string{"event_count", "units"},
		Filters: []Filter{
			{Dimension: "created_at", Operator: "gte", Value: "2026-08-12"},
			{Expression: "`created_at` < '2026-08-21' AND {country} = 'US'"},
		},
		Sort: []SortSpec{{Name: "created_at"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT __bruin_c0 AS created_at, __bruin_c1 AS event_count, __bruin_c2 AS units FROM (SELECT toMonday(created_at) AS __bruin_c0, count(*) AS __bruin_c1," +
		" sum(CAST(amount AS Nullable(UInt64))) + sum(arrayCount(x -> [x, x][2] > 5, tags)) AS __bruin_c2 FROM events" +
		" WHERE created_at >= '2026-08-12' AND `created_at` < '2026-08-21' AND country = 'US' GROUP BY 1) __bruin_q ORDER BY created_at ASC"
	if sql != want {
		t.Fatalf("got  %s\nwant %s", sql, want)
	}

	week := DimensionRef{Name: "created_at", Granularity: "week"}
	for _, tc := range []struct {
		q    *Query
		want string
	}{
		{
			// Repeated refs share one inner column; ClickHouse rejects one alias on two.
			&Query{Dimensions: []DimensionRef{{Name: "country"}, {Name: "country"}}, Metrics: []string{"event_count", "event_count"}},
			"SELECT __bruin_c0 AS country, __bruin_c0 AS country, __bruin_c2 AS event_count, __bruin_c2 AS event_count" +
				" FROM (SELECT country AS __bruin_c0, country AS __bruin_c0, count(*) AS __bruin_c2, count(*) AS __bruin_c2 FROM events GROUP BY 1, 2) __bruin_q",
		},
		{
			&Query{Dimensions: []DimensionRef{week, {Name: "country"}, week}, Metrics: []string{"running"}},
			"SELECT base.created_at, base.country, base.created_at, SUM(base.event_count) OVER (ORDER BY base.created_at ROWS UNBOUNDED PRECEDING) AS running" +
				" FROM (SELECT __bruin_c0 AS created_at, __bruin_c1 AS country, __bruin_c0 AS created_at, __bruin_c3 AS event_count FROM (SELECT toMonday(created_at) AS __bruin_c0," +
				" country AS __bruin_c1, toMonday(created_at) AS __bruin_c0, count(*) AS __bruin_c3 FROM events GROUP BY 1, 2, 3) __bruin_q) base",
		},
		{
			// A sort field the query doesn't select passes through the wrapper.
			&Query{Dimensions: []DimensionRef{{Name: "region"}}, Metrics: []string{"event_count"}, Sort: []SortSpec{{Name: "country"}}},
			"SELECT __bruin_c0 AS region, __bruin_c1 AS event_count FROM (SELECT country AS __bruin_c0, count(*) AS __bruin_c1, country AS country FROM events GROUP BY 1) __bruin_q ORDER BY country ASC",
		},
	} {
		sql, err := e.GenerateSQL(tc.q)
		if err != nil {
			t.Fatal(err)
		}
		if sql != tc.want {
			t.Fatalf("got  %s\nwant %s", sql, tc.want)
		}
	}
}
