package lineage

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ptrInt(i int) *int { return &i }

var SQLParser *sqlparser.SQLParser

func TestMain(m *testing.M) {
	err := SetupSQLParser()
	if err != nil {
		log.Panicf("error initializing SQL parser: %v", err)
	}
	rc := m.Run()
	SQLParser.Close()
	os.Exit(rc)
}

func SetupSQLParser() error {
	if SQLParser == nil {
		var err error
		sqlParser, err := sqlparser.NewSQLParserCached()
		if err != nil {
			return err
		}
		err = sqlParser.Start()
		if err != nil {
			return err
		}
		SQLParser = sqlParser
	}
	return nil
}

func TestColumnLineageKeepsPartialResults(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{
		Name: "result", Type: pipeline.AssetTypeBigqueryQuery,
		ExecutableFile: pipeline.ExecutableFile{Content: "SELECT 1 AS a, 2 AS b UNION ALL SELECT 3 AS c"},
	}
	pipe := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}
	issues := NewLineageExtractor(SQLParser).ColumnLineage(pipe, asset, map[string]bool{})
	require.Len(t, issues.Issues, 1)
	require.Contains(t, issues.Issues[0].Description, "Incomplete lineage for b")
	require.Len(t, asset.Columns, 1)
	require.Equal(t, "a", asset.Columns[0].Name)
}

func TestColumnLineageSkipsUnverifiedResults(t *testing.T) {
	t.Parallel()
	source := &pipeline.Asset{Name: "t", Columns: []pipeline.Column{{Name: "id", Type: "INT"}}}
	asset := &pipeline.Asset{
		Name: "result", Type: pipeline.AssetTypeBigqueryQuery,
		Upstreams:      []pipeline.Upstream{{Type: "asset", Value: "t"}},
		ExecutableFile: pipeline.ExecutableFile{Content: "SELECT typo FROM t"},
	}
	pipe := &pipeline.Pipeline{Assets: []*pipeline.Asset{source, asset}}
	issues := NewLineageExtractor(SQLParser).ColumnLineage(pipe, asset, map[string]bool{"t": true})
	require.Len(t, issues.Issues, 1)
	require.Contains(t, issues.Issues[0].Description, "unverified")
	require.Empty(t, asset.Columns)
}

func TestColumnLineageRepositoryTemplates(t *testing.T) {
	t.Parallel()
	extractor := NewLineageExtractor(SQLParser)
	for _, column := range []string{"first_column", "second_column"} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(root, ".git"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, "query.sql"), []byte("SELECT 1 AS "+column), 0o600))
			asset := &pipeline.Asset{
				Name: "test",
				Type: pipeline.AssetTypeDuckDBQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Content: `{% include 'query.sql' %}`,
				},
			}
			pipe := &pipeline.Pipeline{Assets: []*pipeline.Asset{asset}}
			pipe.DefinitionFile.Path = filepath.Join(root, "pipeline.yml")
			issues := extractor.ColumnLineage(pipe, asset, make(map[string]bool))
			require.Empty(t, issues.Issues)
			require.Len(t, asset.Columns, 1)
			require.Equal(t, column, asset.Columns[0].Name)

			// A later pipeline without a checkout must not inherit the previous scope.
			pipe.DefinitionFile.Path = ""
			issues = extractor.ColumnLineage(pipe, asset, make(map[string]bool))
			require.Len(t, issues.Issues, 1)
			require.Contains(t, issues.Issues[0].Description, "requires a repository root")
		})
	}
}

func TestParseLineageRecursively(t *testing.T) { //nolint
	t.Parallel()

	tests := []struct {
		name     string
		pipeline *pipeline.Pipeline
		after    *pipeline.Pipeline
		want     error
	}{
		{
			name: "successful recursive lineage parsing",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "table1",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table2",
						},
						Upstreams: []pipeline.Upstream{{Value: "table2"}},
					},
					{
						Name: "table2",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table3",
						},
						Upstreams: []pipeline.Upstream{{Value: "table3"}},
					},
					{
						Name: "table3",
						Columns: []pipeline.Column{
							{Name: "id", Type: "int64", PrimaryKey: true, Description: "Just a number", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "name", Type: "str", Description: "Just a name", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "age", Type: "int64", Description: "Just an age", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT id,name,age FROM table4",
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "table1",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table2",
						},
						Columns: []pipeline.Column{
							{Name: "id", Type: "int64", PrimaryKey: false, Upstreams: []*pipeline.UpstreamColumn{{Column: "id", Table: "table2"}}, UpdateOnMerge: false, Description: "Just a number", Checks: []pipeline.ColumnCheck{}},
							{Name: "name", Type: "str", Upstreams: []*pipeline.UpstreamColumn{{Column: "name", Table: "table2"}}, UpdateOnMerge: false, Description: "Just a name", Checks: []pipeline.ColumnCheck{}},
							{Name: "age", Type: "int64", Upstreams: []*pipeline.UpstreamColumn{{Column: "age", Table: "table2"}}, UpdateOnMerge: false, Description: "Just an age", Checks: []pipeline.ColumnCheck{}},
						},
						Upstreams: []pipeline.Upstream{{Value: "table2", Columns: []pipeline.DependsColumn{{Name: "id"}, {Name: "name"}, {Name: "age"}}}},
					},
					{
						Name: "table2",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table3",
						},
						Columns: []pipeline.Column{
							{Name: "id", Type: "int64", PrimaryKey: false, Upstreams: []*pipeline.UpstreamColumn{{Column: "id", Table: "table3"}}, UpdateOnMerge: false, Description: "Just a number", Checks: []pipeline.ColumnCheck{}},
							{Name: "name", Type: "str", Upstreams: []*pipeline.UpstreamColumn{{Column: "name", Table: "table3"}}, UpdateOnMerge: false, Description: "Just a name", Checks: []pipeline.ColumnCheck{}},
							{Name: "age", Type: "int64", Upstreams: []*pipeline.UpstreamColumn{{Column: "age", Table: "table3"}}, UpdateOnMerge: false, Description: "Just an age", Checks: []pipeline.ColumnCheck{}},
						},
						Upstreams: []pipeline.Upstream{{Value: "table3", Columns: []pipeline.DependsColumn{{Name: "id"}, {Name: "name"}, {Name: "age"}}}},
					},
					{
						Name: "table3",
						Columns: []pipeline.Column{
							{Name: "id", Type: "int64", PrimaryKey: true, Description: "Just a number", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "name", Type: "str", Description: "Just a name", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "age", Type: "int64", Description: "Just an age", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT id,name,age FROM table4",
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "complex joins with multiple dependencies",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "final_report",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
										SELECT
											o.order_id,
											c.customer_name,
											p.product_name,
											o.quantity * p.price as total_amount,
											s.status_description
										FROM orders o
										JOIN customers c ON o.customer_id = c.customer_id
										JOIN products p ON o.product_id = p.product_id
										LEFT JOIN order_status s ON o.status_id = s.status_id
									`,
						},
						Upstreams: []pipeline.Upstream{
							{Value: "orders"},
							{Value: "customers"},
							{Value: "products"},
							{Value: "order_status"},
						},
					},
					{
						Name: "orders",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
										SELECT
											order_id,
											customer_id,
											product_id,
											quantity,
											status_id
										FROM raw_orders
										WHERE is_valid = true
									`,
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_orders"}},
					},
					{
						Name: "customers",
						Columns: []pipeline.Column{
							{Name: "customer_id", Type: "int64", PrimaryKey: true, Description: "Customer ID"},
							{Name: "customer_name", Type: "str", Description: "Customer full name"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM customers",
						},
					},
					{
						Name: "products",
						Columns: []pipeline.Column{
							{Name: "product_id", Type: "int64", PrimaryKey: true, Description: "Product ID"},
							{Name: "product_name", Type: "str", Description: "Product name"},
							{Name: "price", Type: "float64", Description: "Product price"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM products",
						},
					},
					{
						Name: "order_status",
						Columns: []pipeline.Column{
							{Name: "status_id", Type: "int64", PrimaryKey: true, Description: "Status ID"},
							{Name: "status_description", Type: "str", Description: "Status description"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM order_status",
						},
					},
					{
						Name: "raw_orders",
						Columns: []pipeline.Column{
							{Name: "order_id", Type: "int64", PrimaryKey: true, Description: "Order ID", Checks: []pipeline.ColumnCheck{{Name: "not_null"}}},
							{Name: "customer_id", Type: "int64", Description: "Customer ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "product_id", Type: "int64", Description: "Product ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "product_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "quantity", Type: "int64", Description: "Order quantity", Upstreams: []*pipeline.UpstreamColumn{{Column: "quantity", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "status_id", Type: "int64", Description: "Status ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "status_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "is_valid", Type: "bool", Description: "Order validity flag"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM raw_orders",
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "final_report",
						Type: "bq.sql",
						Columns: []pipeline.Column{
							{
								Name:        "order_id",
								Type:        "int64",
								Description: "Order ID",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "order_id", Table: "orders"}},
							},
							{
								Name:        "customer_name",
								Type:        "str",
								Description: "Customer full name",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "customer_name", Table: "customers"}},
							},
							{
								Name:        "product_name",
								Type:        "str",
								Description: "Product name",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "product_name", Table: "products"}},
							},
							{
								Name:        "total_amount",
								Type:        "float64",
								Description: "Product price",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams: []*pipeline.UpstreamColumn{
									{Column: "quantity", Table: "orders"},
									{Column: "price", Table: "products"},
								},
							},
							{
								Name:        "status_description",
								Type:        "str",
								Description: "Status description",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "status_description", Table: "order_status"}},
							},
						},
						Upstreams: []pipeline.Upstream{
							{Value: "orders", Columns: []pipeline.DependsColumn{{Name: "order_id"}, {Name: "customer_id"}, {Name: "product_id"}, {Name: "quantity"}, {Name: "status_id"}}},
							{Value: "customers", Columns: []pipeline.DependsColumn{{Name: "customer_id"}, {Name: "customer_name"}}},
							{Value: "products", Columns: []pipeline.DependsColumn{{Name: "product_id"}, {Name: "product_name"}, {Name: "price"}}},
							{Value: "order_status", Columns: []pipeline.DependsColumn{{Name: "status_id"}, {Name: "status_description"}}},
						},
					},
					{
						Name: "orders",
						Type: "bq.sql",
						Columns: []pipeline.Column{
							{
								Name:        "order_id",
								Type:        "int64",
								Description: "Order ID",
								Checks:      []pipeline.ColumnCheck{},
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "order_id", Table: "raw_orders"}},
							},
							{
								Name:        "customer_id",
								Type:        "int64",
								Description: "Customer ID",
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_orders"}},
								Checks:      []pipeline.ColumnCheck{},
							},
							{
								Name:        "product_id",
								Type:        "int64",
								Description: "Product ID",
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "product_id", Table: "raw_orders"}},
								Checks:      []pipeline.ColumnCheck{},
							},
							{
								Name:        "quantity",
								Type:        "int64",
								Description: "Order quantity",
								Checks:      []pipeline.ColumnCheck{},
								Upstreams:   []*pipeline.UpstreamColumn{},
							},
							{
								Name:        "status_id",
								Type:        "int64",
								Description: "Status ID",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{},
							},
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_orders", Columns: []pipeline.DependsColumn{{Name: "order_id"}, {Name: "customer_id"}, {Name: "product_id"}, {Name: "quantity"}, {Name: "status_id"}, {Name: "is_valid"}}}},
					},
					{
						Name: "customers",
						Columns: []pipeline.Column{
							{Name: "customer_id", Type: "int64", PrimaryKey: true, Description: "Customer ID"},
							{Name: "customer_name", Type: "str", Description: "Customer full name"},
						},
					},
					{
						Name: "products",
						Columns: []pipeline.Column{
							{Name: "product_id", Type: "int64", PrimaryKey: true, Description: "Product ID"},
							{Name: "product_name", Type: "str", Description: "Product name"},
							{Name: "price", Type: "float64", Description: "Product price"},
						},
					},
					{
						Name: "order_status",
						Columns: []pipeline.Column{
							{Name: "status_id", Type: "int64", PrimaryKey: true, Description: "Status ID", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{}},
							{Name: "status_description", Type: "str", Description: "Status description", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{}},
						},
					},
					{
						Name: "raw_orders",
						Columns: []pipeline.Column{
							{Name: "order_id", Type: "int64", PrimaryKey: true, Description: "Order ID", Checks: []pipeline.ColumnCheck{{Name: "not_null"}}},
							{Name: "customer_id", Type: "int64", Description: "Customer ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "product_id", Type: "int64", Description: "Product ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "product_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "quantity", Type: "int64", Description: "Order quantity", Upstreams: []*pipeline.UpstreamColumn{{Column: "quantity", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "status_id", Type: "int64", Description: "Status ID", Upstreams: []*pipeline.UpstreamColumn{{Column: "status_id", Table: "raw_orders"}}, Checks: []pipeline.ColumnCheck{}},
							{Name: "is_valid", Type: "bool", Description: "Order validity flag"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM raw_orders",
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "snowflake complex condition",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
				        SELECT
				            case
				                when raw_sales.CancelledAt is not null
				                then coalesce(raw_sales.CancellationReason, 'Empty Reason')
				            end as CancellationReason,
				            case
				                when
				                    raw_sales.Id is not null and
				                    bookingCreditRefundedAt is null and
				                    raw_sales.Accepted
				                then 1
				                else 0
				            end as credits_spent
				        FROM raw_sales
											`,
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales"}},
					},
					{
						Name: "raw_sales",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_sales",
						},
						Columns: []pipeline.Column{
							{Name: "Id", Type: "STRING", Description: "Unique identifier"},
							{Name: "CancelledAt", Type: "TIMESTAMP", Description: "Cancellation timestamp"},
							{Name: "CancellationReason", Type: "STRING", Description: "Reason for cancellation"},
							{Name: "bookingCreditRefundedAt", Type: "TIMESTAMP", Description: "Timestamp when booking credit was refunded"},
							{Name: "Accepted", Type: "BOOLEAN", Description: "Whether the booking was accepted"},
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
				        SELECT
				            case
				                when raw_sales.CancelledAt is not null
				                then coalesce(raw_sales.CancellationReason, 'Empty Reason')
				            end as CancellationReason,
				            case
				                when
				                    raw_sales.Id is not null and
				                    bookingCreditRefundedAt is null and
				                    raw_sales.Accepted
				                then 1
				                else 0
				            end as credits_spent
				        FROM raw_sales
											`,
						},
						Columns: []pipeline.Column{
							{Name: "cancellationreason", Type: "STRING", Description: "Reason for cancellation", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "cancellationreason", Table: "raw_sales"}, {Column: "cancelledat", Table: "raw_sales"}}},
							{Name: "credits_spent", Type: "BOOLEAN", Description: "Whether the booking was accepted", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "accepted", Table: "raw_sales"}, {Column: "bookingcreditrefundedat", Table: "raw_sales"}, {Column: "id", Table: "raw_sales"}}},
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales", Columns: []pipeline.DependsColumn{{Name: "accepted"}, {Name: "bookingcreditrefundedat"}, {Name: "cancellationreason"}, {Name: "cancelledat"}, {Name: "id"}}}},
					},
					{
						Name: "raw_sales",
						Columns: []pipeline.Column{
							{Name: "Id", Type: "STRING", Description: "Unique identifier"},
							{Name: "CancelledAt", Type: "TIMESTAMP", Description: "Cancellation timestamp"},
							{Name: "CancellationReason", Type: "STRING", Description: "Reason for cancellation"},
							{Name: "bookingCreditRefundedAt", Type: "TIMESTAMP", Description: "Timestamp when booking credit was refunded"},
							{Name: "Accepted", Type: "BOOLEAN", Description: "Whether the booking was accepted"},
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "snowflake column name with as",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
				       SELECT
				    t.event_date,
				    t.location_code as location,
				    t.session_id as session,
				    COUNT(DISTINCT t.customer_id) as visitor_count,
				    SUM(t.activity_count) as total_activities,
				    SUM(t.interaction_count) as total_interactions,
				    CURRENT_TIMESTAMP() as created_at
				FROM raw_sales t
				GROUP BY 1, 2, 3
				ORDER BY 1, 2, 3`,
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales"}},
					},
					{
						Name: "raw_sales",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_sales",
						},
						Columns: []pipeline.Column{
							{Name: "event_date", Type: "date", Description: "Event date"},
							{Name: "location_code", Type: "string", Description: "Location code"},
							{Name: "session_id", Type: "integer", Description: "Session identifier"},
							{Name: "customer_id", Type: "integer", Description: "Customer identifier"},
							{Name: "activity_count", Type: "integer", Description: "Sum of activity counts"},
							{Name: "interaction_count", Type: "integer", Description: "Sum of activity counts"},
							{Name: "created_at", Type: "timestamp", Description: "Record creation timestamp"},
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
				       SELECT
				    t.event_date,
				    t.location_code as location,
				    t.session_id as session,
				    COUNT(DISTINCT t.customer_id) as visitor_count,
				    SUM(t.activity_count) as total_activities,
				    SUM(t.interaction_count) as total_interactions,
				    CURRENT_TIMESTAMP() as created_at
				FROM raw_sales t
				GROUP BY 1, 2, 3
				ORDER BY 1, 2, 3
											`,
						},
						Columns: []pipeline.Column{
							{Name: "event_date", Type: "date", Description: "Event date", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "event_date", Table: "raw_sales"}}},
							{Name: "location", Type: "string", Description: "Location code", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "location_code", Table: "raw_sales"}}},
							{Name: "session", Type: "integer", Description: "Session identifier", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "session_id", Table: "raw_sales"}}},
							{Name: "visitor_count", Type: "integer", Description: "Customer identifier", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_sales"}}},
							{Name: "total_activities", Type: "integer", Description: "Sum of activity counts", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "activity_count", Table: "raw_sales"}}},
							{Name: "total_interactions", Type: "integer", Description: "Sum of activity counts", PrimaryKey: false, Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{{Column: "interaction_count", Table: "raw_sales"}}},
							{Name: "created_at", Type: "TIMESTAMPTZ", Description: "", Checks: []pipeline.ColumnCheck{}, Upstreams: []*pipeline.UpstreamColumn{}},
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales", Columns: []pipeline.DependsColumn{{Name: "event_date", Usage: "raw_sales"}, {Name: "location_code", Usage: "raw_sales"}, {Name: "session_id", Usage: "raw_sales"}, {Name: "customer_id", Usage: "raw_sales"}, {Name: "activity_count", Usage: "raw_sales"}, {Name: "interaction_count", Usage: "raw_sales"}}}},
					},
					{
						Name: "raw_sales",
						Columns: []pipeline.Column{
							{Name: "event_date", Type: "date", Description: "Event date"},
							{Name: "location_code", Type: "string", Description: "Location code"},
							{Name: "session_id", Type: "integer", Description: "Session identifier"},
							{Name: "customer_id", Type: "integer", Description: "Customer identifier"},
							{Name: "activity_count", Type: "integer", Description: "Sum of activity counts"},
							{Name: "interaction_count", Type: "integer", Description: "Sum of activity counts"},
							{Name: "created_at", Type: "timestamp", Description: "Record creation timestamp"},
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "advanced SQL functions and aggregations",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
										SELECT
											DATE_TRUNC(order_date, MONTH) as month,
											COUNT(DISTINCT customer_id) as unique_customers,
											SUM(amount) as total_sales,
											AVG(amount) as avg_sale,
											CONCAT(
												CAST(COUNT(*) as STRING),
												' orders worth $',
												CAST(SUM(amount) as STRING)
											) as summary,
											NOW() as report_generated_at
										FROM raw_sales
										GROUP BY DATE_TRUNC(order_date, MONTH)
									`,
						},

						Upstreams: []pipeline.Upstream{{Value: "raw_sales"}},
					},
					{
						Name: "raw_sales",
						Columns: []pipeline.Column{
							{Name: "order_date", Type: "timestamp", Description: "Order timestamp"},
							{Name: "customer_id", Type: "int64", Description: "Customer identifier"},
							{Name: "amount", Type: "float64", Description: "Sale amount"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_sales",
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_summary",
						Type: "bq.sql",
						Columns: []pipeline.Column{
							{
								Name:        "month",
								Type:        "timestamp",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Description: "Order timestamp",
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "order_date", Table: "raw_sales"}},
							},
							{
								Name:        "unique_customers",
								Type:        "int64",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Description: "Customer identifier",
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_sales"}},
							},
							{
								Name:        "total_sales",
								Type:        "float64",
								Description: "Sale amount",
								Checks:      []pipeline.ColumnCheck{},
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "amount", Table: "raw_sales"}},
							},
							{
								Name:        "avg_sale",
								Type:        "float64",
								Description: "Sale amount",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "amount", Table: "raw_sales"}},
							},
							{
								Name:        "summary",
								Type:        "float64",
								Description: "Sale amount",
								Checks:      make([]pipeline.ColumnCheck, 0),
								Upstreams:   []*pipeline.UpstreamColumn{{Column: "amount", Table: "raw_sales"}},
							},
							{
								Name:          "report_generated_at",
								Type:          "",
								Upstreams:     []*pipeline.UpstreamColumn{},
								Checks:        make([]pipeline.ColumnCheck, 0),
								UpdateOnMerge: false,
							},
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales", Columns: []pipeline.DependsColumn{{Name: "order_date"}, {Name: "customer_id"}, {Name: "amount"}}}},
					},
					{
						Name: "raw_sales",
						Columns: []pipeline.Column{
							{Name: "order_date", Type: "timestamp", Description: "Order timestamp"},
							{Name: "customer_id", Type: "int64", Description: "Customer identifier"},
							{Name: "amount", Type: "float64", Description: "Sale amount"},
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "redshift specific syntax",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_report",
						Type: "rs.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
			                    SELECT
			                        DATE_TRUNC('month', sale_date) as sale_month,
			                        LISTAGG(DISTINCT category, ', ') WITHIN GROUP (ORDER BY category) as categories,
			                        SUM(amount) as total_sales,
			                        AVG(amount) as avg_sale,
			                        COUNT(DISTINCT customer_id) as unique_customers
			                    FROM raw_sales
			                    WHERE sale_date BETWEEN GETDATE() - INTERVAL '1 year' AND GETDATE()
			                    GROUP BY 1
			                `,
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales"}},
					},
					{
						Name: "raw_sales",
						Type: "rs.sql",
						Columns: []pipeline.Column{
							{Name: "sale_date", Type: "timestamp", PrimaryKey: true, Description: "Sale timestamp"},
							{Name: "category", Type: "varchar(max)", Description: "Product category"},
							{Name: "amount", Type: "decimal(18,2)", Description: "Sale amount"},
							{Name: "customer_id", Type: "bigint", Description: "Customer identifier"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_sales",
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "sales_report",
						Type: "rs.sql",
						Columns: []pipeline.Column{
							{
								Name:          "sale_month",
								Type:          "timestamp",
								Description:   "Sale timestamp",
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "sale_date", Table: "raw_sales"}},
								Checks:        make([]pipeline.ColumnCheck, 0),
								UpdateOnMerge: false,
							},
							{
								Name:        "categories",
								Type:        "varchar(max)",
								Description: "Product category",
								Upstreams: []*pipeline.UpstreamColumn{
									{Column: "category", Table: "raw_sales"},
								},
								Checks:        make([]pipeline.ColumnCheck, 0),
								UpdateOnMerge: false,
							},
							{
								Name:          "total_sales",
								Type:          "decimal(18,2)",
								Description:   "Sale amount",
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "amount", Table: "raw_sales"}},
								UpdateOnMerge: false,
								Checks:        []pipeline.ColumnCheck{},
							},
							{
								Name:          "avg_sale",
								Type:          "decimal(18,2)",
								Description:   "Sale amount",
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "amount", Table: "raw_sales"}},
								Checks:        make([]pipeline.ColumnCheck, 0),
								UpdateOnMerge: false,
							},
							{
								Name:          "unique_customers",
								Type:          "bigint",
								Description:   "Customer identifier",
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "customer_id", Table: "raw_sales"}},
								UpdateOnMerge: false,
								Checks:        make([]pipeline.ColumnCheck, 0),
							},
						},
						Upstreams: []pipeline.Upstream{{Value: "raw_sales", Columns: []pipeline.DependsColumn{{Name: "sale_date"}, {Name: "category"}, {Name: "amount"}, {Name: "customer_id"}}}},
					},
					{
						Name: "raw_sales",
						Type: "rs.sql",
						Columns: []pipeline.Column{
							{Name: "sale_date", Type: "timestamp", PrimaryKey: true, Description: "Sale timestamp"},
							{Name: "category", Type: "varchar(max)", Description: "Product category"},
							{Name: "amount", Type: "decimal(18,2)", Description: "Sale amount"},
							{Name: "customer_id", Type: "bigint", Description: "Customer identifier"},
						},
					},
				},
			},
			want: nil,
		},
		{
			name: "postgres specific syntax",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "user_stats",
						Type: "pg.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: `
									 WITH RECURSIVE user_hierarchy AS (
		    SELECT id, manager_id, name, hire_date, 1 as level
		    FROM users
		    WHERE manager_id IS NULL
		    UNION ALL
		    SELECT u.id, u.manager_id, u.name, u.hire_date, uh.level + 1
		    FROM users u
		    JOIN user_hierarchy uh ON u.manager_id = uh.id
		)
		SELECT
		    name,
		    level,
		    array_agg(DISTINCT department) as departments,
		    jsonb_object_agg(
		        department,
		        jsonb_build_object(
		            'count', COUNT(*),
		            'avg_tenure', AVG(EXTRACT(YEAR FROM age(current_date, user_hierarchy.hire_date)))
		        )
		    ) as dept_stats
		FROM user_hierarchy
		LEFT JOIN user_departments ud ON ud.user_id = user_hierarchy.id
		GROUP BY name, level;
								`,
						},
						Upstreams: []pipeline.Upstream{
							{Value: "users"},
							{Value: "user_departments"},
						},
					},
					{
						Name: "users",
						Type: "pg.sql",
						Columns: []pipeline.Column{
							{Name: "id", Type: "integer", PrimaryKey: true, Description: "User ID"},
							{Name: "manager_id", Type: "integer", Description: "Manager's user ID"},
							{Name: "name", Type: "text", Description: "User's name"},
							{Name: "hire_date", Type: "date", Description: "Hire date"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_users",
						},
					},
					{
						Name: "user_departments",
						Type: "pg.sql",
						Columns: []pipeline.Column{
							{Name: "user_id", Type: "integer", Description: "User ID"},
							{Name: "department", Type: "text", Description: "Department name"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_user_departments",
						},
					},
				},
			},
			after: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "user_stats",
						Type: "pg.sql",
						Columns: []pipeline.Column{
							{
								Name:          "name",
								Type:          "text",
								Description:   "User's name",
								Checks:        make([]pipeline.ColumnCheck, 0),
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "name", Table: "users"}},
								UpdateOnMerge: false,
							},
							{
								Name:          "departments",
								Type:          "text",
								Description:   "Department name",
								Checks:        make([]pipeline.ColumnCheck, 0),
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "department", Table: "user_departments"}},
								UpdateOnMerge: false,
							},
							{
								Name:          "level",
								Upstreams:     []*pipeline.UpstreamColumn{},
								Checks:        make([]pipeline.ColumnCheck, 0),
								UpdateOnMerge: false,
								Type:          "INT",
							},
							{
								Name:          "dept_stats",
								Type:          "text",
								Checks:        make([]pipeline.ColumnCheck, 0),
								Description:   "Department name",
								Upstreams:     []*pipeline.UpstreamColumn{{Column: "department", Table: "user_departments"}, {Column: "hire_date", Table: "users"}},
								UpdateOnMerge: false,
							},
						},
						Upstreams: []pipeline.Upstream{
							{Value: "users", Columns: []pipeline.DependsColumn{{Name: "manager_id"}, {Name: "name"}, {Name: "hire_date"}}},
							{Value: "user_departments", Columns: []pipeline.DependsColumn{{Name: "user_id"}, {Name: "department"}}},
						},
					},
					{
						Name: "users",
						Type: "pg.sql",
						Columns: []pipeline.Column{
							{Name: "id", Type: "integer", PrimaryKey: true, Description: "User ID"},
							{Name: "manager_id", Type: "integer", Description: "Manager's user ID"},
							{Name: "name", Type: "text", Description: "User's name"},
							{Name: "hire_date", Type: "date", Description: "Hire date"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_users",
						},
					},
					{
						Name: "user_departments",
						Type: "pg.sql",
						Columns: []pipeline.Column{
							{Name: "user_id", Type: "integer", Description: "User ID"},
							{Name: "department", Type: "text", Description: "Department name"},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM data_user_departments",
						},
					},
				},
			},
			want: nil,
		},
	}

	extractor := NewLineageExtractor(SQLParser)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, asset := range tt.pipeline.Assets {
				err := extractor.ColumnLineage(tt.pipeline, asset, make(map[string]bool))
				assertLineageError(t, err, tt.want)

				if tt.want == nil {
					if len(err.Issues) > 0 {
						t.Errorf("assertLineageError() error = %v, want nil", err)
					}
				}

				assertColumns(t, asset.Columns, tt.after.GetAssetByName(asset.Name).Columns)
				assertAssetExists(t, tt.after, asset)
			}
		})
	}
}

func assertLineageError(t *testing.T, got *LineageError, want error) {
	t.Helper()

	if want == nil {
		if len(got.Issues) > 0 {
			t.Errorf("assertLineageError() error = %v, want nil", got)
		}
		return
	}
}

func assertAssetExists(t *testing.T, afterPipeline *pipeline.Pipeline, asset *pipeline.Asset) {
	t.Helper()

	assetFound := afterPipeline.GetAssetByName(asset.Name)
	if assetFound == nil {
		t.Errorf("Asset %s not found in pipeline", asset.Name)
		return
	}

	if len(asset.Upstreams) == len(assetFound.Upstreams) {
		foundUpstreams := make(map[string]bool)

		for _, upstreamFound := range assetFound.Upstreams {
			for _, upstreamFoundCol := range upstreamFound.Columns {
				foundUpstreams[upstreamFoundCol.Name] = true
			}
		}

		for _, upstream := range asset.Upstreams {
			for _, upstreamFound := range upstream.Columns {
				if !foundUpstreams[upstreamFound.Name] {
					t.Errorf("Upstream %s not found in asset %s and column %s", upstreamFound.Name, assetFound.Name, upstream.Value)
				}
			}
		}
	} else {
		t.Errorf("Upstream count mismatch for asset %s: got %d, want %d",
			asset.Name, len(asset.Upstreams), len(assetFound.Upstreams))
	}

	if len(asset.Columns) != len(assetFound.Columns) {
		t.Errorf("Column count mismatch for asset %s: got %d, want %d",
			asset.Name, len(asset.Columns), len(assetFound.Columns))
		return
	}

	columnMap := make(map[string]pipeline.Column)
	for _, col := range asset.Columns {
		columnMap[col.Name] = col
	}

	assertColumns(t, assetFound.Columns, asset.Columns)
}

func assertColumns(t *testing.T, got, want []pipeline.Column) {
	t.Helper()

	if len(got) != len(want) {
		t.Errorf("Column count mismatch: got %d, want %d", len(got), len(want))
	}

	columnMap := make(map[string]pipeline.Column)
	for _, col := range want {
		columnMap[col.Name] = col
	}

	for _, col := range got {
		wantCol, exists := columnMap[col.Name]
		if !exists {
			t.Errorf("Unexpected column %s found", col.Name)
			continue
		}

		if col.Type != wantCol.Type {
			t.Errorf("Column %s type mismatch: got %s, want %s", col.Name, col.Type, wantCol.Type)
		}
		if col.PrimaryKey != wantCol.PrimaryKey {
			t.Errorf("Column %s primary key mismatch: got %v, want %v", col.Name, col.PrimaryKey, wantCol.PrimaryKey)
		}
		if col.Description != wantCol.Description {
			t.Errorf("Column %s description mismatch: got %s, want %s", col.Name, col.Description, wantCol.Description)
		}

		if len(col.Checks) != len(wantCol.Checks) {
			t.Errorf("Column %s checks mismatch: got %d, want %d", col.Name, len(col.Checks), len(wantCol.Checks))
		}
	}
}

func TestMergeColumnsAfterAppend(t *testing.T) {
	t.Parallel()
	source := &pipeline.Asset{Name: "src", Columns: []pipeline.Column{{Name: "ID", Type: "INT", PrimaryKey: true, Default: "42"}}}
	pl := &pipeline.Pipeline{Assets: []*pipeline.Asset{source}}
	require.Same(t, source, pl.GetAssetByName("src"))
	asset := &pipeline.Asset{Columns: []pipeline.Column{{Name: "Key"}, {Name: "KEY", Type: "TEXT"}}}
	result := &sqlparser.Lineage{Columns: []sqlparser.ColumnLineage{
		{Name: "New", Type: "UNKNOWN"},
		{Name: "key", Upstream: []sqlparser.UpstreamColumn{{Table: "src", Column: "id"}}},
		{Name: "NEW", Upstream: []sqlparser.UpstreamColumn{{Table: "src", Column: "ID"}}},
	}}
	require.NoError(t, NewLineageExtractor(SQLParser).processLineageColumns(pl, asset, result))
	require.Len(t, asset.Columns, 3)
	require.Equal(t, "Key", asset.Columns[0].Name)
	require.Equal(t, "INT", asset.Columns[0].Type)
	require.Equal(t, "TEXT", asset.Columns[1].Type)
	require.Equal(t, "New", asset.Columns[2].Name)
	require.Equal(t, "INT", asset.Columns[2].Type)
	require.False(t, asset.Columns[2].PrimaryKey)
	require.Empty(t, asset.Columns[2].Default)
	require.Equal(t, pipeline.Column{Name: "ID", Type: "INT", PrimaryKey: true, Default: "42"}, source.Columns[0])
}

func BenchmarkMergeLineageColumns(b *testing.B) {
	extractor := NewLineageExtractor(SQLParser)
	pl := &pipeline.Pipeline{}
	for _, width := range []int{1000, 4000} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			result := &sqlparser.Lineage{}
			for i := range width {
				result.Columns = append(result.Columns, sqlparser.ColumnLineage{Name: fmt.Sprintf("c%d", i), Type: "INT"})
			}
			for b.Loop() {
				asset := &pipeline.Asset{}
				if err := extractor.processLineageColumns(pl, asset, result); err != nil || len(asset.Columns) != width {
					b.Fatalf("merged %d columns: %v", len(asset.Columns), err)
				}
			}
		})
	}
}

func TestAddColumnToAsset(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		asset         *pipeline.Asset
		upstreamAsset *pipeline.Asset
		upstreamCol   *pipeline.Column
		after         *pipeline.Asset
		want          error
	}{
		{
			name: "the existing values should not be overridden",
			asset: &pipeline.Asset{
				Name: "test",
				ID:   "test",
				Upstreams: []pipeline.Upstream{
					{Value: "test2"},
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "Just a number"},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Just a test",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "id", Table: "test2"}},
			},
			upstreamAsset: &pipeline.Asset{
				Name: "test2",
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "Just a test"},
				},
			},
			after: &pipeline.Asset{
				Name: "test",
				ID:   "test",
				Type: "duckdb.sql",
				Upstreams: []pipeline.Upstream{
					{
						Value: "test2",
						Columns: []pipeline.DependsColumn{
							{Name: "id"},
						},
					},
				},
				Columns: []pipeline.Column{
					{
						Name:        "id",
						Type:        "integer",
						Description: "Just a number",
						Upstreams:   []*pipeline.UpstreamColumn{{Column: "id", Table: "test2"}},
					},
				},
			},
		},
		{
			name: "the existing values should not be overridden but the new column should be added",
			asset: &pipeline.Asset{
				Name: "test",
				ID:   "test",
				Upstreams: []pipeline.Upstream{
					{Value: "test2"},
				},
				Type: "duckdb.sql",
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer"},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Just a test",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "id", Table: "test2"}},
			},
			upstreamAsset: &pipeline.Asset{
				Name: "test2",
				Type: "duckdb.sql",
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "Just a test"},
				},
			},
			after: &pipeline.Asset{
				Name:      "test",
				ID:        "test",
				Upstreams: []pipeline.Upstream{{Value: "test2"}},
				Type:      "duckdb.sql",
				Columns: []pipeline.Column{
					{
						Name: "id", Type: "integer", Description: "Just a test", EntityAttribute: nil,
						Upstreams: []*pipeline.UpstreamColumn{{Column: "id", Table: "test2"}},
					},
				},
			},
		},
		{
			name: "the upstream column type should be changed",
			asset: &pipeline.Asset{
				Name: "test",
				Upstreams: []pipeline.Upstream{
					{Value: "test2"},
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "Just a number"},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "bigint",
				Description: "Just a test",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "id", Table: "test2"}},
			},
			upstreamAsset: &pipeline.Asset{
				Name: "test2",
				Columns: []pipeline.Column{
					{Name: "id", Type: "bigint", Description: "Just a test"},
				},
			},
			after: &pipeline.Asset{Name: "test", Upstreams: []pipeline.Upstream{{Value: "test2"}}, Type: "duckdb.sql", Columns: []pipeline.Column{{Name: "id", Type: "integer", Description: "Just a number", Upstreams: []*pipeline.UpstreamColumn{
				{Column: "id", Table: "test2"},
			}}}},
		},
		{
			name: "the new column should be added",
			asset: &pipeline.Asset{
				Name: "test",
				ID:   "test",
				Upstreams: []pipeline.Upstream{
					{Value: "test2"},
				},
				Columns: []pipeline.Column{},
			},
			upstreamCol: &pipeline.Column{
				Name:        "new_col",
				Type:        "string",
				Description: "New column",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "new_col", Table: "test2"}},
			},
			upstreamAsset: &pipeline.Asset{
				Name: "test2",
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "Just a test"},
					{Name: "new_col", Type: "string", Description: "New column"},
				},
			},
			after: &pipeline.Asset{
				Name:      "test",
				ID:        "test",
				Upstreams: []pipeline.Upstream{{Value: "test2"}},
				Type:      "duckdb.sql",
				Columns: []pipeline.Column{{Name: "new_col", Type: "string", Description: "New column", Upstreams: []*pipeline.UpstreamColumn{
					{Column: "new_col", Table: "test2"},
				}}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := indexColumns(test.asset).add(test.upstreamCol)
			if err != nil {
				t.Errorf("error adding column to asset: %v", err)
			}
			for _, col := range test.asset.Columns {
				upstreamCol := test.after.GetColumnWithName(col.Name)
				if upstreamCol == nil {
					t.Errorf("upstream column not found: %v", col.Name)
					continue
				}
				if col.Name != upstreamCol.Name {
					t.Errorf("upstream column mismatch name: %v %v", col.Name, upstreamCol.Name)
				}
				if col.Description != upstreamCol.Description {
					t.Errorf("upstream column mismatch description: %v %v", col.Description, upstreamCol.Description)
				}

				if col.Type != upstreamCol.Type {
					t.Errorf("upstream column mismatch type: %v %v", col.Type, upstreamCol.Type)
				}

				if len(upstreamCol.Upstreams) != len(col.Upstreams) {
					t.Errorf("upstream column mismatch upstreams: %v %v", col.Upstreams, upstreamCol.Upstreams)
				}
			}
		})
	}
}

func TestHandleExistingOrNewColumn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		asset       *pipeline.Asset
		upstreamCol *pipeline.Column
		existingCol *pipeline.Column
		want        *pipeline.Column
		wantErr     error
	}{
		{
			name: "update existing column with new upstream",
			asset: &pipeline.Asset{
				Name: "test_table",
				Columns: []pipeline.Column{
					{
						Name:        "id",
						Type:        "integer",
						Description: "Existing description",
						Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
					},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "bigint",
				Description: "New description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "new_id", Table: "new_table"}},
			},
			existingCol: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
			},
			want: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams: []*pipeline.UpstreamColumn{
					{Column: "old_id", Table: "old_table"},
					{Column: "new_id", Table: "new_table"},
				},
			},
			wantErr: nil,
		},
		{
			name: "update existing column with duplicate upstream",
			asset: &pipeline.Asset{
				Name: "test_table",
				Columns: []pipeline.Column{
					{
						Name:        "id",
						Type:        "integer",
						Description: "Existing description",
						Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
					},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "bigint",
				Description: "New description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
			},
			existingCol: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
			},
			want: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
			},
			wantErr: nil,
		},
		{
			name: "update existing column with multiple new upstreams",
			asset: &pipeline.Asset{
				Name: "test_table",
				Columns: []pipeline.Column{
					{
						Name:        "id",
						Type:        "integer",
						Description: "Existing description",
						Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
					},
				},
			},
			upstreamCol: &pipeline.Column{
				Name:        "id",
				Type:        "bigint",
				Description: "New description",
				Upstreams: []*pipeline.UpstreamColumn{
					{Column: "new_id1", Table: "new_table1"},
					{Column: "new_id2", Table: "new_table2"},
				},
			},
			existingCol: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams:   []*pipeline.UpstreamColumn{{Column: "old_id", Table: "old_table"}},
			},
			want: &pipeline.Column{
				Name:        "id",
				Type:        "integer",
				Description: "Existing description",
				Upstreams: []*pipeline.UpstreamColumn{
					{Column: "old_id", Table: "old_table"},
					{Column: "new_id1", Table: "new_table1"},
					{Column: "new_id2", Table: "new_table2"},
				},
			},
			wantErr: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.existingCol, &tt.asset.Columns[0])
			require.Equal(t, tt.wantErr, indexColumns(tt.asset).add(tt.upstreamCol))
			assert.EqualExportedValues(t, tt.want, &tt.asset.Columns[0])

			for _, wantUpstream := range tt.want.Upstreams {
				found := false
				for _, gotUpstream := range tt.asset.Columns[0].Upstreams {
					if gotUpstream.Column == wantUpstream.Column && gotUpstream.Table == wantUpstream.Table {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("Expected upstream {Column: %v, Table: %v} not found", wantUpstream.Column, wantUpstream.Table)
				}
			}
		})
	}
}

func TestUpdateExistingColumn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		existingCol *pipeline.Column
		upstreamCol *pipeline.Column
		want        *pipeline.Column
	}{
		{
			name: "empty existing column should be updated with upstream values",
			existingCol: &pipeline.Column{
				Name: "test_col",
			},
			upstreamCol: &pipeline.Column{
				Name:            "test_col",
				Description:     "Test description",
				Type:            "integer",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "test_entity"},
				UpdateOnMerge:   true,
			},
			want: &pipeline.Column{
				Name:            "test_col",
				Description:     "Test description",
				Type:            "integer",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "test_entity"},
				UpdateOnMerge:   true,
			},
		},
		{
			name: "existing values should not be overwritten",
			existingCol: &pipeline.Column{
				Name:            "test_col",
				Description:     "Existing description",
				Type:            "string",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "existing_entity"},
				UpdateOnMerge:   false,
			},
			upstreamCol: &pipeline.Column{
				Name:            "test_col",
				Description:     "New description",
				Type:            "integer",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "new_entity"},
				UpdateOnMerge:   true,
			},
			want: &pipeline.Column{
				Name:            "test_col",
				Description:     "Existing description",
				Type:            "string",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "existing_entity"},
				UpdateOnMerge:   true,
			},
		},
		{
			name: "partial existing values should be updated",
			existingCol: &pipeline.Column{
				Name:        "test_col",
				Description: "Existing description",
			},
			upstreamCol: &pipeline.Column{
				Name:            "test_col",
				Description:     "New description",
				Type:            "integer",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "new_entity"},
				UpdateOnMerge:   true,
			},
			want: &pipeline.Column{
				Name:            "test_col",
				Description:     "Existing description",
				Type:            "integer",
				EntityAttribute: &pipeline.EntityAttribute{Entity: "new_entity"},
				UpdateOnMerge:   true,
			},
		},
		{
			name: "tags should be appended when existing tags are present",
			existingCol: &pipeline.Column{
				Name: "test_col",
				Tags: []string{"existing_tag1", "existing_tag2"},
			},
			upstreamCol: &pipeline.Column{
				Name: "test_col",
				Tags: []string{"new_tag1", "existing_tag1", "new_tag2"},
			},
			want: &pipeline.Column{
				Name: "test_col",
				Tags: []string{"existing_tag1", "existing_tag2", "new_tag1", "new_tag2"},
			},
		},
		{
			name: "tags should be copied when existing tags are nil",
			existingCol: &pipeline.Column{
				Name: "test_col",
				Tags: nil,
			},
			upstreamCol: &pipeline.Column{
				Name: "test_col",
				Tags: []string{"tag1", "tag2", "tag3"},
			},
			want: &pipeline.Column{
				Name: "test_col",
				Tags: []string{"tag1", "tag2", "tag3"},
			},
		},
		{
			name: "domains should be appended when existing domains are present",
			existingCol: &pipeline.Column{
				Name:    "test_col",
				Domains: []string{"existing_domain1", "existing_domain2"},
			},
			upstreamCol: &pipeline.Column{
				Name:    "test_col",
				Domains: []string{"new_domain1", "existing_domain1", "new_domain2"},
			},
			want: &pipeline.Column{
				Name:    "test_col",
				Domains: []string{"existing_domain1", "existing_domain2", "new_domain1", "new_domain2"},
			},
		},
		{
			name: "domains should be copied when existing domains are nil",
			existingCol: &pipeline.Column{
				Name:    "test_col",
				Domains: nil,
			},
			upstreamCol: &pipeline.Column{
				Name:    "test_col",
				Domains: []string{"domain1", "domain2", "domain3"},
			},
			want: &pipeline.Column{
				Name:    "test_col",
				Domains: []string{"domain1", "domain2", "domain3"},
			},
		},
		{
			name: "owner should be copied when existing owner is empty",
			existingCol: &pipeline.Column{
				Name:  "test_col",
				Owner: "",
			},
			upstreamCol: &pipeline.Column{
				Name:  "test_col",
				Owner: "data_team",
			},
			want: &pipeline.Column{
				Name:  "test_col",
				Owner: "data_team",
			},
		},
		{
			name: "owner should not be overwritten when existing owner is present",
			existingCol: &pipeline.Column{
				Name:  "test_col",
				Owner: "existing_owner",
			},
			upstreamCol: &pipeline.Column{
				Name:  "test_col",
				Owner: "new_owner",
			},
			want: &pipeline.Column{
				Name:  "test_col",
				Owner: "existing_owner",
			},
		},
		{
			name: "complex scenario with all metadata fields",
			existingCol: &pipeline.Column{
				Name:        "test_col",
				Description: "Existing description",
				Type:        "string",
				Tags:        []string{"existing_tag"},
				Domains:     []string{"existing_domain"},
				Owner:       "existing_owner",
			},
			upstreamCol: &pipeline.Column{
				Name:          "test_col",
				Description:   "New description",
				Type:          "integer",
				Tags:          []string{"new_tag1", "existing_tag", "new_tag2"},
				Domains:       []string{"new_domain1", "existing_domain", "new_domain2"},
				Owner:         "new_owner",
				UpdateOnMerge: true,
			},
			want: &pipeline.Column{
				Name:          "test_col",
				Description:   "Existing description",
				Type:          "string",
				Tags:          []string{"existing_tag", "new_tag1", "new_tag2"},
				Domains:       []string{"existing_domain", "new_domain1", "new_domain2"},
				Owner:         "existing_owner",
				UpdateOnMerge: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			updateExistingColumn(tt.existingCol, tt.upstreamCol)

			if tt.existingCol.Description != tt.want.Description {
				t.Errorf("Description = %v, want %v", tt.existingCol.Description, tt.want.Description)
			}
			if tt.existingCol.Type != tt.want.Type {
				t.Errorf("Type = %v, want %v", tt.existingCol.Type, tt.want.Type)
			}
			if tt.existingCol.UpdateOnMerge != tt.want.UpdateOnMerge {
				t.Errorf("UpdateOnMerge = %v, want %v", tt.existingCol.UpdateOnMerge, tt.want.UpdateOnMerge)
			}
			if tt.existingCol.Owner != tt.want.Owner {
				t.Errorf("Owner = %v, want %v", tt.existingCol.Owner, tt.want.Owner)
			}

			// Check tags
			if len(tt.existingCol.Tags) != len(tt.want.Tags) {
				t.Errorf("Tags length = %v, want %v", len(tt.existingCol.Tags), len(tt.want.Tags))
			} else {
				for i, tag := range tt.existingCol.Tags {
					if tag != tt.want.Tags[i] {
						t.Errorf("Tags[%d] = %v, want %v", i, tag, tt.want.Tags[i])
					}
				}
			}

			// Check domains
			if len(tt.existingCol.Domains) != len(tt.want.Domains) {
				t.Errorf("Domains length = %v, want %v", len(tt.existingCol.Domains), len(tt.want.Domains))
			} else {
				for i, domain := range tt.existingCol.Domains {
					if domain != tt.want.Domains[i] {
						t.Errorf("Domains[%d] = %v, want %v", i, domain, tt.want.Domains[i])
					}
				}
			}

			if tt.want.EntityAttribute == nil {
				if tt.existingCol.EntityAttribute != nil {
					t.Errorf("EntityAttribute = %v, want nil", tt.existingCol.EntityAttribute)
				}
			} else {
				if tt.existingCol.EntityAttribute == nil {
					t.Errorf("EntityAttribute is nil, want %v", tt.want.EntityAttribute)
				} else if tt.existingCol.EntityAttribute.Entity != tt.want.EntityAttribute.Entity {
					t.Errorf("EntityAttribute.Name = %v, want %v", tt.existingCol.EntityAttribute.Entity, tt.want.EntityAttribute.Entity)
				}
			}
		})
	}
}

func TestUpdateExistingColumn_TypeDetail(t *testing.T) {
	t.Parallel()

	t.Run("type-detail metadata is copied when unset on the existing column", func(t *testing.T) {
		t.Parallel()

		existingCol := &pipeline.Column{Name: "amount"}
		upstreamCol := &pipeline.Column{
			Name:      "amount",
			Precision: ptrInt(10),
			Scale:     ptrInt(2),
			Length:    ptrInt(255),
			Collation: "en_US",
		}

		updateExistingColumn(existingCol, upstreamCol)

		require.Equal(t, 10, *existingCol.Precision)
		require.Equal(t, 2, *existingCol.Scale)
		require.Equal(t, 255, *existingCol.Length)
		require.Equal(t, "en_US", existingCol.Collation)
	})

	t.Run("existing type-detail metadata is not overwritten", func(t *testing.T) {
		t.Parallel()

		existingCol := &pipeline.Column{
			Name:      "amount",
			Precision: ptrInt(38),
			Scale:     ptrInt(9),
			Length:    ptrInt(64),
			Collation: "binary",
		}
		upstreamCol := &pipeline.Column{
			Name:      "amount",
			Precision: ptrInt(10),
			Scale:     ptrInt(2),
			Length:    ptrInt(255),
			Collation: "en_US",
		}

		updateExistingColumn(existingCol, upstreamCol)

		require.Equal(t, 38, *existingCol.Precision)
		require.Equal(t, 9, *existingCol.Scale)
		require.Equal(t, 64, *existingCol.Length)
		require.Equal(t, "binary", existingCol.Collation)
	})
}

func TestColumnIndexLookup(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Columns: []pipeline.Column{{Name: "Σ"}, {Name: "İ"}}}
	require.Same(t, &asset.Columns[0], indexColumns(asset).lookup("ς"))
	require.Nil(t, indexColumns(asset).lookup("i"))

	tests := []struct {
		name     string
		asset    *pipeline.Asset
		newCol   *pipeline.Column
		expected []pipeline.Column
	}{
		{
			name: "update existing column",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer", Description: "old description"},
					{Name: "name", Type: "string"},
				},
			},
			newCol: &pipeline.Column{
				Name:        "id",
				Type:        "bigint",
				Description: "new description",
			},
			expected: []pipeline.Column{
				{Name: "id", Type: "bigint", Description: "new description"},
				{Name: "name", Type: "string"},
			},
		},
		{
			name: "case insensitive column match",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{
					{Name: "ID", Type: "integer"},
					{Name: "name", Type: "string"},
				},
			},
			newCol: &pipeline.Column{
				Name: "id",
				Type: "bigint",
			},
			expected: []pipeline.Column{
				{Name: "id", Type: "bigint"},
				{Name: "name", Type: "string"},
			},
		},
		{
			name: "no matching column",
			asset: &pipeline.Asset{
				Columns: []pipeline.Column{
					{Name: "id", Type: "integer"},
					{Name: "name", Type: "string"},
				},
			},
			newCol: &pipeline.Column{
				Name: "age",
				Type: "integer",
			},
			expected: []pipeline.Column{
				{Name: "id", Type: "integer"},
				{Name: "name", Type: "string"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if col := indexColumns(tt.asset).lookup(tt.newCol.Name); col != nil {
				*col = *tt.newCol
			}

			if len(tt.asset.Columns) != len(tt.expected) {
				t.Errorf("got %d columns, want %d", len(tt.asset.Columns), len(tt.expected))
				return
			}

			for i, got := range tt.asset.Columns {
				want := tt.expected[i]
				if got.Name != want.Name {
					t.Errorf("column[%d].Name = %v, want %v", i, got.Name, want.Name)
				}
				if got.Type != want.Type {
					t.Errorf("column[%d].Type = %v, want %v", i, got.Type, want.Type)
				}
				if got.Description != want.Description {
					t.Errorf("column[%d].Description = %v, want %v", i, got.Description, want.Description)
				}
			}
		})
	}
}

func TestUpstreamExists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		upstreams   []*pipeline.UpstreamColumn
		newUpstream *pipeline.UpstreamColumn
		wantExists  bool
	}{
		{
			name: "exact match exists",
			upstreams: []*pipeline.UpstreamColumn{
				{Column: "id", Table: "users"},
				{Column: "name", Table: "profiles"},
			},
			newUpstream: &pipeline.UpstreamColumn{
				Column: "id",
				Table:  "users",
			},
			wantExists: true,
		},
		{
			name: "case insensitive match exists",
			upstreams: []*pipeline.UpstreamColumn{
				{Column: "ID", Table: "Users"},
				{Column: "name", Table: "profiles"},
			},
			newUpstream: &pipeline.UpstreamColumn{
				Column: "id",
				Table:  "users",
			},
			wantExists: true,
		},
		{
			name: "no match - different column",
			upstreams: []*pipeline.UpstreamColumn{
				{Column: "id", Table: "users"},
				{Column: "name", Table: "profiles"},
			},
			newUpstream: &pipeline.UpstreamColumn{
				Column: "age",
				Table:  "users",
			},
			wantExists: false,
		},
		{
			name: "no match - different table",
			upstreams: []*pipeline.UpstreamColumn{
				{Column: "id", Table: "users"},
				{Column: "name", Table: "profiles"},
			},
			newUpstream: &pipeline.UpstreamColumn{
				Column: "id",
				Table:  "employees",
			},
			wantExists: false,
		},
		{
			name:      "empty upstreams list",
			upstreams: []*pipeline.UpstreamColumn{},
			newUpstream: &pipeline.UpstreamColumn{
				Column: "id",
				Table:  "users",
			},
			wantExists: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := upstreamExists(tt.upstreams, tt.newUpstream)
			if got != tt.wantExists {
				t.Errorf("upstreamExists() = %v, want %v", got, tt.wantExists)
			}
		})
	}
}

func TestLineageError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pipeline *pipeline.Pipeline
		error    *LineageIssue
	}{
		{
			name: "parseLineageRecursive() error",
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{
						Name: "table1",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table2",
						},
						Upstreams: []pipeline.Upstream{{Value: "table2"}},
					},
					{
						Name: "table2",
						Type: "bq.sql",
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELECT * FROM table3",
						},
						Upstreams: []pipeline.Upstream{{Value: "table3"}},
					},
					{
						Name: "table3",
						Type: "bq.sql",
						Columns: []pipeline.Column{
							{Name: "id", Type: "int64", PrimaryKey: true, Description: "Just a number", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "name", Type: "str", Description: "Just a name", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
							{Name: "age", Type: "int64", Description: "Just an age", UpdateOnMerge: false, Checks: []pipeline.ColumnCheck{
								{Name: "not_null"},
							}},
						},
						ExecutableFile: pipeline.ExecutableFile{
							Content: "SELE*",
						},
					},
				},
			},
			error: &LineageIssue{
				Description: "Parse error: Required keyword: 'expression' missing for Mul. Line 1, Col: 5.\n  SELE\x1b[4m*\x1b[0m",
			},
		},
	}

	lineage := NewLineageExtractor(SQLParser)

	for _, tt := range tests {
		processedAssets := make(map[string]bool)
		issues := make([]*LineageIssue, 0)
		for _, asset := range tt.pipeline.Assets {
			got := lineage.ColumnLineage(tt.pipeline, asset, processedAssets)
			if got != nil {
				issues = append(issues, got.Issues...)
			}
		}

		if len(issues) == 0 {
			t.Errorf("expected errors, got zero issue")
		}
		for _, issue := range issues {
			assert.Contains(t, tt.error.Description, issue.Description)
		}
	}
}

func TestResolveUpstreamAsset(t *testing.T) {
	t.Parallel()

	foundPipeline := &pipeline.Pipeline{
		Assets: []*pipeline.Asset{
			{Name: "raw.users"},
			{Name: "Core.Orders"},
		},
	}
	// Trigger the internal name index that GetAssetByNameCaseInsensitive reads;
	// CreatePipelineFromPath does this in the real parse flow.
	foundPipeline.GetAssetByName("raw.users")
	extractor := NewLineageExtractor(nil).WithAssetDatabases(map[string]string{
		"raw.users":   "prod",
		"Core.Orders": "prod",
	})

	tests := []struct {
		name  string
		table string
		want  string // "" means external (nil)
	}{
		{"exact two-part", "raw.users", "raw.users"},
		{"case-insensitive two-part", "core.orders", "Core.Orders"},
		{"database-qualified resolves to canonical", "prod.raw.users", "raw.users"},
		{"database-qualified plus mixed case", "PROD.core.Orders", "Core.Orders"},
		{"wrong database stays external", "staging.raw.users", ""},
		{"unknown table stays external", "prod.raw.missing", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := extractor.resolveUpstreamAsset(foundPipeline, tt.table)
			if tt.want == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tt.want, got.Name)
		})
	}
}
