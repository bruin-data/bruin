//nolint:paralleltest
package sqlparser

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

// sharedSQLParser is initialized once in TestMain and reused across all tests.
var sharedSQLParser *SQLParser

func TestMain(m *testing.M) {
	var err error
	sharedSQLParser, err = NewSQLParserCached()
	if err != nil {
		log.Fatalf("failed to create shared SQL parser: %v", err)
	}
	if err := sharedSQLParser.Start(); err != nil {
		log.Fatalf("failed to start shared SQL parser: %v", err)
	}

	code := m.Run()

	sharedSQLParser.Close()
	os.Exit(code)
}

func TestSQLParserCloseResetsStarted(t *testing.T) {
	parser := &SQLParser{started: true}

	require.NoError(t, parser.Close())
	require.False(t, parser.started)
	require.NoError(t, parser.Close())
}

func TestGetLineageForRunner(t *testing.T) {
	lineage := sharedSQLParser

	tests := []struct {
		name    string
		sql     string
		dialect string
		schema  Schema
		want    *Lineage
		wantErr bool
	}{
		{
			name: "nested subqueries",
			sql: `
		    select *
		    from table1
		    join (
		        select *
		        from (
		            select *
		            from table2
		        ) t2
		    ) t3
		        using(a)
		`,
			schema: Schema{
				"table1": {"a": "str", "b": "int64"},
				"table2": {"a": "str", "c": "int64"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "a",
						Upstream: []UpstreamColumn{
							{Column: "a", Table: "table1"},
							{Column: "a", Table: "table2"},
						},
						Type: "TEXT",
					},
					{
						Name: "b",
						Upstream: []UpstreamColumn{
							{Column: "b", Table: "table1"},
						},
						Type: "BIGINT",
					},
					{
						Name: "c",
						Upstream: []UpstreamColumn{
							{Column: "c", Table: "table2"},
						},
						Type: "BIGINT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "a",
						Upstream: []UpstreamColumn{
							{
								Column: "a",
								Table:  "table1",
							},
							{
								Column: "a",
								Table:  "table2",
							},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "case-when",
			sql: `
				SELECT
					items.item_id as item_id,
					CASE
						WHEN price > 1000 AND t2.somecol < 250 THEN 'high'
						WHEN price > 100 THEN 'medium'
						ELSE 'low'
					END as price_category
				FROM items
					JOIN orders as t2 on items.item_id = t2.item_id
				WHERE in_stock = true
			`,
			schema: Schema{
				"items":  {"item_id": "str", "price": "int64", "in_stock": "bool"},
				"orders": {"item_id": "str", "somecol": "int64"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "item_id",
						Upstream: []UpstreamColumn{
							{Column: "item_id", Table: "items"},
						},
						Type: "TEXT",
					},
					{
						Name: "price_category",
						Upstream: []UpstreamColumn{
							{Column: "price", Table: "items"},
							{Column: "somecol", Table: "orders"},
						},
						Type: "VARCHAR",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "in_stock",
						Upstream: []UpstreamColumn{
							{
								Column: "in_stock",
								Table:  "items",
							},
						},
						Type: "",
					},
					{
						Name: "item_id",
						Upstream: []UpstreamColumn{
							{
								Column: "item_id",
								Table:  "items",
							},
							{
								Column: "item_id",
								Table:  "orders",
							},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "simple join",
			sql: `
				SELECT t1.col1, t2.col2
				FROM table1 t1
				JOIN table2 t2 ON t1.id = t2.id
			`,
			schema: Schema{
				"table1": {"id": "str", "col1": "int64"},
				"table2": {"id": "str", "col2": "int64"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "col1",
						Upstream: []UpstreamColumn{
							{Column: "col1", Table: "table1"},
						},
						Type: "BIGINT",
					},
					{
						Name: "col2",
						Upstream: []UpstreamColumn{
							{Column: "col2", Table: "table2"},
						},
						Type: "BIGINT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{
								Column: "id",
								Table:  "table1",
							},
							{
								Column: "id",
								Table:  "table2",
							},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "aggregate function",
			sql: `
				SELECT customer_id as cid, COUNT(order_id) as order_count
				FROM orders
				GROUP BY customer_id
			`,
			schema: Schema{
				"orders": {"customer_id": "str", "order_id": "int64"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "cid",
						Upstream: []UpstreamColumn{
							{Column: "customer_id", Table: "orders"},
						},
						Type: "TEXT",
					},
					{
						Name: "order_count",
						Upstream: []UpstreamColumn{
							{Column: "order_id", Table: "orders"},
						},
						Type: "BIGINT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "customer_id",
						Upstream: []UpstreamColumn{
							{
								Column: "customer_id",
								Table:  "orders",
							},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "subquery in select",
			sql: `
				SELECT
					emp_id,
					(SELECT AVG(salary) FROM salaries WHERE salaries.emp_id = employees.emp_id) as avg_salary
				FROM employees
			`,
			schema: Schema{
				"employees": {"emp_id": "str"},
				"salaries":  {"emp_id": "str", "salary": "int64"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "avg_salary",
						Upstream: []UpstreamColumn{
							{Column: "salary", Table: "salaries"},
						},
						Type: "DOUBLE",
					},
					{
						Name: "emp_id",
						Upstream: []UpstreamColumn{
							{Column: "emp_id", Table: "employees"},
						},
						Type: "TEXT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "emp_id",
						Upstream: []UpstreamColumn{
							{Column: "emp_id", Table: "employees"},
							{Column: "emp_id", Table: "salaries"},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "union all",
			sql: `
				SELECT id, name FROM customers
				UNION ALL
				SELECT id, name FROM employees
			`,
			schema: Schema{
				"customers": {"id": "str", "name": "str"},
				"employees": {"id": "str", "name": "str"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{Column: "id", Table: "customers"},
							{Column: "id", Table: "employees"},
						},
						Type: "TEXT",
					},
					{
						Name: "name",
						Upstream: []UpstreamColumn{
							{Column: "name", Table: "customers"},
							{Column: "name", Table: "employees"},
						},
						Type: "TEXT",
					},
				},
				NonSelectedColumns: []ColumnLineage{},
			},
		},
		{
			name: "self join",
			sql: `
				SELECT e1.id, e2.manager_id
				FROM employees e1
				JOIN employees e2 ON e1.manager_id = e2.id
			`,
			schema: Schema{
				"employees": {"id": "str", "manager_id": "str"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{Column: "id", Table: "employees"},
						},
						Type: "TEXT",
					},
					{
						Name: "manager_id",
						Upstream: []UpstreamColumn{
							{Column: "manager_id", Table: "employees"},
						},
						Type: "TEXT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{
								Column: "id",
								Table:  "employees",
							},
						},
						Type: "",
					},
					{
						Name: "manager_id",
						Upstream: []UpstreamColumn{
							{
								Column: "manager_id",
								Table:  "employees",
							},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "complex case-when",
			sql: `
		SELECT
			sales.id,
			CASE
				WHEN sales.amount > 500 THEN 'large'
				WHEN sales.amount > 100 THEN 'medium'
				ELSE 'small'
			END as sale_size,
			CASE
				WHEN regions.name = 'North' THEN 'N'
				WHEN regions.name = 'South' THEN 'S'
				ELSE 'Other'
			END as region_abbr,
		    'fixed' as fixed
		FROM sales
		JOIN regions ON sales.region_id = regions.id
			`,
			schema: Schema{
				"sales":   {"id": "str", "amount": "int64", "region_id": "str"},
				"regions": {"id": "str", "name": "str"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name:     "fixed",
						Upstream: []UpstreamColumn{},
						Type:     "VARCHAR",
					},
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{Column: "id", Table: "sales"},
						},
						Type: "TEXT",
					},
					{
						Name: "region_abbr",
						Upstream: []UpstreamColumn{
							{Column: "name", Table: "regions"},
						},
						Type: "VARCHAR",
					},
					{
						Name: "sale_size",
						Upstream: []UpstreamColumn{
							{Column: "amount", Table: "sales"},
						},
						Type: "VARCHAR",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "id",
						Upstream: []UpstreamColumn{
							{Column: "id", Table: "regions"},
						},
					},
					{
						Name: "region_id",
						Upstream: []UpstreamColumn{
							{Column: "region_id", Table: "sales"},
						},
					},
				},
			},
		},
		{
			name: "cte",
			sql: `with t1 as (
				select *
				from table1
				join table2
					using(a)
			),
			t2 as (
				select *
				from table2
				left join table1
					using(a)
			)
			select t1.*, t2.b as b2, t2.c as c2, now() as updated_at
			from t1
			join t2
				using(a)`,
			schema: Schema{
				"table1": {"a": "str", "b": "int64"},
				"table2": {"a": "str", "c": "str"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "a",
						Upstream: []UpstreamColumn{
							{Column: "a", Table: "table1"},
							{Column: "a", Table: "table2"},
						},
						Type: "TEXT",
					},
					{
						Name: "b",
						Upstream: []UpstreamColumn{
							{Column: "b", Table: "table1"},
						},
						Type: "BIGINT",
					},
					{
						Name: "b2",
						Upstream: []UpstreamColumn{
							{Column: "b", Table: "table1"},
						},
						Type: "BIGINT",
					},
					{
						Name: "c",
						Upstream: []UpstreamColumn{
							{Column: "c", Table: "table2"},
						},
						Type: "TEXT",
					},
					{
						Name: "c2",
						Upstream: []UpstreamColumn{
							{Column: "c", Table: "table2"},
						},
						Type: "TEXT",
					},
					{
						Name:     "updated_at",
						Upstream: []UpstreamColumn{},
						Type:     "UNKNOWN",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "a",
						Upstream: []UpstreamColumn{
							{Column: "a", Table: "table1"},
							{Column: "a", Table: "table2"},
						},
						Type: "",
					},
				},
			},
		},
		{
			name:    "snowflake cte",
			dialect: "snowflake",
			sql: `WITH ufd AS (
    SELECT
        user_id,
        MIN(date_utc) as my_date_col
    FROM fact.some_daily_metrics
    GROUP BY 1
),
user_retention AS (
    SELECT
        d.user_id,
        MAX(CASE WHEN DATEDIFF(day, f.my_date_col, d.date_utc) = 1 THEN 1 ELSE 0 END) as some_day1_metric,
    FROM fact.some_daily_metrics d
    INNER JOIN ufd f ON d.user_id = f.user_id
    GROUP BY 1
)
SELECT
    d.user_id, 
    DATEDIFF(day, MAX(d.date_utc), CURRENT_DATE()) as recency,
    COUNT(DISTINCT d.date_utc) as active_days, 
    MIN_BY(d.first_device_type, d.first_activity_timestamp) as first_device_type, 
    AVG(NULLIF(d.estimated_session_duration, 0)) as avg_session_duration, 
    SUM(d.event_start) as total_event_start, 
    MAX(r.some_day1_metric) as some_day1_metric, 
    case when sum(d.event_start) > 0 then 'Player' else 'Visitor' end as user_type, 
FROM fact.some_daily_metrics d
LEFT JOIN user_retention r ON d.user_id = r.user_id
GROUP BY 1`,
			schema: Schema{
				"fact.some_daily_metrics": {
					"user_id":                    "integer",
					"date_utc":                   "date",
					"first_device_type":          "string",
					"first_activity_timestamp":   "timestamp",
					"estimated_session_duration": "float",
					"event_start":                "integer",
				},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name: "ACTIVE_DAYS",
						Upstream: []UpstreamColumn{
							{Column: "DATE_UTC", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "BIGINT",
					},
					{
						Name: "AVG_SESSION_DURATION",
						Upstream: []UpstreamColumn{
							{Column: "ESTIMATED_SESSION_DURATION", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "DOUBLE",
					},
					{
						Name: "FIRST_DEVICE_TYPE",
						Upstream: []UpstreamColumn{
							{Column: "FIRST_ACTIVITY_TIMESTAMP", Table: "FACT.SOME_DAILY_METRICS"},
							{Column: "FIRST_DEVICE_TYPE", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "TEXT",
					},
					{
						Name: "RECENCY",
						Upstream: []UpstreamColumn{
							{Column: "DATE_UTC", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "INT",
					},
					{
						Name: "SOME_DAY1_METRIC",
						Upstream: []UpstreamColumn{
							{Column: "DATE_UTC", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "INT",
					},
					{
						Name: "TOTAL_EVENT_START",
						Upstream: []UpstreamColumn{
							{Column: "EVENT_START", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "BIGINT",
					},
					{
						Name: "USER_ID",
						Upstream: []UpstreamColumn{
							{Column: "USER_ID", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "INT",
					},
					{
						Name: "USER_TYPE",
						Upstream: []UpstreamColumn{
							{Column: "EVENT_START", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "VARCHAR",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "USER_ID",
						Upstream: []UpstreamColumn{
							{Column: "USER_ID", Table: "FACT.SOME_DAILY_METRICS"},
						},
						Type: "",
					},
				},
			},
		},
		{
			name:    "case insensitive schema matching",
			dialect: "bigquery",
			sql:     `SELECT t.Name, count(*) as c FROM raw.Teams t GROUP BY 1`,
			schema: Schema{
				"raw.teams": {
					"Name": "STRING",
					"Id":   "INTEGER",
				},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{
						Name:     "c",
						Upstream: []UpstreamColumn{},
						Type:     "BIGINT",
					},
					{
						Name: "name",
						Upstream: []UpstreamColumn{
							{Column: "name", Table: "raw.Teams"},
						},
						Type: "TEXT",
					},
				},
				NonSelectedColumns: []ColumnLineage{
					{
						Name: "name",
						Upstream: []UpstreamColumn{
							{Column: "name", Table: "raw.Teams"},
						},
						Type: "",
					},
				},
			},
		},
		{
			name: "using column from the one joined table with unknown columns",
			sql: `
			WITH latest AS (
				SELECT p.updated_at, asset, m.model_name, p.value, LAG(p.value) OVER (PARTITION BY asset ORDER BY p.updated_at) AS lag
				FROM predictions p
				JOIN runs r ON r.run_id = p.run_id
				JOIN models m USING (model_id)
			)
			SELECT * FROM latest
			`,
			dialect: "bigquery",
			schema: Schema{
				"predictions": {"updated_at": "timestamp", "asset": "str", "value": "float64", "run_id": "str"},
				"models":      {"model_id": "str", "model_name": "str"},
			},
			want: &Lineage{
				Columns: []ColumnLineage{
					{Name: "asset", Upstream: []UpstreamColumn{{Column: "asset", Table: "predictions"}}, Type: "TEXT"},
					{Name: "lag", Upstream: []UpstreamColumn{
						{Column: "asset", Table: "predictions"},
						{Column: "updated_at", Table: "predictions"},
						{Column: "value", Table: "predictions"},
					}, Type: "DOUBLE"},
					{Name: "model_name", Upstream: []UpstreamColumn{{Column: "model_name", Table: "models"}}, Type: "TEXT"},
					{Name: "updated_at", Upstream: []UpstreamColumn{{Column: "updated_at", Table: "predictions"}}, Type: "TIMESTAMPTZ"},
					{Name: "value", Upstream: []UpstreamColumn{{Column: "value", Table: "predictions"}}, Type: "DOUBLE"},
				},
				NonSelectedColumns: []ColumnLineage{
					{Name: "model_id", Upstream: []UpstreamColumn{{Column: "model_id", Table: "models"}, {Column: "model_id", Table: "runs"}}, Type: ""},
					{Name: "run_id", Upstream: []UpstreamColumn{{Column: "run_id", Table: "predictions"}, {Column: "run_id", Table: "runs"}}, Type: ""},
				},
			},
		},
	}

	for _, tt := range tests { //nolint
		t.Run(tt.name, func(t *testing.T) {
			got, err := lineage.ColumnLineage(tt.sql, tt.dialect, tt.schema)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want.Columns, got.Columns)
			require.Equal(t, tt.want.NonSelectedColumns, got.NonSelectedColumns)
			require.Equal(t, []string{}, got.Errors)
		})
	}
}

func TestSqlParser_GetTables(t *testing.T) {
	s := sharedSQLParser

	tests := []struct {
		name    string
		sql     string
		want    []string
		wantErr bool
	}{
		{
			name: "nested subqueries",
			sql: `
            select *
            from table1
            join (
                select *
                from (
                    select *
                    from table2
                ) t2
            ) t3
                using(a)
        `,
			want: []string{"table1", "table2"},
		},
		{
			name: "nested subqueries with repeated aliases",
			sql: `
					select *
			from table1
			join (
				select *
				from (
					select *
					from table2
				) t2
			) t2
				using(a)
			join (
				select *
				from (
					select *
					from table3
				) t2
			) t3
				using(b)`,
			want: []string{"table1", "table2", "table3"},
		},
		{
			name: "unions",
			sql: `
					select * from table1
        union all
        select * from table2
        union all
        select * from table3`,
			want: []string{"table1", "table2", "table3"},
		},
		{
			name: "multiple nested joins",
			sql: `with t1 as (
        select *
        from table1
        join table2
            using(a)
    ),
    t2 as (
        select *
        from table2
        left join table1
            using(a)
    )
    select t1.*, t2.b as b2, t2.c as c2
    from t1
    join t2
        using(a)`,
			want: []string{"table1", "table2"},
		},
		{
			name: "multiple joins",
			sql: `SELECT *
from raw.Bookings as bookings
    inner join raw.Sessions as sessions on bookings.SessionId = sessions.Id
    inner join dashboard.users as coaches on Coaches.Id = bookings.CoachId
    inner join raw.Languages as languages on bookings.LanguageId = languages.Id
    inner join raw.Programmes as programmes on Bookings.ProgrammeId = Programmes.Id
    inner join dashboard.organizations as organizations on Programmes.OrganizationId = Organizations.Id
    left join dashboard.users as users on Users.Id = bookings.UserId
    left join raw.Teams teams on teams.Id = bookings.TeamId`,
			want: []string{
				"dashboard.organizations",
				"dashboard.users",
				"raw.Bookings",
				"raw.Languages",
				"raw.Programmes",
				"raw.Sessions",
				"raw.Teams",
			},
		},
		{
			name: "transaction",
			sql: `BEGIN TRANSACTION;
DROP TABLE IF EXISTS public.example; 
CREATE TABLE public.example AS SELECT 1 as id, 'Spain' as country, 'Juan' as name
union all
SELECT 2 as id, 'Germany' as country, 'Markus' as name
union all
SELECT 3 as id, 'France' as country, 'Antoine' as name
union all
SELECT 4 as id, 'Poland' as country, 'Franciszek' as name;
COMMIT;`,
			want: []string{
				"public.example",
			},
		},
	}

	for _, tt := range tests { //nolint
		t.Run(tt.name, func(t *testing.T) {
			got, err := s.UsedTables(tt.sql, "bigquery")
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.want, got)
		})
	}
}

func TestSqlParser_RenameTables(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		tableMappings map[string]string
		want          string
		wantErr       bool
	}{
		{
			name:  "simple select should get an alias if table names are different",
			query: `SELECT * FROM items`,
			tableMappings: map[string]string{
				"items": "new_items",
			},
			want: "SELECT * FROM new_items AS items",
		},
		{
			name:  "simple select, just change schema name",
			query: `SELECT * FROM raw.items`,
			tableMappings: map[string]string{
				"raw.items": "raw_dev.items",
			},
			want: "SELECT * FROM raw_dev.items",
		},
		{
			name:  "simple single table select",
			query: `SELECT * FROM items`,
			tableMappings: map[string]string{
				"items": "t1",
			},
			want: "SELECT * FROM t1 AS items",
		},
		{
			name:  "multi table with schemas",
			query: `SELECT * FROM raw.items join raw.orders on items.item_id = orders.item_id`,
			tableMappings: map[string]string{
				"raw.items": "t1",
				"orders":    "raw_dev.t2",
			},
			want: "SELECT * FROM t1 AS items JOIN raw_dev.t2 AS orders ON items.item_id = orders.item_id",
		},
		{
			name:  "multiple queries",
			query: `DELETE FROM raw.items WHERE item_id = 1; SELECT * FROM raw.items join raw.orders on items.item_id = orders.item_id`,
			tableMappings: map[string]string{
				"raw.items": "t1",
				"orders":    "raw_dev.t2",
			},
			want: "DELETE FROM t1 AS items WHERE item_id = 1; SELECT * FROM t1 AS items JOIN raw_dev.t2 AS orders ON items.item_id = orders.item_id",
		},
		{
			name: "table name in select",
			query: `
             SELECT
                 items.item_id as item_id,
                 CASE
                     WHEN price > 1000 AND t2.somecol < 250 THEN 'high'
                     WHEN price > 100 THEN 'medium'
                     ELSE 'low'
                 END as price_category
             FROM raw.items
             JOIN raw.orders as t2 on items.item_id = t2.item_id
             WHERE in_stock = true
         `,
			tableMappings: map[string]string{
				"raw.items":  "t1",
				"raw.orders": "raw_dev.orders",
			},
			want: "SELECT items.item_id AS item_id, CASE WHEN price > 1000 AND t2.somecol < 250 THEN 'high' WHEN price > 100 THEN 'medium' ELSE 'low' END AS price_category FROM t1 AS items JOIN raw_dev.orders AS t2 ON items.item_id = t2.item_id WHERE in_stock = TRUE",
		},
		{
			name: "subquery",
			query: `
             SELECT
                 emp_id,
                 (SELECT AVG(salary) FROM raw.salaries WHERE salaries.emp_id = employees.emp_id) as avg_salary
             FROM raw.employees
         `,
			tableMappings: map[string]string{
				"raw.salaries":  "raw_dev.salaries",
				"raw.employees": "raw_dev.employees",
			},
			want: "SELECT emp_id, (SELECT AVG(salary) FROM raw_dev.salaries WHERE salaries.emp_id = employees.emp_id) AS avg_salary FROM raw_dev.employees",
		},
		{
			name: "complex ctes",
			query: `
WITH ufd AS (
    SELECT
        user_id,
        MIN(date_utc) as my_date_col
    FROM fact.some_other_table
    GROUP BY 1
),
user_retention AS (
    SELECT
        d.user_id,
        MAX(CASE WHEN DATEDIFF(day, f.my_date_col, d.date_utc) = 1 THEN 1 ELSE 0 END) as some_day1_metric,
    FROM fact.some_daily_metrics d
    INNER JOIN ufd f ON d.user_id = f.user_id
    GROUP BY 1
)
SELECT
    d.user_id,
    DATEDIFF(day, MAX(d.date_utc), CURRENT_DATE()) as recency,
    COUNT(DISTINCT d.date_utc) as active_days,
    MIN_BY(d.first_device_type, d.first_activity_timestamp) as first_device_type,
    AVG(NULLIF(d.estimated_session_duration, 0)) as avg_session_duration,
    SUM(d.event_start) as total_event_start,
    MAX(r.some_day1_metric) as some_day1_metric,
    case when sum(d.event_start) > 0 then 'Player' else 'Visitor' end as user_type,
FROM fact.some_daily_metrics d
LEFT JOIN user_retention r ON d.user_id = r.user_id
GROUP BY 1`,
			tableMappings: map[string]string{
				"fact.some_daily_metrics": "fact_dev.some_daily_metrics",
				"fact.some_other_table":   "fact_dev.some_other_table",
			},
			want: "WITH ufd AS (SELECT user_id, MIN(date_utc) AS my_date_col FROM fact_dev.some_other_table GROUP BY 1), user_retention AS (SELECT d.user_id, MAX(CASE WHEN DATE_DIFF(day, f.my_date_col, d.date_utc) = 1 THEN 1 ELSE 0 END) AS some_day1_metric FROM fact_dev.some_daily_metrics AS d INNER JOIN ufd AS f ON d.user_id = f.user_id GROUP BY 1) SELECT d.user_id, DATE_DIFF(day, MAX(d.date_utc)) AS recency, COUNT(DISTINCT d.date_utc) AS active_days, MIN_BY(d.first_device_type, d.first_activity_timestamp) AS first_device_type, AVG(NULLIF(d.estimated_session_duration, 0)) AS avg_session_duration, SUM(d.event_start) AS total_event_start, MAX(r.some_day1_metric) AS some_day1_metric, CASE WHEN sum(d.event_start) > 0 THEN 'Player' ELSE 'Visitor' END AS user_type FROM fact_dev.some_daily_metrics AS d LEFT JOIN user_retention AS r ON d.user_id = r.user_id GROUP BY 1",
		},
		{
			name: "cte with similar names",
			query: `
with
t1 as
(
	select t1.col1, col2
	from raw.table1 as t1
),
t2 as
(
	select t2.col1, col3
	from raw.table1 t2
),
t3 as
(
	select table1.col1, col3
	from raw.table1
)
select *
from t1
join t2
	using(col1)
        `,
			tableMappings: map[string]string{
				"raw.table1": "raw_dev.table1",
			},
			want: "WITH t1 AS (SELECT t1.col1, col2 FROM raw_dev.table1 AS t1), t2 AS (SELECT t2.col1, col3 FROM raw_dev.table1 AS t2), t3 AS (SELECT table1.col1, col3 FROM raw_dev.table1) SELECT * FROM t1 JOIN t2 USING (col1)",
		},
		{
			name:  `SELECT from unnest`,
			query: "SELECT d FROM `raw.mytable` join unnest(json_extract_array(values.domains)) as d",
			tableMappings: map[string]string{
				"raw.mytable": "raw_dev.mytable",
			},
			want: "SELECT d FROM `raw_dev.mytable` CROSS JOIN UNNEST(JSON_EXTRACT_ARRAY(values.domains, '$')) AS d",
		},
	}

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for _, tt := range tests { //nolint
				t.Run(tt.name, func(t *testing.T) {
					got, err := parser.parser.RenameTables(tt.query, "bigquery", tt.tableMappings)
					if tt.wantErr {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}

					require.Equal(t, tt.want, got)
				})
			}
		})
	}
}

func TestSqlParser_RenameTables_TSQL_ThreePartNames(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		tableMappings map[string]string
		want          string
	}{
		{
			name:  "3-part name schema rewrite",
			query: "SELECT * FROM mydb.myschema.mytable",
			tableMappings: map[string]string{
				"mydb.myschema.mytable": "mydb.dev_myschema.mytable",
			},
			want: "SELECT * FROM mydb.dev_myschema.mytable",
		},
		{
			name:  "3-part name schema rewrite with join",
			query: "SELECT * FROM db1.schema1.table1 t1 JOIN db1.schema2.table2 t2 ON t1.id = t2.id",
			tableMappings: map[string]string{
				"db1.schema1.table1": "db1.dev_schema1.table1",
				"db1.schema2.table2": "db1.dev_schema2.table2",
			},
			want: "SELECT * FROM db1.dev_schema1.table1 AS t1 JOIN db1.dev_schema2.table2 AS t2 ON t1.id = t2.id",
		},
		{
			name:  "3-part name partial rewrite only rewrites mapped tables",
			query: "SELECT * FROM db1.schema1.table1 t1 JOIN db2.schema2.table2 t2 ON t1.id = t2.id",
			tableMappings: map[string]string{
				"db1.schema1.table1": "db1.dev_schema1.table1",
			},
			want: "SELECT * FROM db1.dev_schema1.table1 AS t1 JOIN db2.schema2.table2 AS t2 ON t1.id = t2.id",
		},
		{
			name:  "mix of 2-part and 3-part name rewrites",
			query: "SELECT * FROM mydb.myschema.mytable t1 JOIN otherschema.othertable t2 ON t1.id = t2.id",
			tableMappings: map[string]string{
				"mydb.myschema.mytable":  "mydb.dev_myschema.mytable",
				"otherschema.othertable": "dev_otherschema.othertable",
			},
			want: "SELECT * FROM mydb.dev_myschema.mytable AS t1 JOIN dev_otherschema.othertable AS t2 ON t1.id = t2.id",
		},
		{
			name:  "2-part mapping does not strip catalog from 3-part SQL reference",
			query: "SELECT * FROM mydb.myschema.mytable",
			tableMappings: map[string]string{
				"myschema.mytable": "dev_myschema.mytable",
			},
			want: "SELECT * FROM mydb.dev_myschema.mytable",
		},
	}

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for _, tt := range tests { //nolint
				t.Run(tt.name, func(t *testing.T) {
					got, err := parser.parser.RenameTables(tt.query, "tsql", tt.tableMappings)
					require.NoError(t, err)
					require.Equal(t, tt.want, got)
				})
			}
		})
	}
}

func TestSqlParser_AddLimit(t *testing.T) { //nolint
	tests := []struct {
		name     string
		query    string
		limit    int
		dialect  string
		expected string
		wantErr  bool
	}{
		{
			name:     "complex query with joins",
			query:    "SELECT a.*, b.name FROM table_a AS a JOIN table_b AS b ON a.id = b.id",
			limit:    15,
			dialect:  "snowflake",
			expected: "SELECT a.*, b.name FROM table_a AS a JOIN table_b AS b ON a.id = b.id LIMIT 15",
		},
		{
			name:    "invalid SQL query",
			query:   "SELECT * FROM",
			limit:   10,
			dialect: "snowflake",
			wantErr: true,
		},
		{
			name:     "simple query with convert timezone",
			query:    "SELECT CONVERT_TIMEZONE('CET', '2025-05-20T00:00:00Z')",
			limit:    10,
			dialect:  "snowflake",
			expected: "SELECT CONVERT_TIMEZONE('CET', '2025-05-20T00:00:00Z') LIMIT 10",
		},
		{
			name:     "query with existing limit",
			query:    "SELECT id, name FROM users LIMIT 20",
			limit:    5,
			dialect:  "bigquery",
			expected: "SELECT id, name FROM users LIMIT 5",
		},
		{
			name:     "query with empty dialect",
			query:    "SELECT id, name FROM users LIMIT 20",
			limit:    5,
			dialect:  "",
			expected: "SELECT id, name FROM users LIMIT 5",
		},
		{
			// Regression for https://github.com/bruin-data/bruin/issues/2239:
			// Generic dialects can uppercase function names, which breaks
			// ClickHouse (case-sensitive function lookup).
			// Round-tripping with the clickhouse dialect must preserve the
			// original camelCase function names.
			name:     "clickhouse dialect preserves camelCase function names",
			query:    "SELECT toFloat64(amount_col) AS amount FROM my_db.my_table",
			limit:    2,
			dialect:  "clickhouse",
			expected: "SELECT toFloat64(amount_col) AS amount FROM my_db.my_table LIMIT 2",
		},
	}

	parser := sharedSQLParser

	for _, tt := range tests { //nolint
		t.Run(tt.name, func(t *testing.T) {
			got, err := parser.AddLimit(tt.query, tt.limit, tt.dialect)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, got)
			}
		})
	}
}

func TestSqlParser_PrependCTEs(t *testing.T) { //nolint
	parser := sharedSQLParser

	t.Run("prepends a cte to a plain select", func(t *testing.T) {
		got, err := parser.PrependCTEs("SELECT id FROM orders", "duckdb", []CTE{
			{Name: "orders", Query: "SELECT 1 AS id"},
		})
		require.NoError(t, err)
		require.Contains(t, got, "orders AS (")
		require.Contains(t, got, "SELECT 1 AS id")
		// The result is one statement that still reads from orders (now the CTE).
		require.Contains(t, got, "FROM orders")
		require.Equal(t, 1, strings.Count(got, "SELECT id FROM orders"))
	})

	t.Run("prepends before an existing WITH so existing CTEs can reference it", func(t *testing.T) {
		got, err := parser.PrependCTEs("WITH e AS (SELECT id FROM orders) SELECT * FROM e", "duckdb", []CTE{
			{Name: "orders", Query: "SELECT 1 AS id"},
		})
		require.NoError(t, err)
		require.Less(t, strings.Index(got, "orders AS ("), strings.Index(got, "e AS ("),
			"the prepended fixture CTE must be defined before the existing CTE that references it")
	})

	t.Run("keeps multiple ctes in the given order", func(t *testing.T) {
		got, err := parser.PrependCTEs("SELECT * FROM a JOIN b ON a.id = b.id", "duckdb", []CTE{
			{Name: "a", Query: "SELECT 1 AS id"},
			{Name: "b", Query: "SELECT 1 AS id"},
		})
		require.NoError(t, err)
		require.Less(t, strings.Index(got, "a AS ("), strings.Index(got, "b AS ("))
	})

	t.Run("splices into a WITH RECURSIVE without dropping RECURSIVE", func(t *testing.T) {
		// The fixture CTE is non-recursive, but it must be defined before the
		// recursive CTE that references the (rewritten) source table, and the
		// RECURSIVE keyword on the WITH must survive. This is what lets a unit
		// test run a recursive asset as a single statement, never the
		// SELECT * FROM (WITH RECURSIVE ...) wrapping that some engines reject.
		got, err := parser.PrependCTEs(
			"WITH RECURSIVE walk AS (SELECT id, parent_id FROM nodes WHERE parent_id IS NULL "+
				"UNION ALL SELECT n.id, n.parent_id FROM nodes n JOIN walk w ON n.parent_id = w.id) "+
				"SELECT * FROM walk",
			"duckdb",
			[]CTE{{Name: "nodes", Query: "SELECT 1 AS id, NULL AS parent_id"}},
		)
		require.NoError(t, err)
		require.Contains(t, strings.ToUpper(got), "RECURSIVE")
		require.Less(t, strings.Index(got, "nodes AS ("), strings.Index(got, "walk AS ("),
			"the fixture CTE must precede the recursive CTE that reads from it")
	})

	t.Run("unparseable query returns an error", func(t *testing.T) {
		_, err := parser.PrependCTEs("SELECT * FROM", "duckdb", []CTE{{Name: "x", Query: "SELECT 1"}})
		require.Error(t, err)
	})
}

func TestSqlParser_ExtractSelect(t *testing.T) { //nolint
	parser := sharedSQLParser

	t.Run("a plain SELECT is returned unchanged", func(t *testing.T) {
		got, err := parser.ExtractSelect("SELECT id FROM orders", "duckdb")
		require.NoError(t, err)
		require.Contains(t, got, "FROM orders")
		require.NotContains(t, strings.ToUpper(got), "CREATE")
	})

	t.Run("CREATE OR REPLACE VIEW is reduced to its inner SELECT", func(t *testing.T) {
		got, err := parser.ExtractSelect("CREATE OR REPLACE VIEW analytics.v AS SELECT id FROM orders", "duckdb")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "CREATE")
		require.NotContains(t, strings.ToUpper(got), "VIEW")
		require.Contains(t, got, "FROM orders")
	})

	t.Run("CREATE TABLE AS SELECT (CTAS) is reduced to its inner SELECT", func(t *testing.T) {
		got, err := parser.ExtractSelect("CREATE TABLE analytics.t AS SELECT id FROM orders", "duckdb")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "CREATE")
		require.Contains(t, got, "FROM orders")
	})

	t.Run("INSERT ... SELECT is reduced to the SELECT", func(t *testing.T) {
		got, err := parser.ExtractSelect("INSERT INTO analytics.t SELECT id FROM orders", "duckdb")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "INSERT")
		require.Contains(t, got, "FROM orders")
	})

	t.Run("a WITH clause is preserved when unwrapping", func(t *testing.T) {
		got, err := parser.ExtractSelect(
			"CREATE OR REPLACE VIEW analytics.v AS WITH e AS (SELECT id FROM orders) SELECT * FROM e", "duckdb",
		)
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "CREATE")
		require.Contains(t, strings.ToUpper(got), "WITH")
	})

	t.Run("Fabric preserves the case of unaliased CTE column outputs", func(t *testing.T) {
		queries := []string{
			"WITH a AS (SELECT AccountDimId FROM dbo.DimAccount) SELECT AccountDimId FROM a",
			"WITH a AS (SELECT d.AccountDimId FROM dbo.DimAccount AS d) SELECT a.AccountDimId FROM a",
		}
		for _, query := range queries {
			got, err := parser.ExtractSelect(query, "fabric")
			require.NoError(t, err)
			require.Contains(t, got, "AS AccountDimId")
			require.NotContains(t, got, "AS accountdimid")
		}
	})

	t.Run("DDL with no inner SELECT is an error", func(t *testing.T) {
		_, err := parser.ExtractSelect("CREATE TABLE analytics.t (id BIGINT, name VARCHAR)", "duckdb")
		require.Error(t, err)
	})

	// These write shapes are rejected rather than reduced to a nested SELECT.
	// This is not a general safety guarantee: the contract suite separately
	// characterizes nested INTO clauses that ExtractSelect currently retains.
	t.Run("write statements are rejected, never reduced to something runnable", func(t *testing.T) {
		writes := map[string]string{
			"delete with a subquery": "DELETE FROM orders WHERE id IN (SELECT id FROM refunds)",
			"update":                 "UPDATE orders SET status = 'void' WHERE id = 1",
			"merge":                  "MERGE INTO orders t USING staged s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.amount = s.amount",
			"truncate":               "TRUNCATE TABLE orders",
			"drop":                   "DROP TABLE orders",
		}
		for name, sql := range writes {
			t.Run(name, func(t *testing.T) {
				_, err := parser.ExtractSelect(sql, "duckdb")
				require.Error(t, err, "a %s must not be reducible to a runnable query", name)
			})
		}
	})

	t.Run("a data-modifying CTE is rejected even though the top level is a SELECT", func(t *testing.T) {
		// Postgres lets a CTE write (DELETE ... RETURNING) while the outer
		// statement is a SELECT. The write must still be caught.
		_, err := parser.ExtractSelect(
			"WITH gone AS (DELETE FROM orders WHERE status = 'void' RETURNING id) SELECT * FROM gone", "postgres",
		)
		require.Error(t, err)
	})

	t.Run("SELECT ... INTO is reduced to a plain read, dropping the table write", func(t *testing.T) {
		got, err := parser.ExtractSelect("SELECT id, amount INTO archive FROM orders", "duckdb")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "INTO")
		require.NotContains(t, got, "archive")
		require.Contains(t, got, "FROM orders")
	})
}

func TestSqlParser_SelectFromCTE(t *testing.T) { //nolint
	parser := sharedSQLParser

	t.Run("selects a named CTE, keeping the other CTEs in place", func(t *testing.T) {
		got, err := parser.SelectFromCTE(
			"WITH a AS (SELECT 1 AS id), b AS (SELECT id + 1 AS id FROM a) SELECT * FROM b", "duckdb", "a",
		)
		require.NoError(t, err)
		require.Contains(t, got, "a AS (")
		require.Contains(t, got, "b AS (") // unused CTE is preserved
		require.Contains(t, got, "FROM a")
		require.NotContains(t, got, "FROM b") // the final select now targets a, not b
	})

	t.Run("matches the CTE name case-insensitively", func(t *testing.T) {
		got, err := parser.SelectFromCTE("WITH filtered AS (SELECT 1 AS id) SELECT * FROM filtered", "duckdb", "FILTERED")
		require.NoError(t, err)
		require.Contains(t, got, "filtered AS (")
	})

	t.Run("an unknown CTE name is an error", func(t *testing.T) {
		_, err := parser.SelectFromCTE("WITH a AS (SELECT 1 AS id) SELECT * FROM a", "duckdb", "nope")
		require.Error(t, err)
	})

	t.Run("a query with no WITH clause is an error", func(t *testing.T) {
		_, err := parser.SelectFromCTE("SELECT 1 AS id", "duckdb", "a")
		require.Error(t, err)
	})
}

func TestSqlParser_FreezeTime(t *testing.T) { //nolint
	parser := sharedSQLParser

	t.Run("CURRENT_TIMESTAMP becomes a fixed literal", func(t *testing.T) {
		got, err := parser.FreezeTime("SELECT CURRENT_TIMESTAMP AS now_ts", "duckdb", "2023-01-01 12:05:03")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "CURRENT_TIMESTAMP")
		require.Contains(t, got, "2023-01-01 12:05:03")
	})

	t.Run("CURRENT_DATE becomes the date part", func(t *testing.T) {
		got, err := parser.FreezeTime("SELECT CURRENT_DATE AS d", "duckdb", "2023-01-01 12:05:03")
		require.NoError(t, err)
		require.NotContains(t, strings.ToUpper(got), "CURRENT_DATE")
		require.Contains(t, got, "2023-01-01")
	})

	t.Run("a query without time functions is left intact", func(t *testing.T) {
		got, err := parser.FreezeTime("SELECT id FROM orders", "duckdb", "2023-01-01 12:05:03")
		require.NoError(t, err)
		require.Contains(t, got, "FROM orders")
	})

	t.Run("missing execution_time is an error", func(t *testing.T) {
		_, err := parser.FreezeTime("SELECT CURRENT_TIMESTAMP", "duckdb", "")
		require.Error(t, err)
	})
}

func TestSqlParser_RenameTablesClearsStaleCatalog(t *testing.T) { //nolint
	parser := sharedSQLParser

	// Renaming a 3-part name (catalog.db.table) to a single identifier must clear
	// the stale catalog and schema, not leave them behind. This is what lets a
	// unit test rewrite db.schema.table to a one-part fixture CTE on any dialect.
	for _, dialect := range []string{"bigquery", "snowflake", "duckdb"} {
		t.Run(dialect, func(t *testing.T) {
			got, err := parser.RenameTables(
				"SELECT amount FROM myproj.analytics.orders",
				dialect,
				map[string]string{"myproj.analytics.orders": "cte_x"},
			)
			require.NoError(t, err)
			require.Contains(t, got, "cte_x")
			require.NotContains(t, got, "myproj")    // stale catalog cleared
			require.NotContains(t, got, "analytics") // stale schema cleared
		})
	}
}

// A Dremio dev rename keeps the branch the query reads.
func TestDremioRenameKeepsBranch(t *testing.T) {
	t.Parallel()

	dialect, err := AssetTypeToDialect(pipeline.AssetTypeDremioQuery)
	require.NoError(t, err)
	renamed, err := sharedSQLParser.RenameTables("SELECT * FROM nessie.sch.t AT BRANCH main LIMIT 7 OFFSET 2", dialect, map[string]string{"nessie.sch.t": "nessie.dev_sch.t"})
	require.NoError(t, err)
	require.Equal(t, "SELECT * FROM nessie.dev_sch.t AT BRANCH main LIMIT 7 OFFSET 2", renamed)
}

// A Vertica dev rename keeps the CTAS layout clauses and Vertica's DATEDIFF.
func TestVerticaRenameKeepsLayout(t *testing.T) {
	t.Parallel()

	dialect, err := AssetTypeToDialect(pipeline.AssetTypeVerticaQuery)
	require.NoError(t, err)
	renamed, err := sharedSQLParser.RenameTables("CREATE TABLE s.t AS SELECT a, DATEDIFF('day', b, c) AS d FROM s.src SEGMENTED BY HASH(a) ALL NODES", dialect, map[string]string{"s.src": "dev_s.src"})
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE s.t AS SELECT a, DATEDIFF(DAY, b, c) AS d FROM dev_s.src SEGMENTED BY HASH(a) ALL NODES", renamed)
}

func TestAssetTypeToDialect(t *testing.T) {
	t.Parallel()

	tests := map[pipeline.AssetType]string{
		pipeline.AssetTypeAthenaQuery:       "athena",
		pipeline.AssetTypeBigqueryQuery:     "bigquery",
		pipeline.AssetTypeClickHouse:        "clickhouse",
		pipeline.AssetTypeDatabricksQuery:   "databricks",
		pipeline.AssetTypeDorisQuery:        "doris",
		pipeline.AssetTypeStarRocksQuery:    "starrocks",
		pipeline.AssetTypeDremioQuery:       "dremio",
		pipeline.AssetTypeDuckDBQuery:       "duckdb",
		pipeline.AssetTypeFabricQuery:       "fabric",
		pipeline.AssetTypeFabricSparkQuery:  "spark",
		pipeline.AssetTypeFabricQueryLegacy: "fabric",
		pipeline.AssetTypeMotherduckQuery:   "duckdb",
		pipeline.AssetTypeMsSQLQuery:        "tsql",
		pipeline.AssetTypeMySQLQuery:        "mysql",
		pipeline.AssetTypeOracleQuery:       "oracle",
		pipeline.AssetTypePostgresQuery:     "postgres",
		pipeline.AssetTypeRedshiftQuery:     "redshift",
		pipeline.AssetTypeSailQuery:         "spark",
		pipeline.AssetTypeSparkQuery:        "spark",
		pipeline.AssetTypeSnowflakeQuery:    "snowflake",
		pipeline.AssetTypeSynapseQuery:      "synapse",
		pipeline.AssetTypeTrinoQuery:        "trino",
		pipeline.AssetTypeVerticaQuery:      "vertica",
	}
	require.Equal(t, tests, assetTypeDialectMap, "every registered asset must have an explicit dialect expectation")

	for assetType, want := range tests {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()
			got, err := AssetTypeToDialect(assetType)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}

	for _, assetType := range []pipeline.AssetType{pipeline.AssetTypePython, "", "DuckDB.SQL"} {
		got, err := AssetTypeToDialect(assetType)
		require.EqualError(t, err, "unsupported asset type "+string(assetType))
		require.Empty(t, got)
	}
}

func TestConnectionTypeToDialect(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"athena":                "athena",
		"clickhouse":            "clickhouse",
		"databricks":            "databricks",
		"dremio":                "dremio",
		"duckdb":                "duckdb",
		"fabric":                "fabric",
		"doris":                 "doris",
		"starrocks":             "starrocks",
		"google_cloud_platform": "bigquery",
		"motherduck":            "duckdb",
		"mssql":                 "tsql",
		"mysql":                 "mysql",
		"oracle":                "oracle",
		"postgres":              "postgres",
		"redshift":              "redshift",
		"sail":                  "spark",
		"spark":                 "spark",
		"snowflake":             "snowflake",
		"synapse":               "synapse",
		"trino":                 "trino",
		"vertica":               "vertica",
	}
	require.Equal(t, tests, connectionTypeDialectMap, "every registered connection must have an explicit dialect expectation")

	for connType, want := range tests {
		t.Run(connType, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, want, ConnectionTypeToDialect(connType))
		})
	}
	for _, connType := range []string{"", "unknown", "Postgres", " postgres "} {
		require.Empty(t, ConnectionTypeToDialect(connType))
	}
}

func TestDorisDialectUsedTables(t *testing.T) {
	got, err := sharedSQLParser.UsedTables("SELECT * FROM `bruin_test`.`orders` WHERE order_id > 0", "doris")
	require.NoError(t, err)
	require.Equal(t, []string{"bruin_test.orders"}, got)
}

// Sail speaks Spark SQL: backticks quote identifiers and double quotes are strings.
func TestSailDialectUsedTables(t *testing.T) {
	t.Parallel()

	dialect, err := AssetTypeToDialect(pipeline.AssetTypeSailQuery)
	require.NoError(t, err)
	got, err := sharedSQLParser.UsedTables("SELECT `a` FROM `db`.`orders` o JOIN db.users u ON o.id = u.id WHERE name = \"bob\"", dialect)
	require.NoError(t, err)
	require.Equal(t, []string{"db.orders", "db.users"}, got)

	renamed, err := sharedSQLParser.RenameTables("SELECT `a` FROM `db`.`orders` WHERE name = \"bob\"", dialect, map[string]string{"db.orders": "dev_db.orders"})
	require.NoError(t, err)
	require.Equal(t, "SELECT `a` FROM `dev_db`.`orders` WHERE name = 'bob'", renamed)
}

// A Synapse dev rename keeps the CTAS and its options; T-SQL rewrote it to SELECT ... INTO.
func TestSynapseRenameKeepsCTAS(t *testing.T) {
	t.Parallel()

	dialect, err := AssetTypeToDialect(pipeline.AssetTypeSynapseQuery)
	require.NoError(t, err)
	renamed, err := sharedSQLParser.RenameTables("CREATE TABLE dbo.t WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS SELECT a FROM dbo.s", dialect, map[string]string{"dbo.s": "dev_dbo.s"})
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE dbo.t WITH (DISTRIBUTION=ROUND_ROBIN, HEAP) AS SELECT a FROM dev_dbo.s", renamed)
}

func TestAssetToDialectAthenaEngineOverride(t *testing.T) {
	t.Parallel()

	trinoDialect, err := AssetToDialect(&pipeline.Asset{Type: pipeline.AssetTypeAthenaQuery})
	require.NoError(t, err)
	require.Equal(t, "athena", trinoDialect)

	duckDialect, err := AssetToDialect(&pipeline.Asset{
		Type:   pipeline.AssetTypeAthenaQuery,
		Athena: pipeline.AthenaConfig{Engine: "duckdb"},
	})
	require.NoError(t, err)
	require.Equal(t, "duckdb", duckDialect)

	// DuckDB-specific syntax (EXCLUDE, GROUP BY ALL) parses cleanly under the overridden dialect.
	got, err := sharedSQLParser.UsedTables("SELECT * EXCLUDE (secret) FROM analytics.orders GROUP BY ALL", duckDialect)
	require.NoError(t, err)
	require.Equal(t, []string{"analytics.orders"}, got)
}

func TestGetMissingDependenciesForAsset(t *testing.T) {
	tests := []struct {
		name          string
		asset         *pipeline.Asset
		pipeline      *pipeline.Pipeline
		renderer      jinja.RendererInterface
		expectedDeps  []string
		expectedError bool
	}{
		{
			name: "asset with no missing dependencies",
			asset: &pipeline.Asset{
				Name: "test_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "table1"},
					{Type: "asset", Value: "table2"},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Content: "SELECT * FROM table1 JOIN table2",
				},
			},
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{Name: "table1"},
					{Name: "table2"},
				},
			},
			expectedDeps:  []string{},
			expectedError: false,
		},
		{
			name: "asset with missing dependencies",
			asset: &pipeline.Asset{
				Name: "test_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "raw.table1"},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Content: "SELECT * FROM raw.table1 JOIN raw.table2 JOIN raw.table3",
				},
			},
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{Name: "raw.table1"},
					{Name: "raw.table2"},
					{Name: "raw.table3"},
				},
			},
			expectedDeps:  []string{"raw.table2", "raw.table3"},
			expectedError: false,
		},
		{
			name: "asset with external table references",
			asset: &pipeline.Asset{
				Name: "test_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "table1"},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Content: "SELECT * FROM table1 JOIN project.dataset.table",
				},
			},
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{Name: "table1"},
				},
			},
			expectedDeps:  []string{},
			expectedError: false,
		},
		{
			name: "asset with multiple queries",
			asset: &pipeline.Asset{
				Name: "test_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "table1"},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Content: "SELECT * FROM table1 JOIN project.dataset.table; SELECT * FROM table2",
				},
			},
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{Name: "table1"},
					{Name: "table2"},
				},
			},
			expectedDeps:  []string{"table2"},
			expectedError: false,
		},
		{
			name: "asset name itself is not reported",
			asset: &pipeline.Asset{
				Name: "test_asset",
				Type: pipeline.AssetTypeBigqueryQuery,
				ExecutableFile: pipeline.ExecutableFile{
					Content: "create table test_asset as select 1",
				},
			},
			pipeline:      &pipeline.Pipeline{Assets: []*pipeline.Asset{{Name: "test_asset"}}},
			expectedDeps:  []string{},
			expectedError: false,
		},
		{
			name: "asset query renders with pipeline macros",
			asset: &pipeline.Asset{
				Name: "macro_example",
				Type: pipeline.AssetTypeDuckDBQuery,
				Upstreams: []pipeline.Upstream{
					{Type: "asset", Value: "example"},
				},
				ExecutableFile: pipeline.ExecutableFile{
					Content: "{{ count_by('example', 'country') }}",
				},
			},
			pipeline: &pipeline.Pipeline{
				Assets: []*pipeline.Asset{
					{Name: "example"},
				},
				Macros: []pipeline.Macro{
					`{% macro count_by(table, column) -%}
SELECT {{ column }}, COUNT(*) AS count FROM {{ table }} GROUP BY {{ column }}
{%- endmacro %}`,
				},
			},
			expectedDeps:  []string{},
			expectedError: false,
		},
	}

	parser := sharedSQLParser

	for _, tt := range tests { //nolint
		t.Run(tt.name, func(t *testing.T) {
			got, err := parser.GetMissingDependenciesForAsset(tt.asset, tt.pipeline, jinja.NewRendererWithYesterday("test", "test"))
			if tt.expectedError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.ElementsMatch(t, tt.expectedDeps, got)
			}
		})
	}
}

func TestSqlParser_IsSingleSelectQuery(t *testing.T) {
	tests := []struct {
		name             string
		query            string
		dialect          string
		expectedIsSelect bool
		expectedError    bool
	}{
		{
			name:             "simple SELECT query",
			query:            "SELECT * FROM users",
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name: "SELECT with WHERE, ORDER BY, LIMIT",
			query: `
				SELECT id, name, email 
				FROM users 
				WHERE active = true 
				ORDER BY name 
				LIMIT 100
			`,
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name: "SELECT with JOINs",
			query: `
				SELECT u.name, p.title 
				FROM users u 
				JOIN posts p ON u.id = p.user_id
			`,
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name: "SELECT with CTEs",
			query: `
				WITH active_users AS (
					SELECT id, name FROM users WHERE active = true
				)
				SELECT * FROM active_users
			`,
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name: "UNION query (single statement)",
			query: `
				SELECT id, name FROM users 
				UNION ALL 
				SELECT id, name FROM archived_users
			`,
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name: "multi-statement query",
			query: `
				CREATE TABLE temp_table AS SELECT 1 as id;
				SELECT * FROM temp_table;
			`,
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "INSERT query",
			query:            "INSERT INTO users (name, email) VALUES ('John', 'john@example.com')",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "UPDATE query",
			query:            "UPDATE users SET active = false WHERE id = 1",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "DELETE query",
			query:            "DELETE FROM users WHERE id = 1",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "CREATE TABLE query",
			query:            "CREATE TABLE new_table (id INT, name VARCHAR(100))",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "DROP TABLE query",
			query:            "DROP TABLE users",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "CREATE TABLE AS SELECT",
			query:            "CREATE TABLE new_users AS SELECT * FROM users WHERE active = true",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name: "multiple SELECT statements",
			query: `
				SELECT * FROM users;
				SELECT * FROM posts;
			`,
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "PRAGMA query (SQLite)",
			query:            "PRAGMA table_info(users)",
			dialect:          "sqlite",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "SHOW query (MySQL)",
			query:            "SHOW TABLES",
			dialect:          "mysql",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "DESCRIBE query (MySQL)",
			query:            "DESCRIBE users",
			dialect:          "mysql",
			expectedIsSelect: false,
			expectedError:    false,
		},
		{
			name:             "invalid SQL",
			query:            "SELECT * FROM",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    true,
		},
		{
			name:             "empty query",
			query:            "",
			dialect:          "bigquery",
			expectedIsSelect: false,
			expectedError:    true,
		},
		{
			name:             "snowflake SELECT with functions",
			query:            "SELECT CONVERT_TIMEZONE('CET', '2025-05-20T00:00:00Z')",
			dialect:          "snowflake",
			expectedIsSelect: true,
			expectedError:    false,
		},
		{
			name:             "complex SELECT with subqueries",
			query:            "SELECT id, (SELECT COUNT(*) FROM posts WHERE user_id = users.id) as post_count FROM users",
			dialect:          "bigquery",
			expectedIsSelect: true,
			expectedError:    false,
		},
	}

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for _, tt := range tests { //nolint
				t.Run(tt.name, func(t *testing.T) {
					got, err := parser.parser.IsSingleSelectQuery(tt.query, tt.dialect)
					if tt.expectedError {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
						require.Equal(t, tt.expectedIsSelect, got)
					}
				})
			}
		})
	}
}

type fixtureLineageCase struct {
	Name                string                 `json:"name"`
	Dialect             string                 `json:"dialect"`
	Query               string                 `json:"query"`
	Schema              map[string]interface{} `json:"schema"`
	Expected            []ColumnLineage        `json:"expected"`
	ExpectedNonSelected []ColumnLineage        `json:"expected_non_selected"`
	ExpectedErrors      []string               `json:"expected_errors"`
}

type fixtureNonSelectedCase struct {
	Name             string                 `json:"name"`
	Dialect          string                 `json:"dialect"`
	Query            string                 `json:"query"`
	Schema           map[string]interface{} `json:"schema"`
	Expected         []ColumnLineage        `json:"expected"`
	ExpectedSelected []ColumnLineage        `json:"expected_selected"`
	ExpectedErrors   []string               `json:"expected_errors"`
}

type startedParser struct {
	name   string
	parser Parser
}

func fixturePath(t *testing.T, filename string) string {
	t.Helper()

	_, currentFilePath, _, ok := runtime.Caller(0)
	require.True(t, ok)

	return filepath.Join(filepath.Dir(currentFilePath), "testdata", filename)
}

func loadFixture[T any](t *testing.T, filename string) []T {
	t.Helper()

	payload, err := os.ReadFile(fixturePath(t, filename))
	require.NoError(t, err)

	result := make([]T, 0)
	require.NoError(t, json.Unmarshal(payload, &result))
	return result
}

func startParsersForParity(t *testing.T) []startedParser {
	t.Helper()

	return []startedParser{{name: "sqlparser", parser: sharedSQLParser}}
}

func getLineageWithRawSchema(t *testing.T, parser Parser, query, dialect string, schema map[string]any) *Lineage {
	t.Helper()

	command := &parserCommand{
		Command: "lineage",
		Contents: map[string]any{
			"query":   query,
			"dialect": dialect,
			"schema":  schema,
		},
	}
	responsePayload, err := parser.(*SQLParser).sendCommand(command)
	require.NoError(t, err)

	var result Lineage
	require.NoError(t, json.Unmarshal([]byte(responsePayload), &result))
	return &result
}

func TestGetLineageForRunner_FixtureCases(t *testing.T) {
	cases := loadFixture[fixtureLineageCase](t, "lineage_cases.json")

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for idx, testCase := range cases { //nolint:paralleltest
				t.Run(fmt.Sprintf("%03d_%s", idx+1, testCase.Name), func(t *testing.T) {
					got := getLineageWithRawSchema(t, parser.parser, testCase.Query, testCase.Dialect, testCase.Schema)
					require.Equal(t, testCase.Expected, got.Columns)
					require.Equal(t, testCase.ExpectedNonSelected, got.NonSelectedColumns)
					require.Equal(t, testCase.ExpectedErrors, got.Errors)
				})
			}
		})
	}
}

func TestExtractNonSelectColumn_FixtureCases(t *testing.T) {
	cases := loadFixture[fixtureNonSelectedCase](t, "non_selected_cases.json")

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for idx, testCase := range cases { //nolint:paralleltest
				t.Run(fmt.Sprintf("%03d_%s", idx+1, testCase.Name), func(t *testing.T) {
					got := getLineageWithRawSchema(t, parser.parser, testCase.Query, testCase.Dialect, testCase.Schema)

					require.Equal(t, testCase.ExpectedSelected, got.Columns)
					require.Equal(t, testCase.Expected, got.NonSelectedColumns)
					require.Equal(t, testCase.ExpectedErrors, got.Errors)
				})
			}
		})
	}
}

func TestSqlParser_GetTables_Cases(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		query   string
		want    []string
	}{
		{
			name:    "single table select",
			dialect: "bigquery",
			query:   "SELECT * FROM table1",
			want:    []string{"table1"},
		},
		{
			name:    "create table as select",
			dialect: "bigquery",
			query:   "CREATE TABLE public.example AS SELECT 1 AS id, 'Spain' AS country, 'Juan' AS name UNION ALL SELECT 2 AS id, 'Germany' AS country, 'Markus' AS name UNION ALL SELECT 3 AS id, 'France' AS country, 'Antoine' AS name UNION ALL SELECT 4 AS id, 'Poland' AS country, 'Franciszek' AS name",
			want:    []string{"public.example"},
		},
		{
			name:    "cte source table only",
			dialect: "bigquery",
			query: `
with my_cte as (
select
    COUNTRY_CODE,
    COUNTRY_NAME
from raw.my_cte
)
SELECT * from my_cte
`,
			want: []string{"raw.my_cte"},
		},
		{
			name:    "trailing semicolon",
			dialect: "bigquery",
			query:   "SELECT * FROM table1;",
			want:    []string{"table1"},
		},
		{
			name:    "double trailing semicolon",
			dialect: "bigquery",
			query:   "SELECT * FROM table1;;",
			want:    []string{"table1"},
		},
		{
			name:    "tsql use statement context",
			dialect: "tsql",
			query: `
use MY_DWH;

select * from table1;

select * from schema2.table1;

select * from OTHER_DWH..some_table;

select * from SOME_OTHER_DWH.dbo.my_table;
`,
			want: []string{
				"MY_DWH.dbo.table1",
				"MY_DWH.schema2.table1",
				"OTHER_DWH.dbo.some_table",
				"SOME_OTHER_DWH.dbo.my_table",
			},
		},
	}

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for _, tt := range tests { //nolint
				t.Run(tt.name, func(t *testing.T) {
					got, err := parser.parser.UsedTables(tt.query, tt.dialect)
					require.NoError(t, err)
					require.Equal(t, tt.want, got)
				})
			}
		})
	}
}

func TestSqlParser_GetTables_SQLServerHintsAndQuotedIdentifiers(t *testing.T) {
	parser := sharedSQLParser

	tests := []struct {
		name    string
		dialect string
		query   string
		want    []string
	}{
		{
			name:    "sqlserver table with nolock",
			dialect: "tsql",
			query:   "SELECT * FROM Warehouse.schema.FactTable(nolock)",
			want:    []string{"Warehouse.schema.FactTable"},
		},
		{
			name:    "sqlserver table with multiple hints",
			dialect: "tsql",
			query:   "SELECT * FROM sales.orders(nolock, nowait)",
			want:    []string{"sales.orders"},
		},
		{
			name:    "sqlserver bracketed identifiers with hint",
			dialect: "tsql",
			query:   "SELECT * FROM mytable.[dbo].[my_fact](nolock)",
			want:    []string{"mytable.dbo.my_fact"},
		},
		{
			name:    "sqlserver simple table with hint",
			dialect: "tsql",
			query:   "SELECT * FROM employees(nolock)",
			want:    []string{"employees"},
		},
		{
			name:    "join context with hint",
			dialect: "tsql",
			query: `
SELECT * FROM
    sales.customers c
    JOIN sales.orders(nolock) o ON c.id = o.customer_id
`,
			want: []string{"sales.customers", "sales.orders"},
		},
		{
			name:    "bigquery backticked table",
			dialect: "bigquery",
			query:   "SELECT * FROM `project.dataset.table`",
			want:    []string{"project.dataset.table"},
		},
		{
			name:    "postgres quoted identifiers",
			dialect: "postgres",
			query:   `SELECT * FROM "public"."users"`,
			want:    []string{"public.users"},
		},
		{
			name:    "mysql backticked identifiers",
			dialect: "mysql",
			query:   "SELECT * FROM `database`.`table`",
			want:    []string{"database.table"},
		},
		{
			name:    "snowflake uppercase path",
			dialect: "snowflake",
			query:   "SELECT * FROM DATABASE.SCHEMA.TABLE",
			want:    []string{"DATABASE.SCHEMA.TABLE"},
		},
		{
			name:    "sqlserver query with multiple tables",
			dialect: "tsql",
			query: `
SELECT * FROM
    Database1.schema.Table1(nolock) t1
    JOIN Database2.schema.Table2(nolock) t2 ON t1.id = t2.id
`,
			want: []string{"Database1.schema.Table1", "Database2.schema.Table2"},
		},
	}

	for _, tt := range tests { //nolint
		t.Run(tt.name, func(t *testing.T) {
			got, err := parser.UsedTables(tt.query, tt.dialect)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestSqlParser_AddLimit_Cases(t *testing.T) {
	tests := []struct {
		name          string
		dialect       string
		limit         int
		query         string
		expectedQuery string
	}{
		{
			name:    "existing limit with order by",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT DISTINCT product_id, product_name, price, stock, created_at
FROM test.products
ORDER BY created_at DESC
LIMIT 1000;
`,
			expectedQuery: "SELECT DISTINCT product_id, product_name, price, stock, created_at FROM test.products ORDER BY created_at DESC LIMIT 10",
		},
		{
			name:    "no existing limit",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_id, product_name
FROM test.products
`,
			expectedQuery: "SELECT product_id, product_name FROM test.products LIMIT 10",
		},
		{
			name:    "replace existing limit",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_id, product_name
FROM test.products
LIMIT 50
`,
			expectedQuery: "SELECT product_id, product_name FROM test.products LIMIT 10",
		},
		{
			name:    "add limit with order by",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_id, product_name
FROM test.products
ORDER BY product_name
`,
			expectedQuery: "SELECT product_id, product_name FROM test.products ORDER BY product_name LIMIT 10",
		},
		{
			name:    "add limit with group by",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_name, COUNT(*)
FROM test.products
GROUP BY product_name
`,
			expectedQuery: "SELECT product_name, COUNT(*) FROM test.products GROUP BY product_name LIMIT 10",
		},
		{
			name:    "add limit with semicolon",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_id, product_name
FROM test.products
LIMIT 50;
`,
			expectedQuery: "SELECT product_id, product_name FROM test.products LIMIT 10",
		},
		{
			name:    "add limit without semicolon",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT product_id, product_name
FROM test.products
LIMIT 50
`,
			expectedQuery: "SELECT product_id, product_name FROM test.products LIMIT 10",
		},
		{
			name:    "nested query existing inner limit",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT * FROM (
    SELECT product_id, product_name
    FROM test.products
    LIMIT 50
) AS subquery
`,
			expectedQuery: "SELECT * FROM (SELECT product_id, product_name FROM test.products LIMIT 50) AS subquery LIMIT 10",
		},
		{
			name:    "nested query no inner limit",
			dialect: "bigquery",
			limit:   10,
			query: `
SELECT * FROM (
    SELECT product_id, product_name
    FROM test.products
) AS subquery
`,
			expectedQuery: "SELECT * FROM (SELECT product_id, product_name FROM test.products) AS subquery LIMIT 10",
		},
		{
			name:    "snowflake convert timezone",
			dialect: "snowflake",
			limit:   10,
			query: `
SELECT CONVERT_TIMEZONE('CET', '2025-05-20T00:00:00Z')
LIMIT 100
`,
			expectedQuery: "SELECT CONVERT_TIMEZONE('CET', '2025-05-20T00:00:00Z') LIMIT 10",
		},
	}

	for _, parser := range startParsersForParity(t) { //nolint:paralleltest
		t.Run(parser.name, func(t *testing.T) {
			for _, tt := range tests { //nolint
				t.Run(tt.name, func(t *testing.T) {
					got, err := parser.parser.AddLimit(tt.query, tt.limit, tt.dialect)
					require.NoError(t, err)

					require.Equal(t, tt.expectedQuery, got)
				})
			}
		})
	}
}
