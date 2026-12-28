/* @bruin

name: tp_mart.report
type: duckdb.sql
materialization:
  type: table

depends:
  - tp_raw.orders

@bruin */

SELECT "orders".src AS orders_src, u.src AS users_src, '{{ schema_prefix }}{{ table_prefix }}' AS prefix
FROM "tp_raw"."orders"
CROSS JOIN tp_raw.users u
