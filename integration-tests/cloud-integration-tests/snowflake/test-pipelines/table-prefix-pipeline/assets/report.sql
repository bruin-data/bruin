/* @bruin
name: dataset.prefix_report
type: sf.sql

materialization:
  type: table

depends:
  - dataset.prefix_orders
@bruin */

SELECT "PREFIX_ORDERS".SRC AS src
FROM "DATASET"."PREFIX_ORDERS"
