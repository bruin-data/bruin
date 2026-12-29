/* @bruin
name: cloud_integration_test.prefix_report
type: bq.sql

materialization:
  type: table

depends:
  - cloud_integration_test.prefix_orders
@bruin */

SELECT orders.src AS src
FROM `cloud_integration_test.prefix_orders` AS orders
