/* @bruin
name: cloud_integration_test.prefix_orders
type: bq.sql

materialization:
  type: table
@bruin */

SELECT 'prefix=[{{ table_prefix }}]' AS src
