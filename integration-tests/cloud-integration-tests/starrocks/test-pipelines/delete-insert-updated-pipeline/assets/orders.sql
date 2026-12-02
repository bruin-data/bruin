/* @bruin
name: bruin_test.delete_insert_orders
type: starrocks.sql

materialization:
  type: table
  strategy: delete+insert
  incremental_key: order_id

starrocks:
  keys: [order_id]
  buckets: 3
@bruin */

SELECT 2 AS order_id, 'updated' AS order_status
UNION ALL
SELECT 3 AS order_id, 'new' AS order_status
