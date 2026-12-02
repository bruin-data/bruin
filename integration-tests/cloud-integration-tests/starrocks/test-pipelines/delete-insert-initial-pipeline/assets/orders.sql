/* @bruin
name: bruin_test.delete_insert_orders
type: starrocks.sql

materialization:
  type: table
  strategy: delete+insert
  incremental_key: order_id
  partition_by: order_id

starrocks:
  keys: [order_id]
  buckets: 3
  properties:
    compression: ZSTD
@bruin */

SELECT 1 AS order_id, 'kept' AS order_status
UNION ALL
SELECT 2 AS order_id, 'will-update' AS order_status
