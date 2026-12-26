/* @bruin
name: dataset.prefix_orders
type: sf.sql

materialization:
  type: table
@bruin */

SELECT 'prefix=[{{ table_prefix }}]' AS src
