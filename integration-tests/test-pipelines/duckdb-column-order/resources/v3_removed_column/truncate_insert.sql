/* @bruin
name: co.truncate_insert
type: duckdb.sql
materialization:
  type: table
  strategy: truncate+insert
@bruin */

SELECT 'Rome' AS city, 3 AS id
