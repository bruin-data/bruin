/* @bruin
name: co.truncate_insert
type: duckdb.sql
materialization:
  type: table
  strategy: truncate+insert
@bruin */

SELECT 2 AS id, 'Germany' AS country, 'Berlin' AS city
