/* @bruin
name: co.truncate_insert
type: duckdb.sql
materialization:
  type: table
  strategy: truncate+insert
@bruin */

SELECT 4 AS id, 'Oslo' AS city, 'NO' AS country_code
