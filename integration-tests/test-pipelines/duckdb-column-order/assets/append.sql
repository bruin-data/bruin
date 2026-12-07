/* @bruin
name: co.append
type: duckdb.sql
materialization:
  type: table
  strategy: append
@bruin */

SELECT 4 AS id, 'Oslo' AS city, 'Norway' AS cntry
