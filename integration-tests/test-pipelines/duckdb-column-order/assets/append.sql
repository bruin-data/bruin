/* @bruin
name: co.append
type: duckdb.sql
materialization:
  type: table
  strategy: append
@bruin */

SELECT 1 AS id, 'Paris' AS city, 'France' AS country
