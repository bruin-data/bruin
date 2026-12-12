/* @bruin
name: co.truncate_insert
type: duckdb.sql
materialization:
  type: table
  strategy: truncate+insert
@bruin */

SELECT 1 AS id, 'Paris' AS city, 'France' AS country
