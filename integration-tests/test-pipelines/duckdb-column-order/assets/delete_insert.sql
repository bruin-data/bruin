/* @bruin
name: co.delete_insert
type: duckdb.sql
materialization:
  type: table
  strategy: delete+insert
  incremental_key: id
@bruin */

SELECT 1 AS id, 'Paris' AS city, 'France' AS country
UNION ALL
SELECT 2 AS id, 'Lyon' AS city, 'France' AS country
