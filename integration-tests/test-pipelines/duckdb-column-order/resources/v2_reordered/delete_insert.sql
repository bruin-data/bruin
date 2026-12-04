/* @bruin
name: co.delete_insert
type: duckdb.sql
materialization:
  type: table
  strategy: delete+insert
  incremental_key: id
@bruin */

SELECT 2 AS id, 'France' AS country, 'Nice' AS city
UNION ALL
SELECT 3 AS id, 'Germany' AS country, 'Berlin' AS city
