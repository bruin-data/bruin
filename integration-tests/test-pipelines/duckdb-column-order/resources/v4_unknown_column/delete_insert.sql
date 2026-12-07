/* @bruin
name: co.delete_insert
type: duckdb.sql
materialization:
  type: table
  strategy: delete+insert
  incremental_key: id
@bruin */

SELECT 3 AS id, 'Oslo' AS city, 'Norway' AS country, 'NO' AS country_code
