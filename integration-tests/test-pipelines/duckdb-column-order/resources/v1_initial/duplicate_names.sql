/* @bruin
name: co.duplicate_names
type: duckdb.sql
materialization:
  type: table
  strategy: append
@bruin */

-- Both sides of the join output a column named id; DuckDB names the second one id_1.
SELECT c.id, p.id, c.city
FROM (SELECT 1 AS id, 'Paris' AS city) AS c
JOIN (SELECT 1 AS id) AS p ON p.id = c.id
