/* @bruin
name: co.append
type: duckdb.sql
materialization:
  type: table
  strategy: append
@bruin */

SELECT 2 AS id, 'Germany' AS country, 'Berlin' AS city; -- a comment after the semicolon
