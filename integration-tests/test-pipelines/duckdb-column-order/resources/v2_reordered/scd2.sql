/* @bruin
name: co.scd2
type: duckdb.sql
materialization:
  type: table
  strategy: scd2_by_column
columns:
  - name: id
    type: INTEGER
    primary_key: true
  - name: city
    type: VARCHAR
  - name: country
    type: VARCHAR
@bruin */

SELECT 'France' AS country, 'Nice' AS city, 1 AS id
UNION ALL
SELECT 'Germany' AS country, 'Berlin' AS city, 2 AS id
