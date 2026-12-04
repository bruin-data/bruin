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

SELECT 1 AS id, 'Paris' AS city, 'France' AS country
