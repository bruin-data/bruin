/* @bruin
name: co.merge
type: duckdb.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: id
    type: INTEGER
    primary_key: true
  - name: city
    type: VARCHAR
    update_on_merge: true
  - name: country
    type: VARCHAR
    update_on_merge: true
@bruin */

SELECT 'France' AS country, 'Nice' AS city, 1 AS id
UNION ALL
SELECT 'Germany' AS country, 'Berlin' AS city, 2 AS id
