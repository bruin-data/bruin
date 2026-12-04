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

SELECT 1 AS id, 'Paris' AS city, 'France' AS country
