/* @bruin
name: dataset.merge_null_keys
type: sf.sql

materialization:
  type: table
  strategy: merge

columns:
  - name: id
    type: INTEGER
    primary_key: true
  - name: region
    type: INTEGER
    primary_key: true
  - name: amount
    type: INTEGER
    update_on_merge: true
@bruin */

SELECT 1 AS id, CAST(NULL AS INTEGER) AS region, 100 AS amount
UNION ALL
SELECT 1 AS id, 2 AS region, 90 AS amount
