/* @bruin
name: bruin_test.merge_null_keys
type: doris.sql

materialization:
  type: table
  strategy: merge

columns:
  - name: id
    type: INT
    primary_key: true
  - name: region
    type: INT
    primary_key: true
  - name: amount
    type: INT
    update_on_merge: true
  - name: merge_count
    type: INT
    merge_sql: target.`merge_count` + source.`merge_count`
@bruin */

SELECT 1 AS id, CAST(NULL AS INT) AS region, 100 AS amount, 1 AS merge_count
UNION ALL
SELECT 1 AS id, 2 AS region, 90 AS amount, 1 AS merge_count
