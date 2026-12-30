/* @bruin
name: bruin_test.merge_null_keys_no_update
type: doris.sql

materialization:
  type: table
  strategy: merge

columns:
  - name: id
    type: INT
    primary_key: true
    nullable: false
  - name: region
    type: INT
    primary_key: true
  - name: amount
    type: INT
@bruin */

SELECT 1 AS id, CAST(NULL AS INT) AS region, 999 AS amount
UNION ALL
SELECT 1 AS id, 2 AS region, 999 AS amount
