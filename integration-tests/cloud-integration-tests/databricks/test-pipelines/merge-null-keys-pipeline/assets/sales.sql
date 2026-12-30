/* @bruin

name: test.sales_merge_null_keys
type: databricks.sql

materialization:
    type: table
    strategy: merge

columns:
  - name: id
    type: INTEGER
    description: "First part of the key"
    primary_key: true
  - name: region
    type: INTEGER
    description: "Second part of the key, NULL on one row"
    primary_key: true
  - name: amount
    type: INTEGER
    description: "Amount sold"
    update_on_merge: true

@bruin */

SELECT 1 AS id, CAST(NULL AS INT) AS region, 100 AS amount
UNION ALL
SELECT 1 AS id, 2 AS region, 90 AS amount
