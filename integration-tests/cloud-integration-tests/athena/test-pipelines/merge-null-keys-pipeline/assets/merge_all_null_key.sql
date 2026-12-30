/* @bruin
name: merge_all_null_key
type: athena.sql

materialization:
  type: table
  strategy: merge

columns:
  - name: id
    type: INTEGER
    primary_key: true
    nullable: false
  - name: region
    type: INTEGER
    primary_key: true
    description: "NULL in every row"
  - name: v
    type: INTEGER
    update_on_merge: true
@bruin */

SELECT 1 AS id, CAST(NULL AS INTEGER) AS region, 100 AS v
UNION ALL
SELECT 2 AS id, CAST(NULL AS INTEGER) AS region, 90 AS v
