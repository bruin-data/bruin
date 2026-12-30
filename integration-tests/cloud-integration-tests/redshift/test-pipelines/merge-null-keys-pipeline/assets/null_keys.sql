/* @bruin

name: public.merge_null_keys
type: rs.sql

materialization:
    type: table
    strategy: merge

columns:
  - name: id
    type: INTEGER
    description: "First half of the key"
    primary_key: true
  - name: region
    type: INTEGER
    description: "Second half of the key, NULL in one row"
    primary_key: true
  - name: v
    type: INTEGER
    description: "Merged value"
    update_on_merge: true

@bruin */

SELECT 1 AS id, CAST(NULL AS INTEGER) AS region, 100 AS v
UNION ALL
SELECT 1 AS id, 2 AS region, 90 AS v
