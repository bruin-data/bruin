/* @bruin
name: public.null_key_merge_no_update
type: pg.sql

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

@bruin */

SELECT NULL::INTEGER AS id, NULL::INTEGER AS region, 3 AS amount
UNION ALL
SELECT 1 AS id, NULL::INTEGER AS region, 100 AS amount
