/* @bruin
name: public.null_key_merge_all_null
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
    merge_sql: target.amount + source.amount

@bruin */

-- Every merge adds to the one matched row, so the total proves the row was updated and not inserted again.
SELECT NULL::INTEGER AS id, NULL::INTEGER AS region, 10 AS amount
