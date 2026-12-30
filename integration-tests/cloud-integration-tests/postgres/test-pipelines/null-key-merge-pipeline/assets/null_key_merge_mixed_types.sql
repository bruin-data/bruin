/* @bruin
name: public.null_key_merge_mixed_types
type: pg.sql

materialization:
  type: table
  strategy: merge

columns:
  - name: id
    type: BIGINT
    primary_key: true
  - name: region
    type: TEXT
    primary_key: true
  - name: amount
    type: INTEGER
    update_on_merge: true

@bruin */

-- The full refresh creates BIGINT and TEXT keys. The merges then read INTEGER and VARCHAR.
{% set id_type = "BIGINT" if full_refresh else "INTEGER" %}
{% set region_type = "TEXT" if full_refresh else "VARCHAR" %}
SELECT 1::{{ id_type }} AS id, NULL::{{ region_type }} AS region, 100 AS amount
UNION ALL
SELECT 1::{{ id_type }} AS id, 'eu'::{{ region_type }} AS region, 90 AS amount
UNION ALL
SELECT NULL::{{ id_type }} AS id, 'eu'::{{ region_type }} AS region, 5 AS amount
