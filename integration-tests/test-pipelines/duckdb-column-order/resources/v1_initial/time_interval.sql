/* @bruin
name: co.time_interval
type: duckdb.sql
materialization:
  type: table
  strategy: time_interval
  incremental_key: dt
  time_granularity: date
@bruin */

SELECT DATE '2024-01-01' AS dt, 'Paris' AS city, 'France' AS country
