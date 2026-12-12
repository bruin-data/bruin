/* @bruin
name: co.time_interval
type: duckdb.sql
materialization:
  type: table
  strategy: time_interval
  incremental_key: dt
  time_granularity: date
@bruin */

SELECT DATE '2024-01-03' AS dt, 'Oslo' AS city, 'NO' AS country_code
