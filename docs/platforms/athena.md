# AWS Athena

Bruin supports AWS Athena as a query engine, which means you can use Bruin to build tables and views in your data lake with Athena.

> [!NOTE]
> Bruin materializations create Iceberg tables on Athena by default (`table_type: iceberg`). You can configure Hive tables (`table_type: hive`), file format, compression, multi-column partitioning, bucketing, workgroups, and Iceberg maintenance under the asset-level `athena:` block.

## Connection

In order to have set up an Athena connection, you need to add a configuration item to `connections` in the `.bruin.yml` file complying with the following schema:

```yaml
connections:
    athena:
        - name: "connection_name"
          region: "us-west-2"
          database: "some_database"
          access_key_id: "XXXXXXXX"
          secret_access_key: "YYYYYYYY"
          query_results_path: "s3://some-bucket/some-path"
          workgroup: "analytics" # optional
          session_token: "ZZZZZZZ" # optional
          profile: "some_profile" # optional
```

You have two ways to set credentials:

- You can put your `access_key_id` and `secret_access_key`, as well as an optional `session_token` here directly.
- Alternatively, you can put your `profile` here, and if you have your local AWS credentials in `~/.aws` configured, Bruin will use them.

The field `database` is optional, if not provided, it will default to `default`.

> [!WARNING]
> The results of the materialization as well as any temporary tables Bruin needs to create will be stored at the location defined by `query_results_path`. This location must be writable and might be required to be empty at the beginning.

### Custom Endpoint

To send Athena requests to an Athena-compatible endpoint other than AWS, set the optional `endpoint_url` field:

```yaml
connections:
    athena:
        - name: "connection_name"
          region: "us-east-1"
          database: "some_database"
          access_key_id: "XXXXXXXX"
          secret_access_key: "YYYYYYYY"
          query_results_path: "s3://some-bucket/some-path"
          endpoint_url: "https://athena.example.com"
```

`endpoint_url` must be a bare `https://host[:port]` URL, without a path, query, or credentials. `http://` is only accepted when the host resolves to a loopback address, such as `http://localhost:4566`. For SQL assets and quality checks, Bruin also rejects endpoints that resolve to link-local or cloud metadata addresses, does not follow redirects, and does not use proxy settings for these requests.

A connection with `endpoint_url` must set `access_key_id` and `secret_access_key` or a `profile`. Bruin does not fall back to the default AWS credential chain for custom endpoints.

## Athena Assets

### `athena.sql`

Runs a materialized Athena asset or an SQL script. For detailed parameters, you can check [Definition Schema](../assets/definition-schema.md) page.

### Examples

Create a view to aggregate website traffic data

```bruin-sql
/* @bruin
name: website_traffic.view
type: athena.sql
materialization:
    type: view
@bruin */

select
    date,
    count(distinct user_id) as unique_visitors,
    sum(page_views) as total_page_views,
    avg(session_duration) as avg_session_duration
from raw_web_traffic
group by date;
```

Create a table to analyze daily sales performance:

```bruin-sql
/* @bruin
name: daily_sales_analysis.view
type: athena.sql
materialization:
    type: table
@bruin */

select
    order_date,
    sum(total_amount) as total_sales,
    count(distinct order_id) as total_orders,
    avg(total_amount) as avg_order_value
from sales_data
group by order_date;
```

Bruin Athena assets support single-column partitioning via `materialization.partition_by` as well as multi-column partitioning and Iceberg transforms via `athena.partitioned_by`:

```bruin-sql
/* @bruin
name: daily_sales_analysis.orders
type: athena.sql
materialization:
  type: table
athena:
  location: s3://my-lake-bucket/sales
  table_type: iceberg
  format: parquet
  write_compression: zstd
  partitioned_by:
    - day(order_ts)
    - region
  table_properties:
    vacuum_max_snapshot_age_seconds: "86400"
  workgroup: analytics_wg
  optimize: true
  vacuum: true
@bruin */

select
    order_ts,
    region,
    sum(total_amount) as total_sales,
    count(distinct order_id) as total_orders
from sales_data
group by 1, 2;
```

#### Athena asset options (`athena:`)

The top-level `athena:` block configures Athena-specific storage, table layout, maintenance, and workgroup options (also inheritable via `default.athena` in `pipeline.yml`; views inherit only `location` and `workgroup` from the defaults):

| Field | Type | Applies To | Description |
|-------|------|------------|-------------|
| `location` | String | `table` | Per-asset S3 location overriding the connection's `query_results_path` (`query_results_path` is also accepted as a YAML alias). |
| `table_type` | String | `table` | Table architecture: `iceberg` (default) or `hive`. Hive tables support `create+replace`, `append`, and `ddl` only; `merge`, `delete+insert`, `truncate+insert`, `time_interval`, and the SCD2 strategies require Iceberg. |
| `format` | String | `table` | Storage format. Iceberg: `PARQUET`, `ORC`, or `AVRO`. Hive: also `JSON` or `TEXTFILE`. |
| `write_compression` | String | `table` | Compression codec (e.g. `SNAPPY`, `GZIP`, `ZSTD`, `LZ4`). |
| `partitioned_by` | List | `table` | Partition columns or Iceberg partition transforms (e.g. `["day(order_ts)", "region"]`). For Hive `ddl` tables, each partition column must be declared in `columns` with a type. |
| `bucketed_by` | List | `table` (`hive`) | Hash-bucketing columns (requires `table_type: hive` and `bucket_count`). Not supported with the `append` strategy, since Athena cannot `INSERT INTO` bucketed Hive tables. |
| `bucket_count` | Integer | `table` (`hive`) | Number of buckets for Hive bucketing. |
| `table_properties` | Map | `table` | Custom Athena `WITH (...)` / `TBLPROPERTIES (...)` entries. In `WITH (...)`, Athena's numeric and boolean properties (such as `vacuum_max_snapshot_age_seconds` or `bucket_count`) are written as literals, e.g. `vacuum_max_snapshot_age_seconds=86400`, and all other properties, including delimiters, stay quoted strings; `TBLPROPERTIES` values are always strings. |
| `workgroup` | String | All `athena.sql` | Per-asset Athena WorkGroup override, also used for the asset's quality checks. |
| `optimize` | Boolean | `table` (`iceberg`) | Runs `OPTIMIZE <table> REWRITE DATA USING BIN_PACK` after materialization, including `ddl` and SCD2 strategies. |
| `vacuum` | Boolean | `table` (`iceberg`) | Runs `VACUUM <table>` after materialization. |

### `athena.seed`

`athena.seed` is a special type of asset used to represent CSV files that contain data that is prepared outside of your pipeline that will be loaded into your Athena database. Bruin supports seed assets natively, allowing you to simply drop a CSV file in your pipeline and ensuring the data is loaded to the Athena database.

You can define seed assets in a file ending with `.asset.yml` or `.asset.yaml`:

```yaml
name: dashboard.hello
type: athena.seed

parameters:
    path: seed.csv
```

**Parameters**:

- `path`: The path to the CSV file that will be loaded into the data platform. This can be a relative file path (relative to the asset definition file) or an HTTP/HTTPS URL to a publicly accessible CSV file.

> [!WARNING]
> When using a URL path, column validation is skipped during `bruin validate`. Column mismatches will be caught at runtime.

#### Examples: Load csv into a Athena database

The examples below show how to load a CSV into an Athena database.

```yaml
name: dashboard.hello
type: athena.seed

parameters:
    path: seed.csv
```

Example CSV:

```csv
name,networking_through,position,contact_date
Y,LinkedIn,SDE,2024-01-01
B,LinkedIn,SDE 2,2024-01-01
```

### `athena.sensor.table`

Sensors are a special type of assets that are used to wait on certain external signals.

Checks if a table exists in Athena, runs by default every 30 seconds until this table is available.

```yaml
name: string
type: string
parameters:
    table: string
    poke_interval: int (optional)
    timeout: duration (optional)
```

**Parameters**:

- `table`: `table`, `database.table`, or `catalog.database.table`. Missing database information is taken from the connection in `.bruin.yml`.
- `poke_interval`: The interval between retries in seconds (default 30 seconds).
- `timeout`: How long to wait before the sensor fails. Uses single-unit duration syntax (`s`, `m`, `h`, `d`, `ms`, `ns`), e.g. `1h` or `90m`. Defaults to `24h`. See [Sensor Timeout](/assets/sensor#timeout).

### `athena.sensor.query`

Checks if a query returns any results in Athena, runs by default every 30 seconds until this query returns any results.

```yaml
name: string
type: string
parameters:
    query: string
    poke_interval: int (optional)
    timeout: duration (optional)
```

**Parameters**:

- `query`: Query you expect to return any results
- `poke_interval`: The interval between retries in seconds (default 30 seconds).
- `timeout`: How long to wait before the sensor fails. Uses single-unit duration syntax (`s`, `m`, `h`, `d`, `ms`, `ns`), e.g. `1h` or `90m`. Defaults to `24h`. See [Sensor Timeout](/assets/sensor#timeout).

#### Example: Partitioned upstream table

Checks if the data available in upstream table for end date of the run.

```yaml
name: analytics_123456789.events
type: athena.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where dt = "{{ end_date }}")
```

#### Example: Streaming upstream table

Checks if there is any data after end timestamp, by assuming that older data is not appended to the table.

```yaml
name: analytics_123456789.events
type: athena.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where inserted_at > "{{ end_timestamp }}")
```

### `athena.source`

Defines Athena source assets for documenting existing tables and views in your Athena database. These assets don't execute, but their quality checks do. They are useful for:

- Documenting existing Athena tables and views
- Adding column descriptions and metadata
- Establishing lineage relationships
- Query preview functionality in the VSCode extension

#### Example: Document an existing Athena table

```yaml
name: analytics.website_events
type: athena.source
description: "Raw website event data collected from tracking pixels"
connection: athena-default

tags:
  - analytics
  - raw-data
  - events
domains:
  - web-analytics

meta:
  business_owner: "Analytics Team"
  data_steward: "analytics@company.com"
  refresh_frequency: "real-time"

depends:
  - analytics.users
  - analytics.sessions

columns:
  - name: event_id
    type: "string"
    description: "Unique identifier for each event"

  - name: user_id
    type: "string"
    description: "Identifier of the user who triggered the event"

  - name: event_type
    type: "string"
    description: "Type of event (page_view, click, form_submit, etc.)"

  - name: event_timestamp
    type: "timestamp"
    description: "Timestamp when the event occurred"

  - name: page_url
    type: "string"
    description: "URL of the page where the event occurred"
```

## Ingesting Data from Athena

While the `athena.sql` and `athena.source` asset types are useful for documentation and lineage, you can use [Ingestr assets](../assets/ingestr.md) to move data from Athena to other data warehouse platforms.

### Example: Ingest Athena table to BigQuery

```yaml
name: raw.website_events
type: ingestr
parameters:
  source_connection: athena-default
  source_table: analytics.website_events
  destination: bigquery
```
