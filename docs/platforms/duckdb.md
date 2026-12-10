# Duck DB

DuckDB is an in-memory database designed to be fast and reliable.

Bruin supports using a local DuckDB database.

## Connection

```yaml
    connections:
      duckdb:
        - name: "connection_name"
          path: "/path/to/your/duckdb/database.db"
          read_only: false
```

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `path` | string | Yes, unless using [Quack](#remote-duckdb-server-quack) | | Path to an existing or new DuckDB database file |
| `read_only` | boolean | No | `false` | Open the database in read-only mode, rejecting writes |

> [!WARNING]
> Only one process can open a DuckDB file for writing. Other processes must not open that file while Bruin holds it. Multiple processes can share a file only when all open it read-only.

### Resource limits

DuckDB uses 80% of the machine's RAM and all CPU cores by default. On shared machines and containers with a memory limit, this can get the process killed for running out of memory. You can cap the resources DuckDB uses on the connection:

```yaml
    connections:
      duckdb:
        - name: "connection_name"
          path: "/path/to/your/duckdb/database.db"
          memory_limit: "4GB"
          threads: 4
          temp_directory: "/tmp/duckdb_spill"
          max_temp_directory_size: "50GB"
          preserve_insertion_order: false
```

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `memory_limit` | string | No | 80% of RAM | Maximum memory DuckDB can use, such as `4GB` or `512MiB`. Larger operations spill to disk |
| `threads` | integer | No | Number of CPU cores | Number of threads DuckDB uses to run queries. Fewer threads also use less memory |
| `temp_directory` | string | No | `<path>.tmp` | Directory where DuckDB spills data that does not fit in memory |
| `max_temp_directory_size` | string | No | 90% of free disk space | Maximum size of the spilled data in `temp_directory`, such as `50GB` |
| `preserve_insertion_order` | boolean | No | `true` | Set to `false` to let DuckDB reorder rows when there is no `ORDER BY`, which uses much less memory when loading or exporting large data |

Bruin passes these to DuckDB as [configuration options](https://duckdb.org/docs/stable/configuration/overview) when it opens the database, and DuckDB rejects invalid values when the first query runs. The limits apply to SQL assets, quality checks and `bruin query`. Ingestr assets and Python assets run in their own processes and do not use them. See DuckDB's [memory management guide](https://duckdb.org/docs/stable/guides/troubleshooting/oom_errors) for how to choose values.

### Concurrency and connection lifetime

During `bruin run`, SQL assets and quality checks share a DuckDB database instance for the same connection configuration. Lakehouse extensions, secrets, and catalog attachments are initialized once, rather than for each statement. Workers use separate sessions on that instance, allowing checks and independent SQL work to run concurrently without a process-wide write lock. You do not need `read_only: true` to run checks concurrently.

Each operation gets a fresh session: temporary tables, open transactions, and session settings do not carry over to the next operation. The lakehouse catalog is selected in each session. Bruin closes the shared instance when the run ends.

SQL containing an `ATTACH` or `DETACH` statement uses a separate, per-operation instance so user-managed attachments do not leak between assets or conflict when assets reuse the same alias. Those words in comments, string literals, or quoted identifiers do not disable reuse. Bruin's configured lakehouse attachment is still initialized on that instance.

For ingestr into or out of a local DuckDB file, Bruin waits for active SQL operations and closes the shared instance before starting the ingestion subprocess. SQL operations wait until ingestion finishes, then reopen the instance. Ingestion therefore requires another lakehouse setup if it uses the same engine file. These locks coordinate work within one Bruin process, not unrelated applications or separate Bruin runs.

Python and R assets do not disable reuse for the whole run. Immediately before executing asset code, Bruin drains and closes cached file-backed instances because scripts can open arbitrary DuckDB paths without declaring them. SQL continues with per-operation connections while any scripts are executing, and reuse resumes after the last script finishes. In-process memory databases stay open because subprocesses cannot access them. Declare dependencies between scripts and SQL that access the same file; this handoff releases cached locks but does not serialize their execution. Commands outside a pipeline run keep per-operation connections.

DuckLake connections with a local DuckDB or SQLite catalog also keep per-operation connections. The catalog is a separate file from the engine, and ingestr's `ducklake://` connection does not participate in the engine-file handoff. PostgreSQL-backed DuckLake connections can reuse the engine and attachment.

DuckLake can support multiple writer processes using **separate DuckDB engine files** and a catalog that supports concurrent writers, such as PostgreSQL. Sharing a DuckDB engine file across writer processes still fails with a file-lock error. Conflicting updates can return a `Transaction conflict` error. Bruin surfaces this as a retryable transaction conflict; retry the failed transaction after the competing writer completes. Bruin does not automatically replay an entire SQL batch because earlier statements may already have committed. Reduce `max_concurrent_assets` for a connection if its assets intentionally contend on the same data.

### Read-Only Mode

When `read_only` is set to `true`, the connection opens the DuckDB database in read-only access mode. This has two effects:
- DuckDB does not acquire a write lock on the database file, allowing other read-only processes to access it concurrently.
- Write statements are rejected by DuckDB.

This is useful when you only need to read from a shared DuckDB database and want to maximize query throughput.

```yaml
    connections:
      duckdb:
        - name: "my_readonly_db"
          path: "/shared/data/analytics.db"
          read_only: true
```

> [!NOTE]
> Write operations (materializations, DDL) will fail on read-only connections. Only use this for connections that are exclusively used for reading.

### Remote DuckDB server (Quack)

Ingestr assets can read from and write to a remote DuckDB server started with the [Quack](https://duckdb.org/docs/current/core_extensions/quack) extension's `quack_serve`. Set `quack: true` with the server's host and token instead of `path`:

```yaml
    connections:
      duckdb:
        - name: "my_quack"
          quack: true
          host: "10.0.0.5"
          port: 9494
          token: "my_token"
```

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `quack` | boolean | Yes | `false` | Connect to a Quack server instead of a local file |
| `host` | string | Yes | | Host of the Quack server |
| `port` | integer | No | Quack's default | Port of the Quack server |
| `token` | string | Yes | | Token the server was started with |
| `disable_ssl` | boolean | No | `false` | Connect without TLS, for servers started with `disable_ssl=true` |

`host`, `port`, `token` and `disable_ssl` are only accepted with `quack: true`, and a Quack connection cannot also set `path`, `read_only` or `lakehouse`.

Bruin downloads a DuckDB 2.0.0 driver for Quack connections the first time it needs one, and keeps it apart from the driver used by local and MotherDuck connections, so those keep working. Run the Quack server on DuckDB 2.0.0, because servers on other DuckDB releases cannot connect to this driver. An ingestr asset cannot read from MotherDuck and write to Quack, or the other way around, because the two need different DuckDB releases.

A Quack connection can be used by ingestr assets, [quality checks](../quality/overview.md) and `bruin query`. Checks on an ingestr asset that writes to a Quack connection run on the server. `duckdb.sql` assets do not support Quack yet.

## Assets

DuckDB assets should use the type `duckdb.sql` and if you specify a connection it must be of the `duckdb` type. For detailed parameters, you can check [Definition Schema](../assets/definition-schema.md) page.

Asset names may be `table`, `schema.table`, or `catalog.schema.table`. A three-part name targets an attached database (catalog); Bruin creates the schema in that catalog automatically, but the catalog must already be attached, for example through the asset's `duckdb.attach` list.

### Examples

Create a view with orders per country

```bruin-sql
/* @bruin
name: orders_per_country
type: duckdb.sql
materialization:
    type: view
@bruin */

SELECT COUNT(*) as orders, country
FROM events.orders
WHERE status = "paid"
GROUP BY country
```

Materialize new customers per region and append them to an existing table

```bruin-sql
/* @bruin
name: new_customers_per_region
type: duckdb.sql
materialization:
    type: table
    strategy: append
@bruin */

SELECT COUNT(*) as customers, region
FROM events.customers
WHERE created_at >= {{ start_date }}
  AND created_at < {{ end_date }}
```

#### DuckDB asset options (`duckdb:`) and external materialization

The top-level `duckdb:` block configures DuckDB-specific external file exports (`materialization.type: external`) as well as per-asset extensions, session settings, and database attachments. These can also be set via `default.duckdb` in `pipeline.yml`: `extensions`, `settings`, and `attach` apply to every DuckDB asset, while the export fields apply only to `external` assets. Extensions, settings, and attachments run before schema creation and before pre-hooks, so both can use attached databases. String settings support Jinja templates such as <code v-pre>{{ var.env }}</code>; `location`, `options`, and `attach[].path` may also use run-time values such as <code v-pre>{{ start_date }}</code>.

| Field | Type | Applies To | Description |
|-------|------|------------|-------------|
| `location` | String | `external` | Output file path or URI (e.g. `out/orders.parquet` or `s3://bucket/orders`). Defaults to `<asset_name>.<format>`. |
| `format` | String | `external` | Export format: `parquet` (default), `csv`, or `json`. |
| `delimiter` | String | `external` (`csv`) | Field delimiter for CSV exports. |
| `options` | Map | `external` | Extra DuckDB `COPY` options (e.g. `compression: zstd`, `header: true`, `overwrite_or_ignore: true`). |
| `create_view` | Boolean | `external` | When `true`, creates a DuckDB view (`CREATE OR REPLACE VIEW <name> AS SELECT * FROM read_<format>(...)`) over the exported files. |
| `extensions` | List | All `duckdb.sql` | DuckDB extensions to `INSTALL` and `LOAD` before executing the asset (e.g. `httpfs`, `spatial`). |
| `settings` | Map | All `duckdb.sql` | Session-scoped `SET <key> = <val>` settings (e.g. `threads`, `memory_limit`, `s3_region`). |
| `attach` | List | All `duckdb.sql` | Databases to `ATTACH IF NOT EXISTS` before execution (`path`, optional `alias`, `type`, `read_only`). |

Use the standard `materialization.partition_by` field (single column or comma-separated list, e.g. `year, month`) for Hive-partitioned `COPY ... TO ... (PARTITION_BY (...))` exports.

```bruin-sql
/* @bruin
name: analytics.orders_export
type: duckdb.sql
materialization:
  type: external
  partition_by: year, month
duckdb:
  location: s3://my-bucket/exports/orders
  format: parquet
  options:
    compression: zstd
    overwrite_or_ignore: true
  create_view: true
  extensions: [httpfs]
  settings:
    s3_region: us-east-1
@bruin */

SELECT *, year(order_date) AS year, month(order_date) AS month
FROM raw.orders
```

### `duckdb.sensor.query`

Checks if a query returns any results in DuckDB, runs every 5 minutes until this query returns any results.

```yaml
name: string
type: string
parameters:
    query: string
    timeout: duration (optional)
```

**Parameters**:

- `query`: Query you expect to return any results
- `timeout`: How long to wait before the sensor fails. Uses single-unit duration syntax (`s`, `m`, `h`, `d`, `ms`, `ns`), e.g. `1h` or `90m`. Defaults to `24h`. See [Sensor Timeout](/assets/sensor#timeout).

#### Example: Partitioned upstream table

Checks if the data available in upstream table for end date of the run.

```yaml
name: analytics_123456789.events
type: duckdb.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where dt = "{{ end_date }}")
```

#### Example: Streaming upstream table

Checks if there is any data after end timestamp, by assuming that older data is not appended to the table.

```yaml
name: analytics_123456789.events
type: duckdb.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where inserted_at > "{{ end_timestamp }}")
```

### `duckdb.seed`

`duckdb.seed` is a special type of asset used to represent CSV files that contain data that is prepared outside of your pipeline that will be loaded into your DuckDB database. Bruin supports seed assets natively, allowing you to simply drop a CSV file in your pipeline and ensuring the data is loaded to the DuckDB database.

You can define seed assets in a file ending with `.asset.yml` or `.asset.yaml`:

```yaml
name: dashboard.hello
type: duckdb.seed

parameters:
    path: seed.csv
```

**Parameters**:

- `path`: The path to the CSV file that will be loaded into the data platform. This can be a relative file path (relative to the asset definition file) or an HTTP/HTTPS URL to a publicly accessible CSV file.

> [!WARNING]
> When using a URL path, column validation is skipped during `bruin validate`. Column mismatches will be caught at runtime.

Declared column types follow DuckDB semantics: `integer` loads as `INTEGER`, and `timestamp`/`datetime` load as a naive `TIMESTAMP` that keeps the wall time from the file. Use `timestamptz` for timezone-aware columns.

#### Examples: Load csv into a Duckdb database

The examples below show how to load a CSV into a DuckDB database.

```yaml
name: dashboard.hello
type: duckdb.seed

parameters:
    path: seed.csv
```

Example CSV:

```csv
name,networking_through,position,contact_date
Y,LinkedIn,SDE,2024-01-01
B,LinkedIn,SDE 2,2024-01-01
```


## Lakehouse Support <Badge type="warning" text="beta" />

DuckDB can query [Iceberg](https://duckdb.org/docs/extensions/iceberg) and [DuckLake](https://duckdb.org/docs/extensions/ducklake) tables through its native extensions. DuckLake supports DuckDB, SQLite, or Postgres catalogs with S3- or GCS-backed storage.

### Connection

Add the `lakehouse` block to your DuckDB connection in `.bruin.yml`:

```yaml
connections:
  duckdb:
    - name: "example-conn"
      path: "./path/to/duckdb.db"
      lakehouse:
        format: <iceberg|ducklake>
        catalog:
          type: <glue|postgres|duckdb|sqlite>
          auth: { ... } # optional
        storage:
          type: <s3|gcs>
          auth: { ... } # optional
```

<br>

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `format` | string | Yes | Table format: `iceberg` or `ducklake` |
| `catalog` | object | Yes | Catalog configuration (Glue for Iceberg, DuckDB/SQLite/Postgres for DuckLake) |
| `storage` | object | Yes | Storage configuration (`type` and `auth` required for both formats; `path` is required for DuckLake and optional for Iceberg) |

---
### Supported Lakehouse Formats



#### DuckLake

| Catalog | S3 | GCS |
|-------------------|----|-----|
| DuckDB | <span class="lh-check" aria-label="supported"></span> | <span class="lh-check" aria-label="supported"></span> |
| SQLite | <span class="lh-check" aria-label="supported"></span> | <span class="lh-check" aria-label="supported"></span> |
| Postgres | <span class="lh-check" aria-label="supported"></span> | <span class="lh-check" aria-label="supported"></span> |

MySQL catalogs are currently not supported for DuckLake in Bruin due to limitations in the DuckDB MySQL connector and incomplete MySQL support in the DuckLake DuckDB extension.


#### Iceberg

| Catalog | S3 | GCS |
|-------------------|----|-----|
| Glue | <span class="lh-check" aria-label="supported"></span> | <span class="lh-check" aria-label="supported"></span> |


For background, see DuckDB's [lakehouse format overview](https://duckdb.org/docs/stable/lakehouse_formats).

---
### Catalog Options
For guidance, see DuckLake's [choosing a catalog database](https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database).


#### Glue

```yaml
catalog:
  type: glue
  catalog_id: "123456789012"
  region: "us-east-1"
  auth:
    access_key: "${AWS_ACCESS_KEY_ID}"
    secret_key: "${AWS_SECRET_ACCESS_KEY}"
    session_token: "${AWS_SESSION_TOKEN}" # optional
```

#### Postgres


```yaml
catalog:
  type: postgres
  host: "localhost"
  port: 5432 # optional - default: 5432
  database: "ducklake_catalog"
  auth:
    username: "ducklake_user"
    password: "ducklake_password"
```

#### DuckDB

```yaml
catalog:
  type: duckdb
  path: "metadata.ducklake"
```

`catalog.path` should point to the DuckLake metadata file.

Note that if you are using DuckDB as your catalog database, you're limited to a single client.

#### SQLite

```yaml
catalog:
  type: sqlite
  path: "metadata.sqlite"
```


---
### Storage Options

#### S3

Bruin currently only supports explicit AWS credentials in the `auth` block. Session tokens are supported for temporary credentials (AWS STS).

```yaml
storage:
  type: s3
  path: "s3://my-ducklake-warehouse/path" # required for DuckLake, optional for Iceberg
  region: "us-east-1"
  auth:
    access_key: "${AWS_ACCESS_KEY_ID}"
    secret_key: "${AWS_SECRET_ACCESS_KEY}"
    session_token: "${AWS_SESSION_TOKEN}" # optional
```

##### S3-compatible storage (MinIO, R2, B2, Tigris, on-prem)

For S3-compatible backends, three optional fields can be set on the `storage` block. They are passed through to DuckDB's `CREATE SECRET` and behaviour is unchanged when they are omitted (AWS S3 defaults).

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `endpoint` | string | No | (AWS S3) | Custom S3 endpoint, e.g. `minio.local:9000`, `<account>.r2.cloudflarestorage.com`, `fly.storage.tigris.dev` |
| `url_style` | string | No | `vhost` | `path` is required for MinIO and several other S3-compatible backends |
| `use_ssl` | bool | No | `true` | Set to `false` for plain-HTTP local dev (e.g. MinIO without TLS) |

```yaml
# MinIO local dev
storage:
  type: s3
  path: "s3://ducklake/warehouse"
  endpoint: "minio.local:9000"
  url_style: "path"
  use_ssl: false
  auth:
    access_key: "${MINIO_ACCESS_KEY}"
    secret_key: "${MINIO_SECRET_KEY}"
```

```yaml
# Cloudflare R2
storage:
  type: s3
  path: "s3://my-bucket/ducklake"
  region: "auto"
  endpoint: "<account>.r2.cloudflarestorage.com"
  url_style: "path"
  auth:
    access_key: "${R2_ACCESS_KEY_ID}"
    secret_key: "${R2_SECRET_ACCESS_KEY}"
```

#### GCS

Bruin currently supports explicit GCS HMAC credentials in the `auth` block (`access_key` and `secret_key`). You need to create GCS HMAC keys first and declare them here. Quick link (GCP Console): [Interoperability settings](https://console.cloud.google.com/storage/settings;tab=interoperability)
```yaml
storage:
  type: gcs
  path: "gs://my-ducklake-warehouse/path" # required for DuckLake
  auth:
    access_key: "${GCS_HMAC_ACCESS_KEY}"
    secret_key: "${GCS_HMAC_SECRET_KEY}"
```

#### Azure

Bruin supports Azure Blob Storage for DuckLake. Authenticate either with an account-key `connection_string`, or with `account_name` alone to use DuckDB's credential chain (managed identity, `az login`, or environment credentials).

```yaml
storage:
  type: azure
  path: "az://my-container/path" # required for DuckLake
  auth:
    connection_string: "${AZURE_STORAGE_CONNECTION_STRING}"
```

```yaml
# Managed identity / az login / environment credentials
storage:
  type: azure
  path: "az://my-container/path"
  auth:
    account_name: "${AZURE_STORAGE_ACCOUNT}"
```

Bruin loads the `azure` extension and sets `azure_transport_option_type = 'curl'` (globally) so TLS to `*.blob.core.windows.net` uses the system CA bundle — required on Linux/containers, which must have `ca-certificates` installed.

> [!NOTE]
> DuckLake maintenance calls that delete/scan blobs (e.g.
> `ducklake_delete_orphaned_files`) can still hit Azure-side issues on some setups; core
> read/write works. See [duckdb/ducklake#776](https://github.com/duckdb/ducklake/issues/776).

---
### Usage

Bruin makes the lakehouse catalog active for your session and ensures a default `main` schema is available (cannot create Iceberg schemas/tables directly on object storage, so they must already exist). You can query tables with or without a schema:

```sql
SELECT * FROM my_table;
```

You can also use the fully qualified path:

```sql
SELECT * FROM iceberg_catalog.main.my_table;
```

> [!NOTE]
> Unqualified table names resolve to the `main` schema of the active catalog. Use `<schema>.<table>` to target non-main schemas.

#### Example Asset

```bruin-sql
/* @bruin
name: lakehouse_example
type: duckdb.sql
connection: example-conn
@bruin */

SELECT SUM(amount) as total_sales
FROM orders;
```

### `duckdb.source`

Defines DuckDB source assets for documenting existing tables and views in your DuckDB database. These assets don't execute, but their quality checks do. They are useful for:

- Documenting existing DuckDB tables and views
- Adding column descriptions and metadata
- Establishing lineage relationships
- Query preview functionality in the VSCode extension

#### Example: Document an existing DuckDB table

```yaml
name: main.raw_events
type: duckdb.source
description: "Raw event data loaded from external sources"
connection: duckdb-default

tags:
  - raw-data
  - events
domains:
  - analytics

meta:
  business_owner: "Data Team"
  data_steward: "data@company.com"
  refresh_frequency: "daily"

depends:
  - main.event_types

columns:
  - name: event_id
    type: "VARCHAR"
    description: "Unique identifier for each event"

  - name: user_id
    type: "VARCHAR"
    description: "Identifier of the user who triggered the event"

  - name: event_type
    type: "VARCHAR"
    description: "Type of event"

  - name: created_at
    type: "TIMESTAMP"
    description: "Timestamp when the event was created"

  - name: payload
    type: "JSON"
    description: "Event payload data"
```
