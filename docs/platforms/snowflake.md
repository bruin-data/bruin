# Snowflake Assets

Bruin supports Snowflake as a data platform.

## Connection

To set up a Snowflake connection, add a `snowflake` connection to the `connections` section of your `.bruin.yml` file. The examples below show the supported fields, followed by how to obtain each value.

Snowflake connections support three authentication methods:

- Password authentication: provide `username` and `password`.
- Key-pair authentication: provide `username` and either `private_key_path` or `private_key`. If the private key is passphrase-protected, also set `password` to that passphrase.
- OAuth authentication: provide `username` and an OAuth access token in `token`.

If more than one is configured, Bruin uses key-pair authentication first, then OAuth, then password.

All methods use the same Snowflake account, database, schema, warehouse, role, and region fields. Choose one authentication method and configure it as shown below.

### Read-only connections

Set `read_only: true` on a Snowflake connection in `.bruin.yml` (default: `false`). Bruin validates every statement before execution, allowing `SELECT`, `SHOW`, `DESCRIBE`, and `EXPLAIN` of read queries.

Writes, session changes, `CALL` statements, `seq.NEXTVAL` expressions, and unclassifiable SQL are rejected. Function calls, including UDFs, `SYSTEM$*`, `GETNEXTVAL`, and `TO_QUERY`, are allowed; dynamic calls through `IDENTIFIER` and ingestr URI export are blocked. Bruin does not inspect function or view definitions or SQL strings passed to `TO_QUERY`, so read-only validation does not prevent their side effects. Use a restricted Snowflake role for database permissions.

### Connection Parameters

Each parameter has a short heading for the page outline. Expand the details below a parameter to see where to find it in Snowflake and how to get it with a command or query.

#### `name`

<details>
<summary>How to choose this value</summary>

This is the Bruin connection name, not a Snowflake value. Choose a stable name such as `snowflake-default`; you will use it when selecting this connection from pipelines or commands.

Programmatic method: list the Snowflake connection names already configured in Bruin, then choose a new unique name or reuse an existing one.

```bash
bruin connections list
```

</details>

#### `username`

<details>
<summary>How to find this value</summary>

Use the Snowflake username that Bruin should connect as. In the Snowflake UI, you can find users under **Admin** > **Users & Roles**.

Programmatic method: if you are logged in as the same user, run:

```sql
SELECT CURRENT_USER();
```

If you are an admin checking a specific user, run:

```sql
SHOW USERS LIKE '<username>';
```

</details>

#### `password`

<details>
<summary>How to set this value</summary>

Use this for password authentication, or as the passphrase for an encrypted private key.

For password authentication, Snowflake does not let you retrieve an existing password, so use the password that was set for the user or reset it.

Programmatic method: an admin can set a new password with:

```sql
ALTER USER <username> SET PASSWORD = '<new_password>';
```

For key-pair authentication with an encrypted private key, set `password` to the passphrase you used when generating the key. Bruin uses it to decrypt `private_key` or the file at `private_key_path`.

</details>

#### `account`

<details>
<summary>How to find this value</summary>

This is the Snowflake account identifier, usually in the format `<organization_name>-<account_name>`. In the Snowflake UI, you can find it under **Account Details**:

![Snowflake Account](/snowflake.png)

Programmatic method: run this in a Snowflake SQL worksheet/file:

```sql
SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS account_identifier;
```

</details>

#### `database`

<details>
<summary>How to find this value</summary>

Use the database that contains, or should contain, the schemas and tables Bruin will work with. In the Snowflake UI, go to **Data** > **Databases**.

Programmatic method: list the databases you can access:

```sql
SHOW DATABASES;
```

If your worksheet already has a database selected, you can also run:

```sql
SELECT CURRENT_DATABASE();
```

</details>

#### `schema`

<details>
<summary>How to find or create this value</summary>

Use the schema where Bruin should create or read objects. In the Snowflake UI, go to **Data** > **Databases**, open your database, and look under **Schemas**. You can use an existing schema such as `PUBLIC`, or create generic project schemas such as `RAW`, `SILVER`, and `GOLD`.

Programmatic method: list schemas in a database:

```sql
SHOW SCHEMAS IN DATABASE <database_name>;
```

For a simple demo setup, use `RAW`. To create it, run:

```sql
CREATE SCHEMA IF NOT EXISTS raw;
```

If Snowflake says the session does not have a current database, use a qualified schema name:

```sql
CREATE SCHEMA IF NOT EXISTS <database_name>.raw;
```

Or set the database first:

```sql
USE DATABASE <database_name>;
CREATE SCHEMA IF NOT EXISTS raw;
```

</details>

#### `warehouse`

<details>
<summary>How to find this value</summary>

Use the warehouse Bruin should use for query execution. In the Snowflake UI, go to **Admin** > **Warehouses**. Common names include `COMPUTE_WH`, `XSMALL_WH`, and `LOAD_WH`.

Programmatic method: list warehouses available to you:

```sql
SHOW WAREHOUSES;
```

If your worksheet already has a warehouse selected, you can also run:

```sql
SELECT CURRENT_WAREHOUSE();
```

For a simple demo setup, `COMPUTE_WH` is often the easiest value to try.

</details>

#### `role`

<details>
<summary>How to find this value</summary>

This is optional. Use it when Bruin should run with a specific Snowflake role. In the Snowflake UI, go to **Admin** > **Users & Roles** > **Roles**.

Programmatic method: show the role currently active in your worksheet:

```sql
SELECT CURRENT_ROLE();
```

To inspect roles granted to a user, run:

```sql
SHOW GRANTS TO USER <username>;
```

</details>

#### `region`

<details>
<summary>How to find this value</summary>

This is the Snowflake account region. In the Snowflake UI, you can find it under **Account Details**.

Programmatic method: run:

```sql
SELECT CURRENT_REGION();
```

</details>

#### `private_key_path`

<details>
<summary>How to get this value</summary>

Use this only for key-pair authentication. It is the local path to the private key file generated for Bruin, such as `rsa_key.p8`. The file can be unencrypted or passphrase-protected.

Programmatic method: after generating the key, print its absolute path from your terminal:

```bash
realpath rsa_key.p8
```

</details>

#### `private_key`

<details>
<summary>How to get this value</summary>

Use this only for key-pair authentication when you want to paste the private key contents directly into `.bruin.yml` instead of referencing a file path. The key can be unencrypted or passphrase-protected.

Programmatic method: print the private key contents from your terminal:

```bash
cat rsa_key.p8
```

</details>

#### `token`

<details>
<summary>How to get this value</summary>

Use this only for OAuth authentication. It is an OAuth access token issued for the Snowflake user, either by Snowflake OAuth or by an external OAuth provider configured as a Snowflake security integration. Access tokens expire, so refresh the value in `.bruin.yml` when it does.

Programmatic method: list the OAuth security integrations configured in your account:

```sql
SHOW SECURITY INTEGRATIONS;
```

</details>

### Password Authentication

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          password: "XXXXXXXXXX"
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
          region: "eu-west1" # required
```

### Custom Host and Port

You can override the Snowflake endpoint with optional `host` and `port` fields:

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          account: "organization-account"
          username: "sfuser"
          password: "your-password"
          region: "eu-west1"
          database: "dev"
          host: "snowflake.example.com"
          port: 8443
```

Set `host` to a hostname or IP address without a URL scheme or port. The `account`
field is still required for authentication. If omitted, `host` is derived from
the account and region, and `port` defaults to `443`. Connections use HTTPS;
these options do not enable plain HTTP endpoints.

### Key-Pair Authentication

For key-pair authentication, first generate a private/public key pair and register the public key with your Snowflake user. Then configure Bruin with the private key. Bruin can read the private key from a file path or directly from the `.bruin.yml` file. If the private key is encrypted, put the passphrase in `password`.

#### Step 1: Generate a key pair

Open your terminal and run one of the following commands to create a key pair. If you're using a Mac, OpenSSL should be installed by default, so no additional setup is required. For Linux or Windows, you may need to [install OpenSSL first](https://docs.openssl.org/3.4/man7/ossl-guide-introduction/).

Unencrypted private key:

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
```

Passphrase-protected private key (OpenSSL will prompt for the passphrase):

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -v2 aes-256-cbc -out rsa_key.p8
openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
```

#### Step 2: Set the public key for your Snowflake user

Log into Snowflake as an admin, create a new SQL worksheet/file, and run the following command (don't forget the single quotes around the key). When pasting the public key from the `.pub` file, exclude the `-----BEGIN PUBLIC KEY-----` and `-----END PUBLIC KEY-----` lines:

```sql
ALTER USER your_snowflake_username
SET RSA_PUBLIC_KEY='your_public_key_here';
```

#### Step 3: Verify the public key in Snowflake

```sql
DESC USER your_snowflake_username;
```

This will show a column named `RSA_PUBLIC_KEY`. You should see your actual key there.

#### Step 4: Configure Bruin with the private key

Choose one of the following private-key options in your `.bruin.yml` file. If the private key is passphrase-protected, add `password` with that passphrase. Bruin uses it to decrypt the key when both the key and the password are set.

##### Option 1: Private key file path

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
          region: "eu-west1" # required
          private_key_path: "path/to/private_key" # required for this option
```

##### Option 2: Private key content

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
          region: "eu-west1" # required
          private_key: |
            -----BEGIN PRIVATE KEY-----
            OEKLvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEIAoIBAQC0Xc2pIYcLxdve
            E+J5c5f...
            -----END PRIVATE KEY-----
```

##### Option 3: Passphrase-protected private key

Set `password` to the passphrase you used when generating the key. This works with either `private_key_path` or `private_key`.

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          password: "your_key_passphrase" # passphrase used to encrypt the private key
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
          region: "eu-west1" # required
          private_key_path: "path/to/rsa_key.p8"
```

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          password: "your_key_passphrase"
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
          region: "eu-west1" # required
          private_key: |
            -----BEGIN ENCRYPTED PRIVATE KEY-----
            OEKLvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEIAoIBAQC0Xc2pIYcLxdve
            E+J5c5f...
            -----END ENCRYPTED PRIVATE KEY-----
```

For more details on how to set up key-pair authentication, see [Snowflake's key-pair authentication guide](https://docs.snowflake.com/en/user-guide/key-pair-auth).

### OAuth Authentication

Set `token` to an OAuth access token for the Snowflake user. Do not set `private_key` or `private_key_path`, since key-pair authentication takes precedence.

```yaml
    connections:
      snowflake:
        - name: "connection_name"
          username: "sfuser"
          token: "your_oauth_access_token"
          account: "organization-account"
          database: "dev"
          schema: "schema_name" # optional
          warehouse: "warehouse_name" # optional
          role: "data_analyst" # optional
```

OAuth tokens are not passed to ingestr, so use password or key-pair authentication for Snowflake connections used by ingestr assets.

For more details, see [Snowflake's OAuth guide](https://docs.snowflake.com/en/user-guide/oauth-intro).

## Query Tags

When the `--query-annotations` flag is enabled, Bruin sets Snowflake's [`QUERY_TAG`](https://docs.snowflake.com/en/sql-reference/parameters#query-tag) on the queries it runs for an asset, its quality checks and its sensors. This makes it easy to trace queries back to their source asset and pipeline in Snowflake's `QUERY_HISTORY`.

The tag is a JSON string containing:

| Field      | Description                          |
|------------|--------------------------------------|
| `asset`    | The name of the asset being executed |
| `type`     | The query type (see below)           |
| `pipeline` | The pipeline the asset belongs to    |

`type` tells what the query was for:

| `type`         | Queries                                                                                  | Extra fields                       |
|----------------|------------------------------------------------------------------------------------------|------------------------------------|
| `main`         | The asset's query, and the lookups Bruin runs before it (creating the schema, checking that the table exists, reading its columns) | the asset's `meta` and `tags`      |
| `column_check` | Column checks such as `not_null` or `unique`                                             | `column_name`, `column_check_type` |
| `custom_check` | Custom checks                                                                            | `custom_check_name`                |
| `sensor`       | Table and query sensors                                                                  | `sensor_type` (`table` or `query`) |

Fields passed with `--query-annotations` are added to every tag.

### Long query tags

Snowflake limits `QUERY_TAG` to 2,000 characters. When a tag is longer, Bruin keeps only the fields that identify the query (`asset`, `asset_name`, `pipeline`, `type`, the check and sensor fields above, and `project`, `run_id`, `try_number`, `agent_id`, `agent_thread_id`, `agent_message_id`, `source` and `dashboard_id`), and drops the rest, such as `meta`, `tags` and other custom fields. If even those fields don't fit, the query runs without a tag.

### Adding custom metadata to query tags

You can include your own key-value pairs in the query tag by using the `tags` and `meta` fields on the asset definition. The `meta` fields are merged directly into the tag JSON, and `tags` is included as an array.

```bruin-sql
/* @bruin
name: events.install
type: sf.sql
materialization:
    type: table

tags:
  - production
  - critical

meta:
  owner: data-team
  cost-center: engineering
@bruin */

select user_id, ts, platform, country
from analytics.events
where event_name = "install"
```

This produces a query tag like:

```json
{"asset":"events.install","type":"main","pipeline":"my_pipeline","owner":"data-team","cost-center":"engineering","tags":["production","critical"]}
```

You can query these tags in Snowflake:

```sql
select
    query_id,
    parse_json(query_tag):asset::string as asset,
    parse_json(query_tag):pipeline::string as pipeline,
    parse_json(query_tag):owner::string as owner
from table(information_schema.query_history())
where try_parse_json(query_tag):asset is not null
order by start_time desc;
```

## Overriding the warehouse per asset

By default, Bruin runs every query on the warehouse configured on the connection. You can override the warehouse for a specific asset under the top-level `snowflake:` block (`snowflake.warehouse`, or `parameters.warehouse` for backward compatibility). When set, Bruin runs that asset on a dedicated Snowflake connection whose warehouse is the overridden one, without changing the connection default used by other assets.

If the overridden warehouse can't be used (for example the role lacks `USAGE` on it, or the account can't resume it), Bruin logs a warning and falls back to the connection's default warehouse so the run isn't broken by the override.

```bruin-sql
/* @bruin
name: events.install
type: sf.sql
materialization:
    type: table

snowflake:
    warehouse: BIG_WH
@bruin */

select user_id, ts, platform, country
from analytics.events
where event_name = 'install'
```

## Snowflake asset options (`snowflake:`)

The top-level `snowflake:` block configures Snowflake-specific materialization, governance, and execution options (also inheritable via `default.snowflake` in `pipeline.yml`):

| Field | Type | Applies To | Description |
|-------|------|------------|-------------|
| `warehouse` | String | All `sf.sql` | Per-asset virtual warehouse override (also required for `dynamic_table`). |
| `transient` | Boolean | `table`, `dynamic_table` | Creates a `TRANSIENT` table or dynamic table (no Fail-safe period; not supported on Iceberg tables). |
| `copy_grants` | Boolean | `table`, `view`, `dynamic_table` | Appends `COPY GRANTS` on `CREATE OR REPLACE` statements to preserve existing object grants. |
| `secure` | Boolean | `view` | Creates a `SECURE VIEW`. |
| `automatic_clustering` | Boolean | `table` (clustered) | Runs `ALTER TABLE ... RESUME RECLUSTER` (`true`) or `SUSPEND RECLUSTER` (`false`) after every run, including incremental runs. |
| `data_retention_time_in_days` | Integer (`0`-`90`) | `table`, `dynamic_table` | Sets `DATA_RETENTION_TIME_IN_DAYS`. |
| `change_tracking` | Boolean | `table`, `view`, `dynamic_table` | Sets `CHANGE_TRACKING = TRUE\|FALSE`. |
| `query_tag` | String | All `sf.sql` | Sets a custom Snowflake `QUERY_TAG` (or adds `query_tag` when `--query-annotations` is enabled). |
| `target_lag` | String | `dynamic_table` | Required freshness target for `dynamic_table` (e.g. `1 hour`, `30 minutes`, or `DOWNSTREAM`). |
| `refresh_mode` | String | `dynamic_table` | Refresh mode: `AUTO`, `FULL`, or `INCREMENTAL`. |
| `initialize` | String | `dynamic_table` | Initial refresh behavior: `ON_CREATE` or `ON_SCHEDULE`. |
| `tags` | Map | `table`, `view`, `dynamic_table` | Attaches Snowflake object tags via `WITH TAG (...)`. |
| `row_access_policy` | String | `table`, `view`, `dynamic_table` | Attaches a row access policy via `WITH ROW ACCESS POLICY ...`. |
| `grants` | Map | `table`, `view`, `dynamic_table` | Map of privilege to role list (e.g. `SELECT: ["ANALYST_ROLE"]`) emitted as `GRANT` statements after every run, including incremental runs. |
| `external_volume` | String | Iceberg `table` | External volume for Snowflake-managed Iceberg tables. |
| `base_location` | String | Iceberg `table` | Base storage path for Snowflake-managed Iceberg tables. |

### Dynamic tables (`materialization.type: dynamic_table`)

```bruin-sql
/* @bruin
name: analytics.daily_orders_dt
type: sf.sql
materialization:
  type: dynamic_table
  cluster_by:
    - order_date
snowflake:
  warehouse: TRANSFORM_WH
  target_lag: 1 hour
  refresh_mode: INCREMENTAL
  initialize: ON_CREATE
  transient: true
  copy_grants: true
@bruin */

select order_date, count(*) as orders
from raw.orders
group by 1
```

### Overriding the warehouse at run time (urgent reruns)

The `warehouse` parameter supports Jinja templating, so you can drive it from a [pipeline variable](../assets/templating/templating.md) and override it at run time for one-off urgent reruns on a larger warehouse — without editing the asset.

Reference a `warehouse` variable in the asset and declare its default in `pipeline.yml`:

```bruin-sql
/* @bruin
name: events.install
type: sf.sql
materialization:
    type: table

parameters:
    warehouse: "{{ var.warehouse }}"
@bruin */

select user_id, ts, platform, country from analytics.events
```

```yaml
# pipeline.yml
variables:
    warehouse:
        type: string
        default: COMPUTE_WH
```

Normal runs use the default (`COMPUTE_WH`). For an urgent rerun, override it for that single run with `--var`:

```bash
bruin run --var '{"warehouse":"BIG_WH"}' ./my-pipeline
```


## Iceberg tables

Set `table_format: iceberg` to create a [Snowflake-managed Iceberg table](https://docs.snowflake.com/en/user-guide/tables-iceberg) instead of a native table.

```bruin-sql
/* @bruin
name: analytics.orders
type: sf.sql
materialization:
    type: table
    table_format: iceberg

snowflake:
    external_volume: my_external_volume # optional
    base_location: analytics/orders     # optional
@bruin */

select order_id, status from raw.orders
```

| Field | Description |
| --- | --- |
| `snowflake.external_volume` | Optional. The [external volume](https://docs.snowflake.com/en/user-guide/tables-iceberg-configure-external-volume) for the table's files. Defaults to the schema, database, or account `EXTERNAL_VOLUME`. |
| `snowflake.base_location` | Optional. Folder for the table's files inside the volume. Defaults to `<database>/<schema>/<table>`. Snowflake adds a [random suffix](https://docs.snowflake.com/en/release-notes/bcr-bundles/2025_01/bcr-1873) to the folder, and a new one each time the table is recreated. |

Both can also be set for every asset in the pipeline under `default.snowflake` in `pipeline.yml`; values on the asset override them.

Things to know:

- **Types:** Iceberg tables don't support `TIMESTAMP_TZ`, `VARIANT`, or `NUMBER` without precision. Cast timestamps to microseconds, for example `current_timestamp()::timestamp_ltz(6)`. See [Iceberg data types](https://docs.snowflake.com/en/user-guide/tables-iceberg-data-types).
- **Existing tables:** Snowflake can't convert a regular table or a view to an Iceberg table, or the other way around. Run the asset once with `--full-refresh` to drop the existing object and create the right type. Without it, an Iceberg asset over a regular table or view fails. Assets with `refresh_restricted: true` never run a full refresh, so drop the object yourself.
- **Recreating:** `create+replace` and full refreshes recreate the Iceberg table, which gives it new metadata and files. If other engines read the table and it must keep its identity, use `merge`, `append`, or `ddl` and set `refresh_restricted: true`.
- **Permissions:** Snowflake needs access to the volume's bucket; see Snowflake's setup guides for [Google Cloud Storage](https://docs.snowflake.com/en/user-guide/tables-iceberg-configure-external-volume-gcs) and [Amazon S3](https://docs.snowflake.com/en/user-guide/tables-iceberg-configure-external-volume-s3). On Google Cloud Storage it also needs `storage.buckets.get`, or creating a table fails with "Query needs to be retried to setup external volume".

## Snowflake Assets

### `sf.sql`

Runs a materialized Snowflake asset or a Snowflake script. For detailed parameters, you can check [Definition Schema](../assets/definition-schema.md) page.

Asset names may be `table`, `schema.table`, or `database.schema.table`. With a three-part name Bruin auto-creates both the database (`CREATE DATABASE IF NOT EXISTS`) and the schema within it, so the connection's role needs the `CREATE DATABASE` privilege.

#### Example: Create a table using table materialization

```bruin-sql
/* @bruin
name: events.install
type: sf.sql
materialization:
    type: table
@bruin */

select user_id, ts, platform, country
from analytics.events
where event_name = "install"
```

#### Example: Run a Snowflake script

```bruin-sql
/* @bruin
name: events.install
type: sf.sql
@bruin */

create temp table first_installs as
select 
    user_id, 
    min(ts) as install_ts,
    min_by(platform, ts) as platform,
    min_by(country, ts) as country
from analytics.events
where event_name = "install"
group by 1;

create or replace table events.install
select
    user_id, 
    i.install_ts,
    i.platform, 
    i.country,
    a.channel,
from first_installs as i
join marketing.attribution as a
    using(user_id)
```

### `sf.sensor.table`

Sensors are a special type of assets that are used to wait on certain external signals.

Checks if a table exists in Snowflake, runs by default every 30 seconds until this table is available.

```yaml
name: string
type: string
parameters:
    table: string
    poke_interval: int (optional)
    timeout: duration (optional)
```

**Parameters**:

- `table`: In `database_id.schema_id.table_id` or `schema_id.table_id` format. If `schema_id.table_id` is provided, the database will be taken from the database configuration in the `.bruin.yml`.
- `poke_interval`: The interval between retries in seconds (default 30 seconds).
- `timeout`: How long to wait before the sensor fails. Uses single-unit duration syntax (`s`, `m`, `h`, `d`, `ms`, `ns`), e.g. `1h` or `90m`. Defaults to `24h`. See [Sensor Timeout](/assets/sensor#timeout).

### `sf.sensor.query`

Checks if a query returns any results in Snowflake, runs by default every 30 seconds until this query returns any results.

```yaml
name: string
type: string
parameters:
    query: string
    poke_interval: int (optional)
    timeout: duration (optional)
```

**Parameters:**

- `query`: Query you expect to return any results
- `poke_interval`: The interval between retries in seconds (default 30 seconds).
- `timeout`: How long to wait before the sensor fails. Uses single-unit duration syntax (`s`, `m`, `h`, `d`, `ms`, `ns`), e.g. `1h` or `90m`. Defaults to `24h`. See [Sensor Timeout](/assets/sensor#timeout).

#### Example: Partitioned upstream table

Checks if the data available in upstream table for end date of the run.

```yaml
name: analytics_123456789.events
type: sf.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where dt = "{{ end_date }}")
```

#### Example: Streaming upstream table

Checks if there is any data after end timestamp, by assuming that older data is not appended to the table.

```yaml
name: analytics_123456789.events
type: sf.sensor.query
parameters:
    query: select exists(select 1 from upstream_table where inserted_at > "{{ end_timestamp }}")
```

### `sf.seed`

`sf.seed` is a special type of asset used to represent CSV files that contain data that is prepared outside of your pipeline that will be loaded into your Snowflake database. Bruin supports seed assets natively, allowing you to simply drop a CSV file in your pipeline and ensuring the data is loaded to the Snowflake database.

You can define seed assets in a file ending with `.asset.yml` or `.asset.yaml`:

```yaml
name: dashboard.hello
type: sf.seed

parameters:
    path: seed.csv
```

**Parameters**:

- `path`: The path to the CSV file that will be loaded into the data platform. This can be a relative file path (relative to the asset definition file) or an HTTP/HTTPS URL to a publicly accessible CSV file.

> [!WARNING]
> When using a URL path, column validation is skipped during `bruin validate`. Column mismatches will be caught at runtime.

#### Examples: Load csv into a Snowflake database

The examples below show how to load a CSV into a Snowflake database.

```yaml
name: dashboard.hello
type: sf.seed

parameters:
    path: seed.csv
```

Example CSV:

```csv
name,networking_through,position,contact_date
Y,LinkedIn,SDE,2024-01-01
B,LinkedIn,SDE 2,2024-01-01
```

### `sf.source`

Defines Snowflake source assets for documenting existing tables and views in your Snowflake database. These assets don't execute, but their quality checks do. They are useful for:

- Documenting existing Snowflake tables and views
- Adding column descriptions and metadata
- Establishing lineage relationships
- Query preview functionality in the VSCode extension

#### Example: Document an existing Snowflake table

```yaml
name: RAW.CUSTOMER_DATA
type: sf.source
description: "Raw customer data ingested from the CRM system"
connection: snowflake-default

tags:
  - raw
  - crm
domains:
  - customers

meta:
  business_owner: "Customer Success Team"
  data_steward: "data-eng@company.com"
  refresh_frequency: "daily"

depends:
  - RAW.CRM_SYNC

columns:
  - name: CUSTOMER_ID
    type: "NUMBER"
    description: "Unique identifier for each customer"
  - name: FIRST_NAME
    type: "VARCHAR"
    description: "Customer first name"
  - name: LAST_NAME
    type: "VARCHAR"
    description: "Customer last name"
  - name: SIGNUP_DATE
    type: "TIMESTAMP_NTZ"
    description: "Date and time the customer signed up"
  - name: ACCOUNT_STATUS
    type: "VARCHAR"
    description: "Current account status such as active, inactive, or suspended"
```
