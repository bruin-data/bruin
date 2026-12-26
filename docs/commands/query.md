# Query Command

The `query` command executes and retrieves the results of a query on a specified connection and returns the results in table format, JSON, or CSV.

You can run it in three modes:

- **Direct query**: provide `--connection` and `--query`
- **Asset query**: provide `--asset` (optional `--environment`) to execute the SQL from an asset file
- **Auto-detect**: provide `--asset` + `--query` to run an ad-hoc query using the asset's connection and dialect
- **Semantic query**: provide `--semantic-model` with `--asset` or `--pipeline` to query a [semantic model](/core-concepts/semantic-layer)

**Flags:**

| Flag                 | Alias | Description                                                                 |
|----------------------|-------|-----------------------------------------------------------------------------|
| `--connection`       | `-c`  | The name of the connection to use (direct query mode).                     |
| `--query`            | `-q`  | The SQL query to execute.                                                  |
| `--asset`            |       | Path to a SQL asset file within a Bruin pipeline.                          |
| `--pipeline`         |       | Path to a Bruin pipeline. Used with `--semantic-model` when no asset is provided. |
| `--environment`      | `--env` | Target environment name as defined in `.bruin.yml`.                      |
| `--semantic-model`   |       | Semantic model name to compile and query.                                  |
| `--metric`           |       | Semantic metric to select. Can be passed multiple times.                   |
| `--dimension`        |       | Semantic dimension to select. Use `name:granularity` for time dimensions. Can be passed multiple times. |
| `--filter`           |       | Semantic filter as JSON, for example `{"dimension":"country","operator":"equals","value":"US"}`. Can be passed multiple times. |
| `--segment`          |       | Semantic segment to apply. Can be passed multiple times.                   |
| `--sort`             |       | Semantic sort field. Use `name:asc` or `name:desc`. Can be passed multiple times. |
| `--var`              |       | Set a Jinja template variable for query rendering. Supports flat, dot-notation nested, and JSON values. Can be passed multiple times. See [Template variables](#template-variables). |
| `--start-date`       |       | Start date for query variables in `YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS`.    |
| `--end-date`         |       | End date for query variables in `YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS`.      |
| `--limit`            | `-l`  | Limit the number of rows returned. A smaller limit in the query is kept.   |
| `--timeout`          | `-t`  | Timeout for query execution in seconds (default: 1000).                    |
| `--output [format]`  | `-o`  | Output type: `plain`, `json`, `csv`.                                       |
| `--export`           |       | Export results to a CSV file.                                              |
| `--split-rows`       |       | Split export into multiple CSV files with at most this many rows per file (requires `--export`). |
| `--config-file`      |       | The path to the `.bruin.yml` file.                                         |
| `--dangerously-bypass-soft-limits` | | Bypass BigQuery soft query limits configured on the connection. |

## Example

```bash
bruin query --connection my_connection --query "SELECT * FROM table"
```

**Example output:**

```plaintext
+-------------+-------------+----------------+
|   Column1   |   Column2   |    Column3     |
+-------------+-------------+----------------+
| Value1      | Value2      | Value3         |
| Value4      | Value5      | Value6         |
| Value7      | Value8      | Value9         |
+-------------+-------------+----------------+
```

## Splitting Large Exports

When exporting large query results, you can use `--split-rows` to split the output into multiple CSV files. This is useful when:

- Your query returns millions of rows that are too large for a single file
- You need to process the data in chunks
- You're working with tools that have file size limitations

**Example:**

```bash
# Export a large table, splitting into files of 400,000 rows each
bruin query --connection my_connection --query "SELECT * FROM large_table" --export --split-rows 400000
```

If your query returns 1,000,000 rows with `--split-rows 400000`, you'll get 3 files:

- `query_result_<timestamp>_part1.csv` (400,000 rows)
- `query_result_<timestamp>_part2.csv` (400,000 rows)
- `query_result_<timestamp>_part3.csv` (200,000 rows)

Each file includes the header row with column names.

## Query logs

Every query is logged to `logs/queries/` in the repository root, including all result rows. Set `BRUIN_QUERY_LOG_MAX_ROWS` to keep only the first N rows per log; a capped log also records `row_count` and `rows_truncated: true`. Unset, `0`, or an invalid value keeps every row. The query output itself is never capped.

```bash
BRUIN_QUERY_LOG_MAX_ROWS=25 bruin query --connection my_connection --query "SELECT * FROM large_table"
```

## Template variables

You can inject Jinja template variables into a query with `--var`. The flag can be passed multiple times and supports flat, nested, and JSON values, so you can test dashboard-style SQL — including nested `filters.*` variables — directly from the CLI.

**Flat variables:**

```bash
bruin query --connection my_connection \
  --query "SELECT * FROM events WHERE date >= '{{ start_date }}'" \
  --var start_date=2026-05-20
```

**Nested variables (dot-notation):**

Use a dotted key to build a nested object. This matches the nested `filters` object the dashboard runtime injects, so <span v-pre>`{{ filters.start_date }}`</span> resolves as expected:

```bash
bruin query --connection my_connection \
  --query "SELECT * FROM events WHERE date >= '{{ filters.start_date }}'" \
  --var filters.start_date=2026-05-20 \
  --var filters.end_date=2026-05-27
```

**Nested variables (JSON):**

You can also pass a whole object (or array) as a JSON value:

```bash
bruin query --connection my_connection \
  --query "SELECT * FROM events WHERE date >= '{{ filters.start_date }}'" \
  --var filters='{"start_date":"2026-05-20","end_date":"2026-05-27"}'
```

Scalar values are kept as literal strings (matching how pipeline variables work in YAML); only values that look like a JSON object or array are parsed as JSON.

## Schema prefixes

If the selected environment has a [`schema_prefix`](/getting-started/devenv#schema-based-environments) or [`table_prefix`](/getting-started/devenv#table-prefixes), `bruin query` reads from the developer tables the same way `bruin run` does. This applies in direct, asset and auto-detect modes:

- `{{ schema_prefix }}` and `{{ table_prefix }}` render to the prefixes of the environment given with `--environment`.
- Each `schema.table` reference points at `<schema_prefix>schema.<table_prefix>table` if that table exists on the connection. Tables without a prefixed copy are read as they are. With `--asset`, references to the asset's own table point at its prefixed name, as in `bruin run`.

```bash
# .bruin.yml: environment "dev" has schema_prefix: jane_
# jane_raw.events exists, jane_raw.users does not
bruin query --env dev --connection my_connection \
  --query "SELECT * FROM raw.events JOIN raw.users USING (user_id)"
# runs: SELECT * FROM jane_raw.events JOIN raw.users USING (user_id)
```

Bruin reads the list of tables from the connection to decide what to rewrite. The query that was executed is returned in the `query` field of `--output json`.

Semantic queries prefix every `schema.table` reference without checking that the prefixed table exists, the same as [`bruin semantic check`](/commands/semantic).

## Querying MongoDB

MongoDB connections (`mongo` and `mongo_atlas`) are not SQL, so the `--query` value is a JSON object describing a single **find** or **aggregation** against one collection instead of a SQL statement. The returned documents are flattened into a table: columns are the union of the top-level fields (in first-seen order), and nested documents and arrays are shown as JSON.

The envelope fields are:

| Field        | Description                                                                 |
|--------------|-----------------------------------------------------------------------------|
| `collection` | **Required.** The collection to query.                                      |
| `filter`     | Find filter document. Defaults to `{}` (all documents).                     |
| `projection` | Find projection, e.g. `{"name":1,"_id":0}`.                                 |
| `sort`       | Find sort, e.g. `{"age":-1}`.                                               |
| `limit`      | Maximum number of documents to return.                                      |
| `skip`       | Number of documents to skip.                                                |
| `aggregate`  | Aggregation pipeline (an array of stages). Mutually exclusive with `filter`/`projection`/`sort`. |
| `database`   | Override the connection's configured database for this query.               |

Values are parsed as [MongoDB Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/), so query operators such as `$gt`, `$and`, and `$match` pass through unchanged while type wrappers such as `{"$oid":"..."}` and `{"$date":"..."}` are interpreted as the corresponding BSON types.

> [!NOTE]
> The SQL-oriented `--limit` flag does not apply to MongoDB queries. Set `"limit"` inside the
> envelope instead.

**Find example:**

```bash
bruin query --connection my_mongo \
  --query '{"collection":"users","filter":{"age":{"$gt":21}},"sort":{"age":-1},"limit":10}'
```

```plaintext
+--------------------------+-------+-----+-----------+----------------+
|           _id            | name  | age |   tags    |    address     |
+--------------------------+-------+-----+-----------+----------------+
| 6a3bb9d9ca6a1b41199df8a5 | carol | 41  | ["x"]     |                |
| 6a3bb9d9ca6a1b41199df8a3 | alice | 30  | ["a","b"] | {"city":"NYC"} |
+--------------------------+-------+-----+-----------+----------------+
```

**Aggregation example:**

```bash
bruin query --connection my_mongo \
  --query '{"collection":"orders","aggregate":[{"$group":{"_id":"$status","n":{"$sum":1}}}]}'
```

## Semantic Queries

Semantic query mode compiles metrics, dimensions, segments, filters, joins, and windows from YAML models in the repository-level `semantic` directory. See the [semantic layer documentation](/core-concepts/semantic-layer) for model syntax.

Use an asset path when you want Bruin to infer the pipeline, connection, and SQL dialect from an existing SQL asset:

```bash
bruin query \
  --asset ./pipelines/daily-orders/assets/orders.sql \
  --semantic-model orders \
  --dimension order_date:month \
  --metric revenue \
  --metric avg_order_value \
  --filter '{"dimension":"country","operator":"equals","value":"US"}' \
  --segment completed \
  --sort order_date:asc \
  --output json
```

Use a pipeline path when there is no anchor asset. In this mode, pass the connection explicitly, or set `source.connection` on the semantic model and leave out `--connection`:

```bash
bruin query \
  --pipeline ./pipelines/daily-orders \
  --connection warehouse \
  --semantic-model orders \
  --dimension customers.country \
  --metric revenue \
  --sort revenue:desc \
  --output csv
```

Semantic query mode cannot be combined with `--query`. To validate semantic models or run their quality checks, see the [`semantic` command](/commands/semantic).
