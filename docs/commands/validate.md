# `validate` Command

The `validate` command checks the Bruin pipeline configurations for all pipelines in a specified directory or validates a single asset.
SQL dependency inference uses the selected environment's schema prefix and full refresh restrictions, just as `bruin run` does. Policies and `input_asset` references still use the names declared in the pipeline.

## Usage

```bash
bruin validate [path to pipelines] [flags]
```

<img alt="Bruin - validate" src="/validate.gif" style="margin: 10px;" />

**Arguments:**

- **[path to pipelines]:** Path to the pipeline directory or a specific asset.
Defaults to the current directory (".") if not provided.

**Flags:**

| Flag                     | Alias     | Description                                                                 |
|--------------------------|-----------|-----------------------------------------------------------------------------|
| `--environment`          | `-e, --env` | Specifies the environment to use for validation.                          |
| `--force`                | `-f`       | Forces validation even if the environment is a production environment.     |
| `--output [format]`      | `-o`       | Specifies the output type, possible values: `plain`, `json`.               |
| `--exclude-warnings`     |            | Excludes warnings from the validation output.                              |
| `--config-file`          |            | The path to the `.bruin.yml` file.                                           |
| `--exclude-tag`          |            | Excludes assets with the given tag from validation.                          |
| `--var`                  |            | Override pipeline variables with custom values.                              |
| `--fast`                 |            | Checks SQL locally and skips warehouse dry runs and [agent rules](../getting-started/policies.md#agent-rules). |
| `--exclude-paths`        |            | Excludes the given paths from the folders that are searched during validation. |
| `--full-refresh`         |            | Validate in full refresh mode. SQL dependency inference respects the selected environment's `full_refresh_restricted` setting. |

For supported SQL assets, template rendering failures and SQL syntax errors fail validation even with `--fast --exclude-warnings`. Missing dependencies and syntax the parser cannot classify remain warnings. Use `bruin render` to inspect the rendered SQL before fixing it.

SQL syntax diagnostics show the asset file range followed by the rendered range, for example `orders.sql:9:16-9:21 (rendered 8:16-8:21)`. Lines and columns start at 1 and the end is exclusive. Generated SQL points to the Jinja expression that produced it. If the source is unavailable, only the rendered location is shown.

For CI that checks the exit code, use plain output. With `--output json`, validation reports critical issues as `"severity": "critical"` and exits 0 if it successfully produced the report. Check the JSON for critical issues before continuing.

Local SQL validation reports up to three parser errors per asset, including errors in later statements. A later syntax error can fail validation even when the first statement only uses unrecognized syntax. Query execution still stops at the first parse error.

### Variable Schema Warnings

Pipeline validation checks [custom variable schemas and values](../variables/custom.md) as warnings, including with `--fast`. Each variable is checked independently, and values from `--var` or `--variant` are checked in place of the declared defaults. These warnings do not change the exit status or block `bruin run`. Missing variable defaults remain errors, as before.

Legacy `int` types and unquoted YAML `null` types are normalized only for this check; runtime values and exported schemas are unchanged. Variables with `$ref` schemas are skipped with a warning, without resolving local, file, or network references. Use `--exclude-warnings` to skip these checks.

### SQL diagnostic codes

`SQL001` means `WHERE` needs a condition. `SQL003` means a table name is missing. For tokenizer errors, `SQL002` identifies an unterminated string, `SQL005` an unterminated quoted identifier, and `SQL004` an invalid token. For an unclosed quote, the position points to the opening delimiter.

### Dry-run Validation

One of the beneficial features of the `validate` command is the ability to perform a dry-run validation on the destination data platform. This means, effectively Bruin runs a dry-run version of the query to ensure that the query is valid and can be executed on the destination data platform. This gives a very strong peace of mind in terms of the accuracy of the queries from a syntactical and semantical perspective, and also ensures that the query can be executed on the destination data platform.

Dry-run is automatically enabled for BigQuery and Snowflake. DuckDB assets and their custom checks are checked with `EXPLAIN`, which catches syntax errors and misspelled tables and columns without running the query; a table that another asset in the pipeline builds is not reported as missing before its first run.

Semantic models in the repository-level `semantic/` directory are also validated. Model structure is checked on every run, including `--fast` and asset-scoped validation. Dedicated `source.query` values and parenthesized `source.table` subqueries are dry-run against a pipeline SQL connection when one is available.

However, there are also scenarios where dry-run is not the best suited tool:

- Dry-run requires all the tables/views to be there, which means if you are running validation on a table that you haven't created yet, it'll fail.
- Due to the same reason, dry-run will also fail if you are adding a new column to a table and its upstream, but you haven't created them in the destination yet.

In the end, it is better to treat dry-run as an extra check, and accept that it might give false negatives from time to time.

## Examples

**1. Validate all pipelines in the current directory:**

```bash
bruin validate
```

**2. Validate with JSON output:**

```bash
bruin validate --output json

```

**3. Validate a specific asset:**

```bash
bruin validate path/to/specific-asset

```

**4. Validate while excluding specific paths:**

```bash
bruin validate --exclude-paths path/to/exclude1 --exclude-paths path/to/exclude2
```
