# `semantic` Command

The `semantic` command validates [semantic layer](/core-concepts/semantic-layer) models, runs their [quality checks](/core-concepts/semantic-layer#quality-checks), and detects anomalies in their metrics.

All subcommands load every model in the `semantic` directory next to `.bruin.yml` so joins and checks can reference other models. When `--config-file` or `BRUIN_CONFIG_FILE` points outside the current repository and no path is given, Bruin checks the current repository's `semantic` directory first, then falls back to the one next to `.bruin.yml`.

## `semantic validate`

Validates every semantic model and its quality checks. When a model has a connection, Bruin also validates it against the warehouse.

```bash
bruin semantic validate [path to semantic directory] [flags]
```

Bruin runs two checks:

1. **Structural validation** always runs. It checks model schemas, metric references, joins, window definitions, and check definitions.
2. **Warehouse validation** runs when a connection is available. Bruin compiles a query for each dimension, time granularity, metric, joined dimension, segment, and check:
   - On BigQuery, Snowflake, Postgres, and DuckDB, Bruin uses dry run or `EXPLAIN` to resolve tables and columns without reading data.
   - On other platforms, Bruin runs each query with `WHERE 1 = 0` so the warehouse plans it without returning rows.

Bruin resolves the connection from `--connection`, falling back to `source.connection` on the model:

- Models without a connection get structural validation only, with a warning.
- If `source.connection` is missing from the selected environment, Bruin reports a warning so validation can still pass in credential-free environments like CI.
- If `--connection` names a connection that does not exist, the command fails.

If a model sets `domain` and the repository has a `glossary.yml` that does not define it, Bruin reports a warning. Without a glossary file, `domain` is not checked.

**Flags:**

| Flag            | Alias         | Description                                                                       |
|-----------------|---------------|-----------------------------------------------------------------------------------|
| `--environment` | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to model tables. |
| `--config-file` |               | Path to `.bruin.yml`. Defaults to the one at the repository root.                 |
| `--connection`  | `-c`          | Connection to use for every model. Overrides `source.connection`.                 |
| `--model`       | `-m`          | Only validate this model (repeatable).                                            |
| `--output`      | `-o`          | Output format: `plain` or `json`.                                                 |

**Examples:**

```bash
# Validate every model using the connections set in model files
bruin semantic validate

# Validate one model against a specific connection
bruin semantic validate --model orders --connection warehouse

# JSON output for CI
bruin semantic validate --output json
```

Exits with code 1 if any model is invalid.

## `semantic check`

Runs quality checks defined on semantic models and reports each result.

```bash
bruin semantic check [path to semantic directory] [flags]
```

Aliases: `checks`, `run-checks`.

Every model with checks needs a connection via `--connection` or `source.connection`. Bruin processes models one at a time and runs each model's checks in parallel.

Exits with code 1 if any check fails or errors, if a model's checks cannot run (for example, missing connection), or if the selected models define no checks.

**Flags:**

| Flag            | Alias         | Description                                                                       |
|-----------------|---------------|-----------------------------------------------------------------------------------|
| `--environment` | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to model tables. |
| `--config-file` |               | Path to `.bruin.yml`. Defaults to the one at the repository root.                 |
| `--connection`  | `-c`          | Connection to use for every model. Overrides `source.connection`.                 |
| `--model`       | `-m`          | Only run checks for this model (repeatable).                                      |
| `--output`      | `-o`          | Output format: `plain` or `json`.                                                 |

**Examples:**

```bash
# Run all semantic quality checks
bruin semantic check

# Run one model's checks in prod
bruin semantic check --model orders --env prod

# JSON output with compiled SQL and messages
bruin semantic check --output json
```

Plain output groups results by model:

```text
Running semantic quality checks in '/repo/semantic'...

orders
  ✓ dimension order_id: not_null (12ms)
  ✓ dimension order_id: unique (9ms)
  ✘ metric revenue: positive (8ms)
      └── metric 'revenue' is -40, expected a positive value
  ✓ check completed_revenue (10ms)

✘ 3 checks passed, 1 check failed, please check above.
```

JSON output (`--output json`) returns:

- `path`: semantic directory that was checked.
- `results`: one entry per check with `id`, `model`, `scope`, `target`, `name`, `description`, compiled `sql`, `status` (`passed`, `failed`, or `error`), `message`, and `duration_ms`.
- `summary`: count of checks per status.
- `errors`: models whose checks could not run, with the reason (omitted when empty).

## `semantic anomalies`

Queries one or more semantic metrics over time and flags buckets that fall outside their expected range. Pass `--dimension` to slice by segment and see which segments drove an anomaly in the total.

```bash
bruin semantic anomalies [path to semantic directory] --model <model> --metric <metric> --time <dimension[:granularity]> [flags]
```

Aliases: `anomaly`, `detect-anomalies`.

### How it works

For each bucket, Bruin forecasts an expected value from earlier buckets using trend and auto-detected seasonality (weekly for daily data, daily or weekly for hourly, yearly for weekly/monthly/quarterly). Positive scores are spikes, negative scores are drops, and buckets at or beyond `--threshold` are flagged. Because each forecast only sees earlier buckets, historical runs score the latest bucket the same way a scheduled job does.

- A series needs at least 14 buckets before scoring starts, or two seasonal cycles plus 7 buckets when seasonal (21 days for daily data with a weekly cycle). Earlier buckets appear as warm-up points.
- Time buckets with no rows count as zero. Incomplete buckets, like today or a week split by `--start-date` or `--end-date`, are skipped and listed in `warnings`.
- With `--dimension`, Bruin checks the total and every segment separately. Anomalies in the total include the top segments that moved in the same direction and their share of the change (weighted by denominator for ratios, and by row count for averages).

### Flags

| Flag                | Alias         | Description                                                                                                    |
|---------------------|---------------|----------------------------------------------------------------------------------------------------------------|
| `--model`           | `-m`          | Semantic model to query (required, single model).                                                              |
| `--metric`          |               | Metric to check (required, repeatable).                                                                        |
| `--time`            | `-t`          | Time dimension as `name` or `name:granularity`, e.g. `order_date:day` (required).                              |
| `--dimension`       |               | Dimension to split the series by, e.g. `country` (repeatable).                                                 |
| `--filter`          |               | Semantic filter as JSON, matching `bruin query` (repeatable).                                                  |
| `--segment`         |               | Semantic segment to apply (repeatable).                                                                        |
| `--start-date`      |               | Only read buckets on or after this date.                                                                       |
| `--end-date`        |               | Only read buckets on or before this date (covers the full day). Missing buckets up to this date count as zero. |
| `--method`          |               | Detection method (default: `auto`, which uses `calibrated_ar`). See [Detection methods](#detection-methods).   |
| `--threshold`       |               | Minimum absolute score to flag an anomaly (default depends on method; `3.5` for `calibrated_ar`).              |
| `--period`          |               | Seasonal period in buckets, e.g. `7` for daily data. `0` auto-detects; `1` disables seasonality.               |
| `--direction`       |               | Which anomalies to report: `both` (default), `spike`, or `drop`.                                               |
| `--min-change`      |               | Minimum relative change from expected value as a fraction, e.g. `0.1` for 10%.                                 |
| `--min-delta`       |               | Minimum absolute difference from expected value, in the metric's units.                                        |
| `--param`           |               | Method parameter as `name=value`, e.g. `alpha=0.3` (repeatable).                                               |
| `--last`            |               | Only report anomalies in the last `N` buckets, e.g. `1` for the latest bucket.                                 |
| `--max-series`      |               | Max dimension combinations to check, keeping the largest by the first metric (default: `500`).                 |
| `--fail-on-anomaly` |               | Exit with code 1 if any anomaly is reported.                                                                   |
| `--environment`     | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to model tables.                              |
| `--config-file`     |               | Path to `.bruin.yml`. Defaults to the one at the repository root.                                              |
| `--connection`      | `-c`          | Connection to use. Overrides `source.connection`.                                                              |
| `--output`          | `-o`          | Output format: `plain` or `json`.                                                                              |

### Examples

```bash
# Check daily revenue
bruin semantic anomalies --model orders --metric revenue --time order_date:day

# Scheduled job: fail if yesterday's revenue or orders were unusual in any country.
# --end-date treats a day with zero rows as 0 instead of skipping it.
bruin semantic anomalies --model orders --metric revenue --metric order_count \
  --time order_date:day --dimension country --last 1 --fail-on-anomaly \
  --end-date "$(date -u -d yesterday +%F)"

# US signups since 2026-09-01 with a stricter threshold
bruin semantic anomalies --model users --metric signups --time created_at:day \
  --filter '{"dimension":"country","operator":"equals","value":"US"}' \
  --start-date 2026-09-01 --threshold 3

# Only revenue drops of at least 10%, using Holt-Winters with faster level updates
bruin semantic anomalies --model orders --metric revenue --time order_date:day \
  --direction drop --min-change 0.1 --method holt_winters --param alpha=0.3
```

### Output

Plain output lists anomalies newest first, with the segments driving each anomaly in the total:

```text
Detecting anomalies in revenue by order_date:day and country (calibrated_ar, threshold 3.5)...

✘ revenue was 0 on 2026-04-21, 100% below the expected 298.2 (score -15.6)
    └── country=US: 0 vs expected 179.3 (60% of the change)
    └── country=DE: 0 vs expected 118.7 (40% of the change)
✘ revenue for country=US was 0 on 2026-04-21, 100% below the expected 179.3 (score -15.9)
✘ revenue for country=DE was 0 on 2026-04-21, 100% below the expected 118.7 (score -15.2)
✘ revenue was 1,021 on 2026-02-10, 238% above the expected 301.9 (score 13.2)
    └── country=US: 900 vs expected 180.9 (100% of the change)
✘ revenue for country=US was 900 on 2026-02-10, 397% above the expected 180.9 (score 13.9)

✘ Checked 3 series with 360 points up to 2026-04-30 and found 5 anomalies.
```

JSON output (`--output json`) returns:

- Metadata fields: `model`, `connection`, `time_dimension`, `dimensions`, `metrics`, `method`, `threshold`, `step` (bucket spacing), `latest_bucket`, and `scored_series` (series with enough history to score).
- `anomalies`: flagged buckets, each with `metric`, `dimensions`, `time`, `value`, `expected`, `lower`, `upper`, `score`, `change`, `direction` (`spike` or `drop`), `summary`, and `drivers` (for total anomalies).
- `series`: every checked series with its detected `period`, `filled_buckets` (missing buckets scored as zero), and `points` (value, expected value, bounds, and score for charting).
- `skipped_series`: count of dimension combinations dropped by `--max-series` (omitted when zero).
- `warnings`: issues such as partial buckets or series too short to score (omitted when empty).
- `queries`: compiled SQL executed against the warehouse.

### Detection methods

By default, Bruin uses `calibrated_ar` (`--method auto`). Other options:

| Method             | How it estimates the expected value                                                          |
|--------------------|----------------------------------------------------------------------------------------------|
| `calibrated_ar`    | Default. Damped seasonal Holt-Winters with bands tuned for bursts and sparse series.         |
| `calibrated_blend` | Blends `calibrated_ar` with `shape` and `change_point`, using the same error bands.          |
| `change_point`     | Seasonal baseline that shifts to a new level only after a sustained change.                  |
| `tail_winters`     | Damped seasonal Holt-Winters (log-scaled for counts) without burst-calibrated bands.         |
| `shape`            | Matches recent buckets against earlier seasonal cycles. Works well on server metrics.        |
| `holt_winters`     | Additive Holt-Winters smoothing with a damped trend.                                         |
| `stl`              | Median of the last cycle plus the median seasonal offset of recent cycles.                   |
| `seasonal_naive`   | Median of the same bucket across the last four cycles.                                       |
| `ensemble`         | Median of `holt_winters`, `stl`, and `seasonal_naive`.                                       |
| `ewma`             | Exponentially weighted moving average (no seasonality).                                      |
| `zscore`           | Mean and standard deviation over a trailing window (no seasonality).                         |
| `mad`              | Median and median absolute deviation over a trailing window.                                 |
| `iqr`              | Median and interquartile range over a trailing window.                                       |

Most methods tune themselves and do not accept `--param`. The exceptions are:

| Method                 | Parameter | Default | Range        | Effect                                                                    |
|------------------------|-----------|---------|--------------|---------------------------------------------------------------------------|
| `ewma`                 | `alpha`   | `0.1`   | `0.001`–`1`  | Weight of the newest bucket. Higher reacts faster.                        |
| `holt_winters`         | `alpha`   | `0.2`   | `0.001`–`1`  | Level smoothing. Higher reacts faster.                                    |
| `holt_winters`         | `beta`    | `0.02`  | `0`–`1`      | Trend smoothing.                                                          |
| `holt_winters`         | `gamma`   | `0.1`   | `0`–`1`      | Seasonal smoothing.                                                       |
| `holt_winters`         | `phi`     | `0.98`  | `0`–`1`      | Trend damping (`1` = undamped).                                           |
| `zscore`, `mad`, `iqr` | `window`  | auto    | whole number | Trailing buckets used for baseline and spread (auto: 3 cycles, 56–1,000). |
