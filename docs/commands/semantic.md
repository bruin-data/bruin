# `semantic` Command

The `semantic` command validates the models in your repository's [semantic layer](/core-concepts/semantic-layer), runs the [quality checks](/core-concepts/semantic-layer#quality-checks) defined on them, and detects anomalies in their metrics.

Semantic models live in the `semantic` directory next to `.bruin.yml`. The subcommands load every model in that directory, so joins and model checks can reference other models.

If `.bruin.yml` lives outside the current repository (for example, passed with `--config-file` or `BRUIN_CONFIG_FILE`) and no path is given, the commands use the current repository's `semantic` directory, falling back to the one next to `.bruin.yml` when the repository has none.

## `semantic validate`

Validates every semantic model and its quality check definitions. If a model has a connection, Bruin also validates it against the warehouse.

```bash
bruin semantic validate [path to semantic directory] [flags]
```

Validation happens in two steps:

1. **Structural validation** always runs. It checks each model against the schema, and checks metric references, joins, window definitions, and check definitions, such as unknown check names or missing values.
2. **Warehouse validation** runs when Bruin can find a connection for the model. Bruin builds a separate query for each dimension, time granularity, metric, joined dimension, segment, and check, and validates each one against the warehouse:
   - On BigQuery, Snowflake, Postgres, and DuckDB, Bruin uses the platform's dry run or `EXPLAIN`. This resolves tables and columns without reading any data.
   - On other platforms, Bruin runs each query with a `WHERE 1 = 0` condition. The warehouse still plans the query, but it returns no rows.

Bruin takes the connection from the `--connection` flag, or from `source.connection` in the model file if the flag is not set:

- A model without a connection only gets structural validation, and Bruin reports a warning.
- If `source.connection` names a connection that doesn't exist in the selected environment, Bruin also reports a warning. This lets validation pass in environments without credentials, such as CI.
- If the connection passed to `--connection` doesn't exist, the command fails.

If a model sets `domain` and the repository has a `glossary.yml` that doesn't define that domain, Bruin reports a warning. Without a glossary file, `domain` isn't checked.

**Flags:**

| Flag            | Alias         | Description                                                                 |
|-----------------|---------------|-----------------------------------------------------------------------------|
| `--environment` | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to the model tables. |
| `--config-file` |               | Path to the `.bruin.yml` file. Defaults to the one at the repository root.  |
| `--connection`  | `-c`          | Connection to use for every model. Overrides `source.connection`.           |
| `--model`       | `-m`          | Only validate this model. Can be repeated.                                  |
| `--output`      | `-o`          | Output format: `plain` or `json`.                                           |

**Examples:**

```bash
# validate every model, using the connections set in the model files
bruin semantic validate

# validate one model against a specific connection
bruin semantic validate --model orders --connection warehouse

# JSON output, for CI
bruin semantic validate --output json
```

The command exits with code 1 if any model is invalid.

## `semantic check`

Runs the quality checks defined on semantic models and reports the result of each one.

```bash
bruin semantic check [path to semantic directory] [flags]
```

Every model that has checks needs a connection, so pass `--connection` or set `source.connection` in the model. Bruin processes models one at a time and runs each model's checks in parallel.

The command exits with code 1 if any check fails or errors, if a model's checks cannot run (for example, because the model has no connection), or if the selected models define no checks at all.

`checks` and `run-checks` are aliases for `check`.

**Flags:**

| Flag            | Alias         | Description                                                                 |
|-----------------|---------------|-----------------------------------------------------------------------------|
| `--environment` | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to the model tables. |
| `--config-file` |               | Path to the `.bruin.yml` file. Defaults to the one at the repository root.  |
| `--connection`  | `-c`          | Connection to use for every model. Overrides `source.connection`.           |
| `--model`       | `-m`          | Only run this model's checks. Can be repeated.                              |
| `--output`      | `-o`          | Output format: `plain` or `json`.                                           |

**Examples:**

```bash
# run every semantic quality check
bruin semantic check

# run one model's checks in the prod environment
bruin semantic check --model orders --env prod

# JSON output, including each check's compiled SQL and message
bruin semantic check --output json
```

Plain output groups the results by model:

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

JSON output has these top-level fields:

- `path`: the semantic directory that was checked.
- `results`: one entry per check, with its `id`, `model`, `scope`, `target`, `name`, `description`, compiled `sql`, `status` (`passed`, `failed`, or `error`), `message`, and `duration_ms`.
- `summary`: the number of checks with each status.
- `errors`: models whose checks could not run, with the reason. Omitted when there are none.

## `semantic anomalies`

Fetches one or more metrics of a semantic model over time and reports the time buckets where a metric breaks from its expected pattern. You can split the series by dimensions to see which segment caused an anomaly.

```bash
bruin semantic anomalies [path to semantic directory] --model <model> --metric <metric> --time <dimension[:granularity]> [flags]
```

Bruin compiles a semantic query that groups the metric by the time dimension, runs it on the model's connection, and scores every time bucket. Time buckets without a row count as zero, as a count or sum over no rows would. With a granularity such as `day` or `month`, every day or month is a bucket, even when most have no rows. Bruin leaves out buckets that aren't over yet, such as today, and buckets that `--start-date` or `--end-date` cuts off, such as a week when the date is a Wednesday, because they hold only some of their rows. It lists them in `warnings`.

Each bucket is compared with an expected value that Bruin forecasts from the buckets **before** it. The forecast follows the series' trend and its seasonal cycle. Bruin detects the cycle from the data: a daily or weekly cycle for hourly data, a weekly cycle for daily data, and a yearly cycle for weekly, monthly, and quarterly data. With `--last`, it scores the reported buckets with the cycle detected from all the buckets before them, and earlier buckets keep the scores they get from their own past. The score of a bucket is its distance from the expected value, in units of the spread of recent forecast errors. Above 10, scores grow logarithmically, so an outage scores in the tens rather than the millions. For counts that are usually 6 or more, such as orders or signups, Bruin forecasts on a log-like scale, so a change from 100 to 200 counts about as much as one from 1,000 to 2,000, and the band reaches further above the expected value than below it. Smaller counts stay on a linear scale, so a metric that is usually 1 to 3 doesn't alert every time it is 0. A count that used to be larger and now runs low switches to the linear scale too, based only on its recent history. Positive scores are spikes, negative scores are drops, and a bucket whose score reaches the threshold is an anomaly. Because the score only uses earlier data, the latest bucket is judged exactly as a daily monitoring job would judge it.

With `--dimension`, Bruin checks the total and every dimension combination separately. For each anomaly in the total, it lists the segments that moved the most in the same direction, each against its own expected value, and their share of the total's change. For a ratio, such as `sum(converted) / sum(visits)`, each segment's change is weighted by its share of the denominator, so a small segment with a large swing doesn't outrank a large segment with a smaller one. Averages are weighted by row count.

A single extreme value, such as a day at five times the usual level, barely widens the bands, so a smaller anomaly soon after it is still reported. Incidents that recur stay visible too: a metric with an incident every few weeks keeps reporting them after years of history.

A series needs some history before Bruin scores it: at least 14 buckets, and two full cycles plus 7 buckets when the series is seasonal, such as 21 days for daily data with a weekly cycle. Earlier buckets are reported as warm-up points.

**Flags:**

| Flag                | Alias         | Description                                                                                                              |
|---------------------|---------------|--------------------------------------------------------------------------------------------------------------------------|
| `--model`           | `-m`          | The semantic model to read. Required, exactly one.                                                                       |
| `--metric`          |               | Metric to check. Required, can be repeated.                                                                              |
| `--time`            | `-t`          | Time dimension of the series, as `name` or `name:granularity`, such as `order_date:day`. Required.                       |
| `--dimension`       |               | Dimension to split the series by, such as `country`. Can be repeated.                                                    |
| `--filter`          |               | Semantic filter as JSON, as in `bruin query`. Can be repeated.                                                           |
| `--segment`         |               | Semantic segment to apply. Can be repeated.                                                                              |
| `--start-date`      |               | Only read time buckets on or after this date.                                                                            |
| `--end-date`        |               | Only read time buckets on or before this date. A date covers the whole day. Buckets up to it without rows count as zero. |
| `--method`          |               | Detection method, see below. Defaults to `auto`, which is `calibrated_ar`.                                               |
| `--threshold`       |               | Minimum absolute score of an anomaly. Defaults to the method's tuned threshold, 3.5 for `calibrated_ar`.                 |
| `--period`          |               | Seasonal period in buckets, such as `7` for daily data. `0` detects it, `1` turns seasonality off.                       |
| `--direction`       |               | Which anomalies to report: `both`, the default, `spike`, or `drop`.                                                      |
| `--min-change`      |               | Smallest change from the expected value to report, as a fraction of it, such as `0.1` for 10%.                           |
| `--min-delta`       |               | Smallest absolute difference from the expected value to report, in the metric's units.                                   |
| `--param`           |               | Method parameter as `name=value`, such as `alpha=0.3`. Can be repeated. See the parameters below.                        |
| `--last`            |               | Only report anomalies in the last N buckets, such as `1` to check the latest value.                                      |
| `--max-series`      |               | Maximum number of dimension combinations to check, keeping the largest by the first metric. Default 500.                 |
| `--fail-on-anomaly` |               | Exit with code 1 when an anomaly is reported.                                                                            |
| `--environment`     | `-e`, `--env` | Environment to use. Its `schema_prefix` and `table_prefix` apply to the model tables.                                    |
| `--config-file`     |               | Path to the `.bruin.yml` file. Defaults to the one at the repository root.                                               |
| `--connection`      | `-c`          | Connection to use. Overrides `source.connection`.                                                                        |
| `--output`          | `-o`          | Output format: `plain` or `json`.                                                                                        |

`anomaly` and `detect-anomalies` are aliases for `anomalies`.

**Methods:**

| Method             | Expected value                                                                                               |
|--------------------|--------------------------------------------------------------------------------------------------------------|
| `calibrated_ar`    | `tail_winters`'s forecast, with bands that also account for recurring bursts and sparse series. The default. |
| `calibrated_blend` | Mostly `calibrated_ar`'s forecast, mixed with `shape` and `change_point`, with the same bands.               |
| `change_point`     | Seasonal level that moves to a new level only after a sustained shift.                                       |
| `tail_winters`     | Damped seasonal Holt-Winters on a log-like scale for counts.                                                 |
| `shape`            | Earlier cycles aligned with the latest buckets. Strongest on server metrics.                                 |
| `holt_winters`     | Additive Holt-Winters smoothing with a damped trend.                                                         |
| `stl`              | Median of the last cycle plus the median seasonal offset of recent cycles.                                   |
| `seasonal_naive`   | Median of the same point in the last four cycles.                                                            |
| `ensemble`         | Median of `holt_winters`, `stl`, and `seasonal_naive`.                                                       |
| `ewma`             | Exponentially weighted moving average, without seasonality.                                                  |
| `zscore`           | Mean and standard deviation of the trailing window, without seasonality.                                     |
| `mad`              | Median and median absolute deviation of the trailing window.                                                 |
| `iqr`              | Median and interquartile range of the trailing window.                                                       |

**Method parameters:**

Most methods tune themselves to the series and take no parameters. These do:

| Method                     | Parameter | Default | Range        | Effect                                                                                       |
|----------------------------|-----------|---------|--------------|----------------------------------------------------------------------------------------------|
| `ewma`                     | `alpha`   | 0.1     | 0.001 to 1   | Weight of the newest bucket in the level. Higher follows changes faster.                     |
| `holt_winters`             | `alpha`   | 0.2     | 0.001 to 1   | Smoothing of the level. Higher follows changes faster.                                       |
| `holt_winters`             | `beta`    | 0.02    | 0 to 1       | Smoothing of the trend.                                                                      |
| `holt_winters`             | `gamma`   | 0.1     | 0 to 1       | Smoothing of the seasonal pattern.                                                           |
| `holt_winters`             | `phi`     | 0.98    | 0 to 1       | Damping of the trend. `1` keeps it undamped.                                                 |
| `zscore`, `mad`, and `iqr` | `window`  | auto    | whole number | Trailing buckets the expected value and spread come from. Auto is three cycles, 56 to 1,000. |

Bruin picked the default method and each method's threshold with a benchmark on labeled time series. Half of its weight is business data: synthetic business metrics, such as daily revenue, hourly traffic, sparse refunds, and conversion rates, and real daily [Wikipedia page views](https://zenodo.org/records/4656075), both with injected spikes, drops, outages, and level shifts. The other half is real labeled server and web metrics from [TSB-AD](https://thedatumorg.github.io/TSB-AD/): Yahoo, WSD, IOPS, NAB, and NEK. Thresholds were chosen on a tuning split and scored once on a separate evaluation split. There, `calibrated_ar` scored 0.63 F1 averaged across the two halves, with about one false alarm per 2,000 buckets. `holt_winters` at its default threshold scored 0.35, with nine times as many false alarms. On the same data and scoring, the anomaly checks of other tools at their default settings scored 0.25 for Deequ and Elementary, 0.22 for Soda, 0.18 for Merlion, and 0.17 for Prophet, with 3 to 21 false alarms per 1,000 buckets.

**Examples:**

```bash
# check daily revenue for anomalies
bruin semantic anomalies --model orders --metric revenue --time order_date:day

# check whether yesterday's revenue or order count was unusual in any country, for a scheduled job;
# --end-date makes a day without any orders count as zero instead of going unchecked
bruin semantic anomalies --model orders --metric revenue --metric order_count \
  --time order_date:day --dimension country --last 1 --fail-on-anomaly \
  --end-date "$(date -u -d yesterday +%F)"

# the last 90 days of US signups with a lower threshold
bruin semantic anomalies --model users --metric signups --time created_at:day \
  --filter '{"dimension":"country","operator":"equals","value":"US"}' \
  --start-date 2026-09-01 --threshold 3

# only revenue drops of at least 10%, with a faster-reacting Holt-Winters level
bruin semantic anomalies --model orders --metric revenue --time order_date:day \
  --direction drop --min-change 0.1 --method holt_winters --param alpha=0.3
```

Plain output lists the anomalies, newest first, with the segments behind each anomaly in the total:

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

JSON output has these top-level fields:

- `model`, `connection`, `time_dimension`, `dimensions`, `metrics`, `method`, `threshold`, `step`, the spacing of the time buckets, `latest_bucket`, the last bucket checked, and `scored_series`, the number of series with enough history to score.
- `anomalies`: one entry per anomalous bucket, with its `metric`, `dimensions`, `time`, `value`, `expected`, `lower` and `upper` bounds, `score`, relative `change` from the expected value, `direction` (`spike` or `drop`), a one-line `summary`, and, for the total, the `drivers` that explain it.
- `series`: every checked series with its detected seasonal `period`, the number of `filled_buckets` that had no row, and every point with its value, expected value, bounds, and score. Use it to chart the series and its expected band.
- `skipped_series`: dimension combinations left out by `--max-series`. Omitted when there are none.
- `warnings`, such as series too short to score.
- `queries`: the SQL Bruin ran.
