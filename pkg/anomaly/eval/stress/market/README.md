# Market replay

Run `bash pkg/anomaly/eval/stress/market/run.sh` from the repository root on Linux x86-64. This is an opt-in, multi-hour benchmark, separate from `make test`. It needs Go (see `go.mod`), Bash, curl, jq, uv, R 4.5.0 with development headers and g++ (tested with 14.2). `run.sh` installs CPython 3.11.16, the pinned Python and JDK packages from `requirements.txt`, Scala 2.12.20 and the detector sources it uses. R uses only its bundled libraries. Use a fresh `MARKET` directory for a new experiment: Merlion resumes from per-series checkpoints by index. The default is `$PWD/.amp/in/orb-backup/market`.

For a quick check, append `calibrated_ar deequ elementary` to the command. Pass just `calibrated_ar` to refresh the Bruin JSON without installing the other runtimes. With an existing export, recompute the tables from saved results without fitting again:

```sh
export MARKET="$PWD/.amp/in/orb-backup/market"
"$MARKET/env/bin/python" pkg/anomaly/eval/stress/market/report.py \
  calibrated_ar elementary deequ gaussian persist adtk_iqr autoets twitter prophet soda merlion
```

`summary.csv` contains the default and tuning-selected operating points, ranks and scores. `series.csv` contains matched event counts by name. The first method is the reference for examples and intervals. `gap_low` and `gap_high` are the 2.5th and 97.5th percentiles of its 50/50 F1 minus each competitor's across 10,000 paired bootstrap draws. Each draw resamples whole series within each fixed source and recomputes F1 from counts. These intervals omit uncertainty from threshold selection, refit schedules, related files and different sources.

## Shared evaluation

The Go overlay compiles `_market_test.go` in `eval` without editing the benchmark. It exports the same `TuneSeeds`, `HoldoutSeeds`, Wikipedia injections, TSB-AD-U Tuning/Eva files and NAB series as `anomaly-bench`. It passes values, sampling metadata, series identifiers and the first scored index to the adapters. Some upstream filenames contain incident offsets; no detector uses these names. All adapters see only the prefix and observations through the point being tested. Forecast blocks use future **timestamps**, never future measurements. TSB provides no timestamps: for tools needing a clock we assume hourly Yahoo, five minutes otherwise. Calendar indexes start on 2000-01-01. Bruin uses its usual prefix-only period search.

The adapters return little-endian float64 scores or alarms in export order. `eval.Score` ignores the prefix, counts each labeled window hit at least once and merges flags separated by up to three quiet points. A merged alert that overlaps no incident is a false alarm. Missing scores never alert and still count in the denominator. Pool counts within each source before computing F1. `balanced` gives synthetic and Wikipedia 25% each and Yahoo, WSD, IOPS, NAB and NEK 10% each. `macro` weights all seven equally. `train` is tuning macro F1. As in `anomaly-bench`, choose one threshold maximizing this value on tuning alone, taking the first in ascending grid order on ties. The selected value need not maximize 50/50 F1.

`vus96` uses `eval.VUSPR` on the 96 common business TSB Eva files with all prefixes scored zero. It measures ranking, independent of the operating threshold. Deequ has binary scores, Twitter a discrete significance grid. `vus350` applies the original full-series metric without zeroing prefixes, only where the full corpus was run. `nab` is the standard-profile score at the operating threshold on the separate 58-file NAB corpus. It penalizes each false flag, can be negative and is distinct from the TSB NAB source F1. It does not optimize on NAB labels.

`seconds` sums elapsed model time on tuning and evaluation (864 series including history), excluding downloads, the separate NAB replay, extra VUS files, validation and Go metric sweeps. It includes adapter work inside each timed call, e.g. Python imports inside functions and Twitter's shared critical-value sweep. Deequ times the default pass; Merlion times its model and native alarm filter before the post-processing sweep. These are workload costs, not isolated speed tests.

## Detector settings

| Method | Operating point and replay |
| --- | --- |
| `calibrated_ar` | Bruin `scoreSet` and `DefaultThreshold`, threshold grid from `eval`. |
| `elementary` | [Elementary dbt 0.26.1](https://github.com/elementary-data/dbt-data-reliability/tree/691fbec340f7b6ecbe9c165737c535630789d094). Run the shipped score and alert macro expressions in DuckDB over pre-bucketed metrics, not the dbt project. Replace the per-run date filter and unbounded window with a rolling frame from midnight 14 days back through the latest completed bucket. Two-sided sensitivity 3, no seasonality. Weekly and monthly buckets have very little history. |
| `deequ` | Amazon Deequ 2.1.0-spark-3.5 `OnlineNormalStrategy()` from Maven. Both directions, factor 3, ignore anomalies. Replay each grid value with up to 512 previous points and blocks of min(256, 4 × prefix length). The search starts after the 10% warm-up. |
| `gaussian` | Bruin's port of NAB windowed Gaussian, NAB revision `ea702d75cc2258d9d7dd35ca8e5e2539d71f3140`. Published operating point 1 with 12 significant digits, 6,400 points sliding by 100. This is a reference, not a product default. |
| `persist`, `adtk_iqr` | ADTK 0.6.2 `PersistAD()` and `InterQuartileRangeAD()`, native `detect`, c = 3. Fit every 256 points using up to 512 past values. Persist also gets the previous sample at each boundary. |
| `autoets` | Nixtla StatsForecast 2.1.1 `AutoETS()` with the last 128 observations every 128 points. The library has no default anomaly threshold. We request a 95% interval. |
| `twitter` | [Twitter AnomalyDetection 1.0](https://github.com/twitter/AnomalyDetection/tree/1f5deaa1609f8f1964c1e905c7a8ad2d1d0dc718) S-H-ESD vector defaults: positive only, 10% maximum removals, alpha 0.05. Accelerated last-point port on four trailing cycles, using R's STL and Student quantiles. `run.sh` supplies the required period (7 daily, 4 weekly, 12 monthly, 24 hourly, 48 half-hourly, 6 ten-minute, 12 five-minute). Check last and first positive decisions per series against the pinned R function. CSV reports alpha; binary scores index the decreasing alpha grid. |
| `prophet`, `soda` | Prophet 1.6.0 native 80% intervals and Soda Core Scientific 3.5.6 V2 Prophet profile (99.9%, warn or fail). Soda adapter uses its model configuration, bounds, integer rounding and severity logic on regular buckets, without the Cloud scan or feedback. Both refit on up to 999 past values, forecasting at most as many steps as available history, capped at 128 for daily or slower data and 512 otherwise. This departs from Soda's usual one-step refit. Tuning multiplies the distance to the relevant bound for these and AutoETS, not the model's interval probability. |
| `merlion` | Salesforce Merlion 2.0.4 `DefaultDetector`, trained once on up to 512 prefix points. Supply up to 512 recent points for context every 2,048 steps. Use native `AggregateAlarms` with threshold 3, voting and suppression. Replay suppression for each threshold. The Java random forest has no fixed default seed, so independent runs can differ. |

The public datasets stay in the benchmark cache. See [realdata](../realdata/README.md#sources-and-terms) for source terms. Archive SHA-256 values for the comparison: `0c47020d3423723c70773736dbd800369f2b487328becbf339450d1ae5020961` (TSB-AD-U), `29912f202cb81c782a33b16691eac2afc70c2fb7c68592409c4d3358b25b0e48` (Wikipedia).
