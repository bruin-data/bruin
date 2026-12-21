# Anomaly detector benchmark

Run from the repo root. Use `-tune-only` while developing a detector. Freeze its design before running the second command. Omit `-methods` to compare every registered detector, or pass comma-separated method names.

```sh
go run ./pkg/anomaly/eval/cmd/anomaly-bench -methods holt_winters -tune-only
go run ./pkg/anomaly/eval/cmd/anomaly-bench -methods holt_winters
```

`-defaults` uses the thresholds from `pkg/anomaly` instead of selecting them on the tuning split. `-json` includes the tuning sweep and event counts. `-families` breaks out the individual synthetic families. The first run downloads about 220 MB outside the repo. See `-help` for cache locations.

## Each business source has one vote

For each candidate threshold, pool TP, FP and FN within each source, compute its event F1, then average the seven F1s. The highest tuning mean wins (lowest threshold on ties). Use that one threshold for all evaluation sources. The pooled F1, precision, recall and false alarms per 1,000 scored points in the summary use totals across all seven sources.

| Source | Tuning | Evaluation |
| --- | ---: | ---: |
| Synthetic, all ten families together | 100 (seeds 1–10) | 200 (seeds 201–220) |
| Wikipedia | 150 | 300 |
| YAHOO | 5 | 30 |
| WSD | 5 | 20 |
| IOPS | 2 | 15 |
| NAB in TSB-AD-U | 5 | 23 |
| NEK | 1 | 8 |

The last five sources use the [official TSB-AD-U file lists](https://github.com/TheDatumOrg/TSB-AD/tree/303dffbfc11612995b17b06633f8c9d0ea0e38e5/Datasets/File_List). The detector sees the entire history. Only the unscored prefix informs `DetectPeriod`: the `tr_` length for TSB, probation for NAB, and the initial history for synthetic and Wikipedia. A window crossing the prefix boundary can be detected only in its scored portion.

TSB omits timestamps, so the runner tests periods of 24, 48, 96, 144, 168, 288 and 1,440 points. These cover daily cycles at common sampling intervals and weekly cycles in hourly data. `DetectPeriod` requires three complete cycles in the prefix and detrended autocorrelation above 0.3. Otherwise the detector receives period 1.

[Monash's Kaggle Wikipedia traffic data](https://doi.org/10.5281/zenodo.4656075) (CC BY 4.0) supplies 803-day backgrounds. The fixed sample splits pages without replacement, 15 per seed. Eligible pages have traffic on at least 95% of days and at least 50 views on half the days. Each receives six synthetic incidents scaled to its week-over-week variability. Only injections are labeled. A detector that flags a real news spike outside an injection incurs a false alarm here.

## Secondary metrics

- VUS-PR averages over all 350 Eva files, **18,160,361 points with no truncation**, including the training prefixes. The scorer ranks absolute scores with warm-up NaNs set to zero. It evaluates 250 rank thresholds at every width from zero through the published rank-one ACF window. The metric sees the full series; its window never goes to a detector.
- The separate [Numenta benchmark](https://github.com/numenta/NAB) reports both its own best standard-profile score (and corresponding threshold) and the score at the business threshold. Its reference detector should score 39.6. This corpus overlaps TSB's NAB source, so it does not enter the business mean again.
- [Ericsson EON1-Cell-U](https://github.com/EricssonResearch/eon) (CC BY-ND 4.0) contributes a separate evaluation-only F1 over ten KPIs, with both positive and negative labels counting as events.
- µs/point times period selection and `anomaly.Scores` over input points, excluding loading and metric calculation.

## VUS-PR reference check

Use the [published SR column](https://github.com/TheDatumOrg/TSB-AD/blob/303dffbfc11612995b17b06633f8c9d0ea0e38e5/benchmark_exp/benchmark_eval_results/uni_mergedTable_VUS-PR.csv) and [Spectral Residual implementation](https://github.com/TheDatumOrg/TSB-AD/blob/9a63823d93a960bc426cbe3f6a189cd88b481c61/TSB_AD/models/SR.py) from the benchmark era. Later upstream changes altered both the SR padding and the [ACF cutoff](https://github.com/TheDatumOrg/TSB-AD/commit/cd66bc1f9fdf1cf8485bae183bd1ce0e5135eba6). For each Eva file, pass the `Data` column to `SR`, then evaluate `VUSPR(s.Windows, scores, SlidingWindow(s.Values))` against that filename's SR column.

With NumPy 1.26.4 and pandas 2.2.3, 347 of 350 matched within 1e-10. For example, `001_NAB` scored 0.13476641629432637 vs 0.134766416294326 published; `002_NAB` scored 0.14411063859445486 vs 0.144110638594455. The mean was 0.32369634 vs 0.32378560. Each remaining series (`140_MSL`, `531_SMAP`, `534_SMAP`) is constant except for one point. FFT roundoff changes the order of near-tied SR scores across NumPy builds. On identical score arrays the original Python metric and Go agreed within 3e-15 on all three.
