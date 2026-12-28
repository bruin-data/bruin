# Anomaly scale stress test

Run from the repository root. The command uses the public `Detect` API and each method's built-in threshold. It needs no data files or network access.

```sh
go run -tags no_duckdb_arrow ./pkg/anomaly/eval/stress/scale
```

Use `-suite` to repeat one experiment:

| Suite | What changes |
| --- | --- |
| `length` | Daily data with a weekly cycle, 25 to 1,000,000 points. The CLI caps regularized series at 100,000. |
| `history` | Same final incident after different numbers of randomly timed incidents, then all five methods on regularly spaced incidents. |
| `calendar` | Calendar spacing, single and combined cycles, white noise, and a weekly control with explicit period 52. |
| `units` | Paired changes of units, sign or offset, on floats, rounded counts and sparse counts. |
| `probes` | Short counterexamples, constants, and extreme sign and scale changes after a positive integer prefix. |
| `cost` | Elapsed time and total Go heap bytes allocated per input point, excluding data generation. Run on an idle machine. |

The default signal is 16 plus independent standard normal noise and a random-phase sine of amplitude 4 per cycle. Each planted copy adds alternating ±6 impulses every 256 buckets, counting back from the last bucket. Sparse controls are independent Bernoulli draws with probability 0.1 and use +6 impulses. `history` varies the earlier impulses separately. Seeds run from 1 through the printed count. Results show the mean across seeds with a 95% percentile interval from 2,000 bootstrap samples. Identical outcomes across seeds give a zero-width interval, not a population guarantee.

`periods` counts clean-series selections. Each copy uses its own full-series period search, like the command without `--last`. `cleanFA/k` counts merged false alerts per 1,000 post-warmup points on clean data. Recall and F1 use `eval.Score` on the planted copy with one-bucket labels, counting warmup misses. This event mix and averaging differ from the fixed benchmark. `changed` is the fraction of planted copies with at least one flag flip; `flips/k` counts those flips per 1,000 input points. The `d` columns show paired differences from the unconverted series. `bad` counts non-finite scores or bounds, misordered bands and flag disagreements strictly inside or outside the band. `saturated` counts bounds at the float64 limit.
