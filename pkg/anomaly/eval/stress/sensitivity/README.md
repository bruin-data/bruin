# Sensitivity to incident size

From the repository root, run:

```sh
go run -tags no_duckdb_arrow ./pkg/anomaly/eval/stress/sensitivity > sensitivity.csv
```

The command prints short reproductions to stderr and one CSV row per cadence, incident, size, history and method to stdout. It uses the five built-in thresholds. No fitting uses the labels. `period` comes from `DetectPeriod` on the clean prefix with the cadence's `PeriodCandidates`, as for `--last`. Paired spikes keep this period fixed, so changing the prefix cannot change the selected cycle. `early` supplies the true period to isolate warm-up.

## Matched controls

Each cell uses PCG seeds 1–768 (1–2,048 for daily history), with cadence as the second seed. Within a cadence each seed reuses the same noise across sizes and methods. History slices the same series from the left. Standard prefixes are 84 daily or 336 hourly samples. Each series has 72 follow-up points. Repeated controls are not independent replicates.

Each seed independently draws rounded counts or continuous values, a flat or linear baseline (up to ±2σ over 365 days or 672 hours), a flat or sinusoidal cycle (amplitude 1.5–3.5σ, random phase, weekly for daily points and daily for hourly points), and lower or higher relative noise (level 40–65σ or 17–22σ). Noise is Gaussian AR(1) with correlation 0–0.45 and marginal standard deviation σ between 5 and 40. Values are nonnegative. Sizes refer to **latent** σ before clipping and rounding, not the detector's estimated scale. Clipping matters especially for outages near zero and large variance changes.

| Kind | Injection at size k | Hit window starting at onset |
|---|---|---|
| spike, drop | ±kσ | One point |
| dip | −kσ | Three days |
| outage | Zero for three points; rescale the clean mean to kσ at onset | Three points |
| up, down | Permanent ±kσ | First 14 points |
| break, drift | Linear rise from kσ/width to kσ, then hold | 7 or 28 points |
| variance | Raise noise SD from σ to (1+k)σ | First 14 points |
| phase | Advance a sinusoid by ¼ cycle; amplitude kσ/√2 gives peak difference kσ | Two cycles |
| peak | Remove a recurring one-day weekly boost of kσ; hourly uses 672 hours of history | One day |
| holiday | One day −kσ, then one day +kσ/2 | Two days |
| early | +kσ at first scorable default point, after 14 nonseasonal, 21 weekly or 55 diurnal points (`history` shows seasonal length) | One point |
| pair1/2/4/8 | +10σ followed 1/2/4/8 points later by +kσ | Only the second point |
| history | +kσ after 7–365 daily points | One point |

## Reading the CSV

- `hit` is the fraction with any flag inside the window. Warm-up misses count. `lo,hi` are pointwise 95% Wilson limits. Use the smallest **tested** size meeting 0.5 or 0.9, without interpolating. `scorable` measures eligibility at onset. The last eight columns break down hit rates by generator choices; `NaN` denotes an empty subgroup. For outages the level override supersedes the noise group. For peaks the seasonal group describes the underlying cycle before adding the weekly boost.
- `delay50,delay90` are the median and 90th percentile of the first flag's offset among hits, in samples (zero is immediate). For detected shifts `last50,last90` report the last flag anywhere in offsets 0–71, including any later false alarms. Silence need not mean forecast recovery. −1 denotes no observations.
- `clean_hit` is the same-window hit rate without injections. `fp1k` averages each clean series' merged alerts per 1,000 eligible follow-up points, using `eval.Score` (up to three quiet points inside an alert). `fp_lo,fp_hi` use the standard error across seeds.
- `vs_default` is the paired hit-rate difference from `calibrated_ar`. `delta_lo,delta_hi` use the standard error of within-seed differences. These normal 95% intervals are descriptive, especially near zero discordant pairs, and do not adjust for multiple comparisons.
