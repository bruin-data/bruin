# Real backgrounds and paired ranking uncertainty

From the repo root on Linux, run `bash pkg/anomaly/eval/stress/realdata/run.sh`. It needs Go, curl and sha256sum. The first run downloads about 320 MB. `sources.txt` pins each URL and SHA-256, including cached inputs. The Go overlay only exposes the existing, private eval helpers to the stress tests. Neither the detector nor the generator is patched. The regular test suite stays offline for this package.

`metrics` prints dataset, backgrounds, scored points, labeled windows, method, F1, precision, recall, false alerts per 1,000 scored points, then the unmodified control's alert rate (where available) and event counts. Only injections are labeled on Monash. News, holidays and other real changes can count as false alarms. A coincidental flag in an injected window counts as a hit. `outages` counts windows the detector caught, including any such coincidences.

## Reading the intervals

`F1` and `diff` give the point estimate and central 95% interval (20,000 paired bootstrap replicates, trimming 500 from each tail). `first` splits ties; `positive` counts strict leads. These frequencies describe resampling, not posterior probabilities. Intervals are pointwise, with no adjustment for multiple comparisons or model selection. The resampling unit is a whole series, never points or individual events. Sources are fixed, and files are assumed independent within source; correlations between related series can make intervals too narrow.

- `fixed`: draw with replacement within each of the seven holdout sources, preserving sample sizes. Pool counts before computing each source F1. Synthetic and Wikipedia each get 25%, and each TSB source gets 10%.
- `wiki-new`: use the next 300 eligible pages after the 450 benchmark pages. For each page precompute 12 incident sets with `injectTraffic`, seeds 1001–1012, page-specific streams. The point estimate pools all 3,600 runs. For each replicate draw 300 pages with replacement and one randomly selected injection set per draw, to match the benchmark's size.
- `refreshed`: repeat `fixed`, replacing only Wikipedia with the two-stage page and injection draw above.
- Each other dataset: draw backgrounds with replacement, keeping all four incident schedules together per background. Report event metrics within that dataset. Hourly and daily views reuse backgrounds and are not independent votes.

All draws use Go PCG. The bootstrap uses seed 20261215 with streams 1–3 for the above panels and the dataset seeds for other rows. The sampling seed is 3100 + twice the zero-based dataset index in `TestMonash`; stream 0 selects series and offsets. Injection streams are 1–4 for the first series, 5–8 for the next, etc. Aggregated daily runs add 1 to the seed; the hourly sensitivity check adds 100.

## Sampling and injections

Shuffle rows, pick one uniform contiguous crop per sufficiently long series (hourly starts on a day boundary), keep the first 200 eligible crops or all if fewer. Require nonnegative values, at least 50% positive (95% hourly), and nonzero median absolute lagged change. This excludes many dormant or intermittent series. Daily aggregates also need nonzero change. Sum electricity and average traffic occupancy in 24-hour blocks **before** injecting new incidents. COVID is the cumulative series as supplied, not daily increments: a drop is a data error scenario. NN5 uses Monash's imputed file.

| Panel | Length | Unscored prefix | Noise lag | Injections per run |
| --- | ---: | ---: | ---: | ---: |
| M4 daily, NN5 | 365 | 42 | 7 | 3 |
| M4 weekly, Dominick | 156 | 26 | 1 | 1 |
| M4 monthly, Tourism | 120 | 36 | 12 | 1 |
| COVID | 212 | 84 | 7 | 1 |
| Electricity and traffic, hourly | 3,024 | 504 | 24 | 20 (`H`) or 1 (`H1`) |
| Electricity and traffic, daily | 126 | 42 | 7 | 1 |

Use `eval.family.injectWindows` for spikes, drops, dips, outages and level shifts. Like Wikipedia, reject unchanged starts and allow at most one level shift. Scale the median absolute lagged difference by 1/(√2 × 0.67449), capped at 10% of each value. Omit Wikipedia's one-view floor because a single unit can exceed an entire fractional metric. This lag also sets the generator spacing and shift window, **not** the detector period. `scoreSet` picks the period using only the unscored prefix. The `H1` sensitivity check changes both prevalence and incident mix (the shift cap matters more with 20 events). F1 is sensitive to prevalence.

`repro` gives the TSF series and zero-based crop offset, seed, stream, index in the crop, change, fixed detected period, full peak absolute scores (AR then alternative), shortest reproducing suffix found up to 96 points, and its scores and values. Daily aggregate offsets are in the original hourly file; indices and suffix lengths are in days. Pass the printed suffix and period to `anomaly.Scores` and compare the last absolute score (peak over the last three for hourly outages) with `anomaly.DefaultThreshold`. `background` gives signed scores for an AR-only alert on raw data versus blend. The snippets illustrate individual disagreements, not causes of the aggregate ranking.

## Sources and terms

The [Monash Forecasting Repository](https://forecastingdata.org/) entries in `sources.txt` list CC BY 4.0 on Zenodo: M4 daily/weekly/monthly (Makridakis et al.), Tourism (Athanasopoulos et al.), Dominick's (Chicago Booth/Kilts), NN5 (UK ATM withdrawals), cumulative COVID deaths (Johns Hopkins CSSE), electricity (UCI), San Francisco traffic (Caltrans), and Kaggle Wikipedia traffic (Google). See the individual records for authors and upstream terms. Cropping, aggregation, and injection are local transformations. No archives ship here.

[TSB-AD-U](https://thedatumorg.github.io/TSB-AD/) provides curated series for reproducibility. Apache 2.0 covers preprocessing/curation, not blanket rights to underlying data. Its table lists GPL for NAB, refers to Yahoo Webscope's terms for Yahoo and lists no license for IOPS, WSD or NEK.

The separate version check `go run -tags no_duckdb_arrow ./pkg/anomaly/eval/cmd/anomaly-bench -defaults -methods calibrated_ar` also reads the following inputs, which do not enter the stress run:

- [TSB tuning list](https://raw.githubusercontent.com/TheDatumOrg/TSB-AD/303dffbfc11612995b17b06633f8c9d0ea0e38e5/Datasets/File_List/TSB-AD-U-Tuning.csv): SHA-256 `7bf24d2ef834bb39ddd1c8c2b02c177339921dce694354e258ed2b77d8d5cd1c`.
- [Ericsson EON1](https://raw.githubusercontent.com/EricssonResearch/eon/f8a8b418ed45ff13d7ea9e0793e1bc98da3a8a5c/EON1-Cell-U.csv), CC BY-ND 4.0: SHA-256 `b6b4a0ae80ba38332b3ce5f7438b1087b3b0076a7ed2bd637cd4b5a53b218923`.
- [Numenta NAB](https://github.com/numenta/NAB/tree/ea702d75cc2258d9d7dd35ca8e5e2539d71f3140), GPL: `https://raw.githubusercontent.com/numenta/NAB/ea702d75cc2258d9d7dd35ca8e5e2539d71f3140/labels/combined_windows.json` and all 58 files under `data/` named by those labels at that same revision. From the NAB cache, `find data labels -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum | sha256sum` gives `032b9d703ca81db9ea11199c8f8e013f7883c4bd2881564f8352b65619528420`.
