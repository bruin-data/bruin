"""Validate aggregation, rank both objectives, and show matched series."""

import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd


SOURCES = ["synthetic", "wikipedia", "YAHOO", "WSD", "IOPS", "NAB", "NEK"]
WEIGHTS = [0.25, 0.25, 0.1, 0.1, 0.1, 0.1, 0.1]


def f1(counts):
    tp, fn, fp = counts.T[:3]
    return 2 * tp / np.maximum(2 * tp + fn + fp, 1)


def stats(mode, data, index):
    base = next(iter(data))
    events = np.array([r["tp"] + r["fn"] for r in data[base]["default"]["Series"]])
    rng = np.random.default_rng(20261215)
    groups = [np.flatnonzero(index.source == s) for s in SOURCES]
    # Same whole series for every method. Pool counts inside each source
    # before averaging. Do not assign extra weight to larger series here.
    draws = [rng.multinomial(len(g), np.full(len(g), 1 / len(g)), size=10000) for g in groups]
    summaries = []
    for name, result in data.items():
        row = result[mode]
        counts = pd.DataFrame(row["Series"])[["tp", "fn", "fp", "points"]].values
        source = np.array([counts[g].sum(axis=0) for g in groups])
        assert np.array_equal(counts[:, 0] + counts[:, 1], events)
        assert np.array_equal(counts[:, 3], index.N - index.Start)
        scores = f1(source)
        assert np.isclose(scores @ WEIGHTS, row["Balanced"])
        assert np.isclose(scores.mean(), row["Macro"])
        assert np.isclose(counts[:, 2].sum() * 1000 / counts[:, 3].sum(), row["FA"])
        boot = np.array([f1(w @ counts[g]) for w, g in zip(draws, groups)]).T
        if name == base:
            reference = boot
            ref_counts = counts
        delta = (reference - boot) @ WEIGHTS
        low, high = np.quantile(delta, [0.025, 0.975])
        threshold = row["Threshold"]
        if name == "twitter":
            threshold = result["alpha"][int(threshold) - 1]
        summaries.append(
            {
                "method": name,
                "mode": mode,
                "threshold": threshold,
                "train": result[mode + "_train"]["macro_f1"],
                "balanced": row["Balanced"],
                "macro": row["Macro"],
                "fa": row["FA"],
                "seconds": result["config"]["Seconds"],
                **dict(zip(SOURCES, scores)),
                "vus96": result["common_vus"],
                "vus350": result.get("vus"),
                "nab": row["NAB"],
                "gap_low": low,
                "gap_high": high,
                **row["Business"]["pooled"],
            }
        )
        if name != base:
            # Among matched series, find additional hits without more false alarms.
            better = (counts[:, 0] > ref_counts[:, 0]) & (counts[:, 2] <= ref_counts[:, 2])
            candidates = np.flatnonzero(better)
            if len(candidates):
                i = candidates[np.argmax((counts - ref_counts)[candidates, 0])]
                print(
                    f"{name} wins {len(candidates)}: {index.Name[i]} TP/FN/FP {counts[i, :3]} vs {ref_counts[i, :3]}"
                )
    table = pd.DataFrame(summaries).sort_values("balanced", ascending=False)
    for col in ("macro", "balanced"):
        table.insert(1, col + "_rank", table[col].rank(method="min", ascending=False).astype(int))
    print(table.round(4).to_string(index=False))
    return table


if __name__ == "__main__":
    root = Path(os.environ["MARKET"])
    names = sys.argv[1:]
    data = {name: json.loads((root / f"{name}.json").read_text()) for name in names}
    if "twitter" in data:
        data["twitter"]["alpha"] = json.loads((root / "twitter.config").read_text())["Alpha"]
    index = pd.read_json(root / "index.json").query("Group == 'eval'").reset_index(drop=True)
    index["source"] = np.where(index.Family.isin(SOURCES), index.Family, "synthetic")
    tables = [stats(mode, data, index) for mode in ["default", "tuned"]]
    pd.concat(tables).to_csv(root / "summary.csv", index=False)
    counts = [
        index[["Name", "source"]].join(pd.DataFrame(result[mode]["Series"])).assign(method=name, mode=mode)
        for name, result in data.items()
        for mode in ("default", "tuned")
    ]
    pd.concat(counts).to_csv(root / "series.csv", index=False)
