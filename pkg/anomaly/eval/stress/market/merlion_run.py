"""Keep Merlion's default time-window voting and alarm suppression."""

import json
import logging
import os
import time
from contextlib import ExitStack
from pathlib import Path

import numpy as np
import pandas as pd
from merlion.models.anomaly.random_cut_forest import JVMSingleton
from merlion.models.defaults import DefaultDetector, DefaultDetectorConfig
from merlion.post_process.threshold import AggregateAlarms
from merlion.utils import TimeSeries

from detectors import dates


def predict(y, row):
    start = row["Start"]
    x = pd.DataFrame({"y": y}, index=dates(row))
    history = TimeSeries.from_pd(x.iloc[max(0, start - 512) : start])
    model = DefaultDetector(DefaultDetectorConfig())
    model.train(history)
    if not all(model.model.models_used):
        print("component fallback:", row["Name"], model.model.models_used, flush=True)
    parts = []
    for i in range(start, len(x), 2048):
        prev = TimeSeries.from_pd(x.iloc[max(0, i - 512) : i])
        block = TimeSeries.from_pd(x.iloc[i : i + 2048])
        parts.append(model.get_anomaly_score(block, prev).to_pd())
    raw = pd.concat(parts)
    assert raw.index.equals(x.index[start:])
    assert model.post_rule.post_rules[0].alm_threshold == 3
    alerts = model.post_rule(TimeSeries.from_pd(raw)).to_pd()
    return np.column_stack([raw.values, alerts.values])


def export(root, rows):
    grid = [1.5, 1.75, 2, 2.25, 2.5, 2.75, 3, 3.25, 3.5, 3.75, 4, 4.5, 5, 5.5, 6]
    elapsed = 0
    with ExitStack() as files:
        scores = files.enter_context((root / "merlion.bin").open("wb"))
        flags = {th: files.enter_context((root / f"merlion-{th}.bin").open("wb")) for th in grid}
        for i, row in enumerate(rows):
            if row["Group"] == "extra":
                break
            with np.load(root / "merlion" / f"{i}.npz") as data:
                raw, native = data["values"].T
                if row["Group"] != "nab":
                    elapsed += float(data["seconds"])
            pad = np.zeros(row["Start"])
            assert len(pad) + len(raw) == row["N"]
            np.concatenate([pad, raw]).tofile(scores)
            ts = TimeSeries.from_pd(pd.DataFrame({"score": raw}, index=dates(row)[len(pad) :]))
            for th, f in flags.items():
                alarms = AggregateAlarms(alm_threshold=th)(ts).to_pd().values.ravel() != 0
                if th == 3:
                    assert np.array_equal(alarms, native != 0)
                np.concatenate([pad, alarms]).tofile(f)
    config = dict(Default=3, Grid=grid, Seconds=elapsed, Alerts=True)
    (root / "merlion.config").write_text(json.dumps(config))


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    root = Path(os.environ["MARKET"])
    cache = root / "merlion"
    cache.mkdir(exist_ok=True)
    rows = json.loads((root / "index.json").read_text())
    with (root / "values.bin").open("rb") as stream:
        for i, row in enumerate(rows):
            if row["Group"] == "extra":
                break
            y = np.fromfile(stream, "<f8", row["N"])
            path = cache / f"{i}.npz"
            if path.exists():
                continue
            print(i, row["Name"], flush=True)
            np.random.seed(i)
            start = time.monotonic()
            values = predict(y, row)
            np.savez(path, values=values, seconds=time.monotonic() - start)
    if JVMSingleton._gateway is not None:
        JVMSingleton.gateway().shutdown()
    export(root, rows)
