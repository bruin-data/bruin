"""Replay one method. The input stream contains no labels or incident times."""

import json
import logging
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd


def dates(row):
    # TSB has no timestamps. Fixed assumptions, never inferred from labels.
    step = row["Seconds"] or (3600 if row["Family"] == "YAHOO" else 300)
    return pd.date_range("2000-01-01", periods=row["N"], freq=pd.Timedelta(seconds=step))


def strength(actual, mid, lo, hi):
    # One unit = the distance to the native bound on this side. Bruin uses
    # >=; intervals use strict inequalities. Preserve even degenerate bands.
    delta = np.abs(actual - mid)
    width = np.where(actual > mid, hi - mid, mid - lo)
    ratio = np.divide(delta, width, out=np.zeros_like(delta), where=width > 0)
    ratio[(delta > 0) & (width <= 0)] = np.inf
    return np.nextafter(ratio, 0)


def forecast(y, row, soda):
    from prophet import Prophet

    df = pd.DataFrame({"ds": dates(row), "y": y})
    params = {}
    if soda:
        from soda.common.logs import Logs
        from soda.scientific.anomaly_detection_v2.models.prophet_model import ProphetDetector
        from soda.sodacl.anomaly_detection_metric_check_cfg import (
            ModelConfigs,
            SeverityLevelParameters,
            TrainingDatasetParameters,
        )

        cfg = ModelConfigs()
        training = TrainingDatasetParameters()
        # Use Soda's bound and severity methods on multiple forecasts per fit.
        detector = ProphetDetector(
            Logs(),
            {
                "prophet_detector": {
                    "preprocess_params": {"min_number_of_data_points": 4},
                    "anomaly_detection": {"n_points": 1},
                }
            },
            df.iloc[:0],
            cfg,
            training,
            SeverityLevelParameters(),
        )
        params = detector.get_prophet_hyperparameters(df.iloc[:0]).model_dump()
        # Integer rounding is a property of the trailing window through t,
        # never of the whole forecast batch. Constant windows do not round.
        w = training.window_length
        rolling = df.y.rolling(w, min_periods=1)
        integers = ((df.y % 1 != 0).rolling(w, min_periods=1).sum() == 0) & (rolling.max() != rolling.min())
    out = np.full(len(y), np.nan)
    i = row["Start"]
    while i < len(y):
        end = min(len(y), i + min(i, 128 if row["Seconds"] >= 86400 else 512))
        history = df.iloc[max(0, i - 999) : i]
        np.random.seed(0)
        model = Prophet(**params).fit(history, seed=1)
        pred = model.predict(df.iloc[i:end][["ds"]])
        x = y[i:end]
        if soda:
            lo, hi = detector.get_upper_and_lower_bounds(pred)
            ints = integers.iloc[i:end].values
            x = np.where(ints, x, x.round(10))
            pred["yhat_lower"] = np.where(ints, np.floor(lo), lo.round(10))
            pred["yhat_upper"] = np.where(ints, np.ceil(hi), hi.round(10))
            pred["real_data"] = x
            pred["is_anomaly"] = ((x > pred.yhat_upper) | (x < pred.yhat_lower)).astype(int)
            detector.generate_severity_zones(pred)
            alerts = detector.compute_alert_level(pred).level != "pass"
        else:
            alerts = (x > pred.yhat_upper) | (x < pred.yhat_lower)
        scores = strength(x, pred.yhat.values, pred.yhat_lower.values, pred.yhat_upper.values)
        assert np.array_equal(scores >= 1, alerts)
        out[i:end] = scores
        i = end
    return out


def autoets(y, row):
    from statsforecast.models import AutoETS

    out = np.full(len(y), np.nan)
    for i in range(row["Start"], len(y), 128):
        x = y[i : i + 128]
        pred = AutoETS().forecast(y[max(0, i - 128) : i], h=len(x), level=[95])
        lo, hi = pred["lo-95"], pred["hi-95"]
        scores = strength(x, pred["mean"], lo, hi)
        scores[~np.isfinite(lo) | ~np.isfinite(hi)] = np.nan
        assert np.array_equal(scores >= 1, (x < lo) | (x > hi))
        out[i : i + len(x)] = scores
    return out


def adtk(y, row, persist):
    from adtk.detector import InterQuartileRangeAD, PersistAD

    series = pd.Series(y, index=dates(row))
    out = np.full(len(y), np.nan)
    for i in range(row["Start"], len(y), 256):
        train = series.iloc[max(0, i - 512) : i]
        test = series.iloc[i : i + 256]
        if persist:
            model = PersistAD()
            model.fit(train)
            flags = model.detect(series.iloc[i - 1 : i + 256]).iloc[1:]
            data = train.diff().abs()
            delta = np.abs(test.values - y[i - 1 : i - 1 + len(test)])
        else:
            model = InterQuartileRangeAD()
            model.fit(train)
            flags = model.detect(test)
            data = train
        # Express each point in units of the fitted IQR for tuning c.
        q1, q3 = np.nanquantile(data, [0.25, 0.75])
        if persist:
            distance = delta - q3
        else:
            distance = np.maximum(test.values - q3, q1 - test.values)
        if q1 == q3:
            scores = np.where(distance > 0, np.inf, 0.0)
        else:
            scores = np.nextafter(np.maximum(0.0, distance) / (q3 - q1), 0)
        # Preserve ADTK's exact comparison at floating-point fenceposts.
        near = np.isclose(scores, model.c, rtol=1e-12, atol=0)
        scores[near] = np.where(flags.values[near], model.c, np.nextafter(model.c, 0))
        assert np.array_equal(scores >= model.c, flags.values)
        out[i : i + len(test)] = scores
    return out


def run(name, detect, default, grid, full=False):
    root = Path(os.environ["MARKET"])
    rows = json.loads((root / "index.json").read_text())
    elapsed = 0
    with (root / "values.bin").open("rb") as source, (root / f"{name}.bin").open("wb") as dest:
        for i, row in enumerate(rows):
            if row["Group"] == "extra" and not full:
                break
            y = np.fromfile(source, "<f8", row["N"])
            if i % 25 == 0 or row["N"] > 10000:
                print(name, i, row["Name"], round(elapsed, 2), flush=True)
            start = time.monotonic()
            scores = detect(y, row)
            if row["Group"] in ("tune", "eval"):
                elapsed += time.monotonic() - start
            assert len(scores) == row["N"]
            np.asarray(scores, "<f8").tofile(dest)
    config = dict(Default=default, Grid=grid, Full=full, Seconds=elapsed)
    (root / f"{name}.config").write_text(json.dumps(config))


if __name__ == "__main__":
    logging.disable(logging.WARNING)
    method = sys.argv[1]
    bands = [0.5, 0.75, 1, 1.25, 1.5, 1.75, 2, 2.5, 3, 3.5, 4, 5, 6, 8, 10, 12, 16, 20]
    if method in ("soda", "prophet"):
        run(method, lambda y, r: forecast(y, r, method == "soda"), 1, bands)
    elif method == "autoets":
        run(method, autoets, 1, bands)
    elif method in ("persist", "adtk_iqr"):
        run(method, lambda y, r: adtk(y, r, method == "persist"), 3, bands, full=method == "adtk_iqr")
    else:
        raise ValueError(method)
