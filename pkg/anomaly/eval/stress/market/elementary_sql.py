"""Render the shipped Elementary score and alert macros against bucketed data."""

import os
from pathlib import Path

import duckdb
import jinja2
import numpy as np
import pandas as pd

from detectors import run


def query():
    base = Path(os.environ["ELEMENTARY"]) / "macros/edr"
    sql = (base / "data_monitoring/anomaly_detection/get_anomaly_scores_query.sql").read_text()
    numeric = (base / "data_monitoring/monitors/column_numeric_monitors.sql").read_text()
    checks = (base / "tests/test_utils/get_anomaly_query.sql").read_text()
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    elementary = {"edr_type_float": lambda: "double", "strings_list_to_tuple": lambda x: str(tuple(x))}
    env.globals["elementary"] = elementary
    for name in ("standard_deviation", "edr_normalize_stddev"):
        start = numeric.index("{% macro default__" + name + "(")
        macro = numeric[start:].split("endmacro")[0] + "endmacro %}"
        elementary[name] = getattr(env.from_string(macro).module, "default__" + name)
    module = env.from_string(checks[checks.index("{%- macro set_directional_anomaly") :]).module
    elementary.update(vars(module))
    condition = module.anomaly_score_condition(
        dict(
            anomaly_direction="both",
            anomaly_sensitivity=3,
            fail_on_zero=False,
            min_value=None,
            ignore_small_changes=dict(
                spike_failure_percent_threshold=None, drop_failure_percent_threshold=None
            ),
        )
    )
    stats = sql[sql.index("avg(case when") : sql.index("as training_set_size,") + len("as training_set_size")]
    # A dbt run filters to the last 14 days before its window functions.
    # A dynamic frame runs all equivalent latest-bucket queries in one pass.
    stats = stats.replace("unbounded preceding", "lookback preceding")
    stats = env.from_string(stats).render(partition_by_keys="metric_name", exclude_filter="true")
    score = sql[
        sql.index("case\n                    when {{ elementary.edr_normalize_stddev") : sql.index(
            "end as anomaly_score,"
        )
    ]
    score = env.from_string(score + "end as anomaly_score").render()
    return f"""with metrics as (select *, 'average' as metric_name from buckets),
        history as (select *, {stats} from metrics),
        scored as (select *, {score} from history)
        select anomaly_score, {condition} from scored order by bucket_end"""


def elementary(y, row):
    step = row["Seconds"] or (3600 if row["Family"] == "YAHOO" else 300)
    end = np.arange(1, len(y) + 1)
    # Elementary truncates detection_end - days_back to midnight. The
    # current completed bucket is included in the mean and sample stddev.
    if step <= 86400:
        per_day = 86400 // step
        count = 14 * per_day + end % per_day
    else:
        count = 2 if step == 604800 else 1
    buckets = pd.DataFrame(dict(bucket_end=end, metric_value=y, lookback=count - 1))
    conn.register("buckets", buckets)
    result = conn.execute(sql).fetchnumpy()
    scores = np.nextafter(np.abs(result["anomaly_score"].filled(np.nan)), 0)
    assert np.array_equal(scores >= 3, list(result.values())[1])
    return scores


if __name__ == "__main__":
    conn = duckdb.connect(config={"threads": 1})
    sql = query()
    run(
        "elementary",
        elementary,
        3,
        [1.5, 2, 2.25, 2.5, 2.75, 3, 3.1, 3.2, 3.3, 3.4, 3.45, 3.5, 4, 5, 6, 8, 10, 12, 16, 20],
        full=True,
    )
