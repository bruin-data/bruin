# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.2"]
# ///
"""Run all suites and summarize, or pass a complete bench.py JSONL file to resummarize."""

import subprocess
import sys
from pathlib import Path

import duckdb

if len(sys.argv) > 1:
    path = Path(sys.argv[1])
else:
    path = Path(".amp/in/orb-backup/command.jsonl")
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("w") as stream:
        subprocess.run([sys.executable, Path(__file__).with_name("bench.py")], stdout=stream, check=True)

db = duckdb.connect()
db.read_json(str(path), format="newline_delimited", sample_size=-1).to_table("runs")
db.sql("create view events as from runs where kind='event'")
db.sql("create view main as from events where method='calibrated_ar'")


def show(title, sql):
    result = db.execute(sql)
    print("\n" + title)
    print(*(col[0] for col in result.description), sep="\t")
    for row in result.fetchall():
        print(*(round(x, 3) if isinstance(x, float) else x for x in row), sep="\t")


measures = """sum(total) totals_hit, count(*) injections, sum(hits) segments_hit, sum(affected) affected,
              sum(correct) top_correct, count(share) reported, median(error_pp) median_pp,
              quantile_cont(error_pp,.9) p90_pp, max(error_pp) worst_pp"""
show(
    "Overall (monitor is a shorter daily replay)",
    f"select method, {measures} from events group by all order by 1",
)
for fields in (
    "grain",
    "metric",
    "scope",
    "metric='conversion' as ratio",
    "metric='conversion' as ratio, scope",
    "seed",
):
    show("Default by " + fields, f"select {fields}, {measures} from main group by all order by all")
show(
    "Single-group injections by group ID",
    f"select [0,2,10][1+seed%3] market, {measures} from main where scope='one' group by all order by 1",
)
show(
    "Clean controls",
    """
    select method, grain, sum(alarms) alarms, count(*) series, avg(alarms) per_series,
           sum(scored) scored, 1000*sum(alarms)/sum(scored) per_1k
    from runs where kind='clean' group by grouping sets ((method,grain),(method)) order by 1,2
""",
)
show(
    "Clean default by seed",
    """
    select seed, avg(alarms) per_series, 1000*sum(alarms)/sum(scored) per_1k
    from runs where kind='clean' and method='calibrated_ar' group by all order by 1
""",
)
show(
    "Missing day in full history (total series)",
    """
    select grain, sum(alerts) alerts, sum(filled) filled, countif(alerts>0) found, count(*) trials
    from runs where kind='gap' and method='calibrated_ar' group by all order by 1
""",
)
show(
    "Tail injections",
    """
    select extra, cap, sum(total) totals_hit, sum(hit) segments_hit, count(*) trials,
           countif(leader=['499']) correct, countif(deviation<0) opposite,
           min(share) low, median(share) mid, max(share) high
    from runs where kind='tail' group by all order by 1,2
""",
)
show(
    "Daily replay (different compares alert identities to a full scan)",
    """
    select case when gap then 'outage' when day=233 then 'recovery' when injected then 'shock'
           else 'other' end as scenario, count(*) checks, sum(code) failed_checks, sum(alerts) alerts,
           countif(date<>last) behind, countif(different>0) different
    from runs where kind='monitor' group by all order by 1
""",
)
show(
    "Injected metric-buckets with a matching day-of alert in the total or affected groups",
    """
    select seed, countif(total+hits>0) found, count(*) trials, sum(total) totals_hit, sum(hits) segments_hit
    from events where method='monitor' group by grouping sets ((seed),()) order by 1
""",
)
show(
    "CLI wall time by warehouse and output size",
    """
    select rows, groups, dims, metrics, cap, queries, series, count(*) trials,
           min(ms) min_ms, median(ms) median_ms, max(ms) max_ms, median(size)/1e6 MB,
           sum(alarms)/sum(series) per_series, 1000*sum(alarms)/sum(scored) per_1k
    from runs where kind='scale' group by all order by 1,2,3,4,5
""",
)
